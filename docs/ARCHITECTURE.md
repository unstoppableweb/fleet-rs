# fleet-rs architecture

fleet-rs is a pure-Rust **meta-harness**: a portable daemon (`fleetd`) that runs
and coordinates many coding agents (Claude Code, Codex, any ACP agent) across
many git worktrees, with thin interfaces layered on top (GPUI desktop app,
`fleet` CLI, stdio MCP, HTTP MCP).

**Primary mandate: performance at scale.** Design targets are 1,000+ worktrees
and 1,000+ sessions (agents + subagents) per daemon on one machine, with an
idle daemon that costs ~nothing. Every design decision below is in service of
that; when in doubt, choose the option that keeps per-entity cost O(1) and
bounded.

Research backing every decision lives in `docs/research/` (Canopy, Zed, T3
Code, ACP, Claude stream-json, Codex app-server, account-proxy routing).

---

## 1. Process topology

```
 ┌─────────────┐ ┌────────────┐ ┌─────────────────┐ ┌────────────────────┐
 │ fleet-gui   │ │ fleet CLI  │ │ fleet serve mcp │ │ external MCP client│
 │ (GPUI)      │ │            │ │ (stdio MCP)     │ │ (HTTP MCP)         │
 └──────┬──────┘ └──────┬─────┘ └────────┬────────┘ └─────────┬──────────┘
        │  fleet-protocol frames over UDS / named pipe          │ HTTP (loopback, bearer)
        └───────────────┬───────────────────┘                   │
                 ┌──────▼──────────────────────────────────────▼────────┐
                 │ fleetd (tokio multi-thread)                           │
                 │  Kernel: Store · EventBus · Projects · Worktrees ·    │
                 │  SessionManager · Broker · ToolRegistry · Gateway ·   │
                 │  PluginStore · ProcSupervisor · GitRunner             │
                 └──┬───────────────┬───────────────────┬────────────────┘
       stream-json  │   JSON-RPC    │  ACP (ndjson)      │ HTTP (gateway)
          ┌─────────▼──┐ ┌──────────▼───────┐ ┌──────────▼────────┐  ┌───────────────┐
          │ claude ×N  │ │ codex app-server │ │ ACP adapter procs │  │ upstream API /│
          │ (1/session)│ │ ×P (many threads)│ │ ×Q (K sessions)   │  │ CLI auth proxy│
          └────────────┘ └──────────────────┘ └───────────────────┘  └───────────────┘
```

- **Daemon-first, clients thin.** All state, policy and execution live in
  `fleetd`. Interfaces never touch the store or spawn agents. The GUI can exit
  without affecting sessions.
- **One daemon per data root** (`$FLEET_HOME`, default `~/.fleet`). The
  advisory lock `run/fleetd.lock` is the single-instance lock, acquired before
  orphan recovery and store opening. The socket binds only after initialization.
- **Startup visibility.** The instance-lock owner atomically publishes mode-0600
  `run/starting.json` (`{"pid": <pid>, "state": "starting"}`), including while
  opening/backing up/migrating the store on a blocking worker. This advisory
  marker is removed after discovery is published and on lock-owner drop; a crash
  may leave it behind, so clients ignore it unless its PID is live and
  `fleetd.lock` is held. It is
  progress only: only a regular, non-symlink file of at most 4 KiB is read,
  using a nonblocking open and a bounded read. Unreadable, oversized, invalid
  or special-file metadata is ignored, and readiness still
  requires an authenticated socket connection. Progress publication failures warn and cannot cancel
  a healthy start; real discovery/token/socket errors still propagate.
  Keeping the socket late avoids admitting requests to a partially built kernel.
  CLI start/restart and shared client autostart take `spawn.lock`, connect again,
  and launch at most one fleetd per attempt. A held instance lock suppresses the
  launch; daemon acquisition retries transient contention for up to 250 ms
  so a short client lock probe cannot reject the actual starter; a losing child reporting AlreadyRunning waits for the winner instead
  of failing after three seconds. Waiters recheck the instance lock: when its
  owner exits without serving, a waiter that has not launched yet starts its
  one daemon. A waiter whose child already lost the race returns retryable
  `NotRunning` and releases `spawn.lock`, allowing another attempt.
  The bounded default budget is five minutes,
  overridden by `FLEET_SPAWN_TIMEOUT` whole seconds (1–86400). CLI progress goes
  to stderr (including JSON mode); `daemon status` reports `state: starting`
  and the marker PID until ready. A timed-out start leaves the daemon working;
  another attempt waits without relaunching it.
- Agents survive client disconnects by default.

## 2. Workspace layout (crates)

| Crate | Kind | Owns |
|---|---|---|
| `fleet-core` | lib | Domain types: typed IDs, Project/Worktree/Session models, normalized `SessionEvent`, capability sets, `EndpointProfile`, errors. Shared synchronous path and descriptor checks give consumers one attachment boundary without a dependency on the daemon. No Tokio dependency. |
| `fleet-protocol` | lib | Client↔daemon wire: frame codec (len-prefixed, msgpack/JSON), handshake, typed `Request`/`Response`/`Event` enums, protocol version manifest. |
| `fleet-store` | lib | SQLite (WAL) persistence: schema, migrations, single writer thread with group commit, read pool. |
| `fleet-proc` | lib | Process supervision: process groups, kill ladder (stdin close → SIGTERM → SIGKILL), the per-child signal gate (no signal after the reap), stderr ring buffer, orphan report (no signal from saved pids), pid+start-time identity, and the reaper (kqueue `EVFILT_PROC` on macOS, one owned `pidfd` per child on Linux: O(1) per exit). |
| `fleet-git` | lib | Git via CLI with a concurrency budget + priority classes; bare mirrors, worktree add/remove/quarantine, status parsing (`porcelain=v2`), metadata watching. |
| `fleet-harness` | lib | Harness SPI traits (`HarnessDriver`, `HarnessSession`), normalized event sink, `SessionSpec`, tool-injection SPI, endpoint translation helpers, scripted fake harness for tests/bench. |
| `fleet-harness-claude` | lib | Claude Code over stream-json + control protocol (permissions, hooks, in-band SDK MCP tools, interrupt, resume/fork). |
| `fleet-harness-codex` | lib | `codex app-server` JSON-RPC client; pooled processes, many threads each; approvals; dynamic tools / MCP. |
| `fleet-harness-acp` | lib | ACP v1 client on the official `agent-client-protocol` crate; one active session per adapter process. |
| `fleet-mcp` | lib | MCP servers (rmcp): fleet tool surface for external clients (stdio + streamable HTTP) and per-session injected tools. |
| `fleet-plugins` | lib | Plugin projection (Claude layout ↔ Codex layout), content-addressed immutable plugin roots, per-harness injection plans. |
| `fleet-import` | lib | Readers for other tools' data (Canopy first): a tool's data roots, read into source-neutral import items with an intent each (register this repository, ingest this plugin, wrap these skills). Synchronous, read-only, runs no git, never depends on the daemon; credential values are discarded inside the reader; managed MCP imports carry unfilled slots. |
| `fleet-gateway` | lib | Loopback HTTP broker for endpoint routing (base-URL swap, secret injection, attribution headers). |
| `fleet-oauth` | lib | Headless OAuth building blocks shared with Canopy-cloud: PKCE, one-shot loopback callbacks, protected-resource and authorization-server discovery, registration, code exchange, refresh and revocation. No dependency on `fleet-daemon`. |
| `fleet-canopy` | lib | Canopy cloud's HTTP protocol: the validated origin, the desktop-auth consent URL and a typed client (code exchange, the account and entitlements reads, revoke). One request path for every call: a 15 s timeout, and only GET requests retry (network errors, 5xx and 429: after 400 ms, then 1.5 s, or the `Retry-After` when longer, up to 5 s). Writes never retry. Errors are value-free `CanopyError`s. No fleet state. Depends on `fleet-core` and `fleet-oauth`; `fleet-daemon` uses it (§10b), harness crates never do. |
| `fleet-relay` | lib | Canopy's direct remote-control protocol at the transport level, byte for byte: the device-relay WebSocket client (one per identity), envelopes and the signed X25519 handshake with two-stage authorization, the AES-256-GCM channel, V8 serialization, raw DEFLATE and fragments, the RPC peer, `session.hello` and the pairing primitives. A stub relay and a test controller sit behind its `testing` feature. Knows no fleet type and no Canopy channel (§10b). |
| `fleet-remote` | lib | The Remote Control host (§10b): it serves Canopy's controllers over `fleet-relay` (presence, the authorizer, code and link pairing, hosted delegation, admission) and answers the Tier 0 snapshot from one daemon mirror under a host-wide outbound budget. It reaches the daemon only over the socket as a remote caller (`fleet-client`), and asks the daemon for pins, pairing decisions and leases through its `HostEnv` trait. |
| `fleet-github` | lib | The daemon's only GitHub client: `gh auth token` auth, a hyper/rustls broker (lanes, GraphQL serialised, quota ledger and pace tiers from GitHub's headers, primary/secondary backoff, an ETag cache for conditional REST), the batched cross-repository pull-request sweep, the per-repository REST gate, and a pure poll planner (cadence per PR state, gate watermarks, generations). Depends on `fleet-core` only. |
| `fleet-daemon` | lib | The kernel: services wiring, request dispatch, event bus, session manager, delegation broker, admission control. |
| `fleet-client` | lib | Rust client for the daemon: discovery, auth, requests, resumable subscriptions. Used by GUI, CLI, stdio MCP. |
| `fleetd` | bin | Daemon entrypoint (thin over `fleet-daemon`), plus the Remote Control host supervisor and the `HostEnv` adapter that joins `fleet-remote` to `fleet-daemon`'s remote state. |
| `fleet` | bin | CLI (`fleet status`, `fleet project …`, `fleet wt …`, `fleet session …`, `fleet mcp-server …`, `fleet serve mcp`, `fleet bench`). |
| `fleet-gui` | bin | GPUI desktop app (only crate that depends on GPUI). |

Dependency rule: `fleet-core` ← everything. `fleet-oauth` depends only on
shared HTTP, TLS, serialization, crypto and runtime crates; it is headless and
never depends on `fleet-daemon`. `fleet-relay` depends on no fleet crate, only
on runtime, TLS, WebSocket, crypto and serialization crates: its caller passes
in the rustls config, the relay URL and the token. Harness crates depend on
`fleet-harness` only (never on `fleet-daemon`); `fleet-harness-acp` also
uses `fleet-plugins` to copy a plugin selection into the `.agents/` folder
`agy` reads (the pure projection `agents_dir`, no daemon state: the copy
must happen where the agent's session request is built). `fleet-harness-acp`
may use `fleet-store` only as a dev-dependency for store-backed witnesses of
private harness behavior; product code must not use it. `fleet-github` depends on
`fleet-core` only; `fleet-import` depends on
`fleet-core` and `fleet-plugins` (front matter) only, and the daemon on it.
`fleet-canopy` depends only on `fleet-core` and `fleet-oauth`; `fleet-daemon`
uses it, and harness crates never do. `fleet-remote` depends only on
`fleet-core`, `fleet-client`, `fleet-protocol` and `fleet-relay` (never on
`fleet-daemon`, GPUI or a harness crate); `fleetd` joins it to the daemon.
`fleet-daemon` uses `fleet-relay` for the remote identity and pairing
primitives. Only `fleet-gui` depends on GPUI.
`fleetd` must build headless on Linux with no GUI deps.

## 3. Domain model (`fleet-core`)

Most IDs are opaque, typed newtypes over UUIDv7 (time-ordered → good B-tree
locality): `ProjectId`, `WorktreeId`, `SessionId`, `TurnId`, `ItemId`,
`RequestId` (approvals), `OperationId`. Human-readable **slugs** are display /
path aliases only, unique by construction (`<word>-<4 base32 chars>`).

`ReservationId` is the exception: it uses 128 random bits and is not
time-ordered. A slot grant needs a fresh identity across child deletion and
daemon restart without a persisted counter or deleted-child records.

- **Project** — a repository fleet manages. `{id, slug, name, source:
  Remote{url} | Local{path}, mirror_path, default_branch, created_at}`.
  Fleet owns a **bare mirror** per project (`$FLEET_HOME/repos/<project-id>.git`,
  `origin` = the source) so it never mutates the user's checkout or its
  `.git/worktrees`. `state = Ready | Preparing{step: queued|cloning} |
  Failed{reason}` says whether the mirror exists yet (absent on the wire and
  in old rows = `Ready`); only a `Ready` project takes worktrees or is
  fetched (section 6, "Project add").
- **Worktree** — `{id, project_id, slug, branch, base_ref, base_branch?, path, state,
  created_at, origin, label?, created_by?, recyclable_since?}`; `state = Creating{op} | Ready | Removing{op} |
  Archived | Failed{reason}`. Desired state (persisted) is separate from
  observed git status (in-memory projection + periodic snapshot).
  `base_ref` records creation provenance; `base_branch` is optional, mutable
  comparison metadata. Old rows decode with no tracked base. It lives only
  in the existing row JSON (no new query/index column or migration), and
  `SetWorktreeBase` changes only that JSON field. Explicit nondefault named
  creation refs initialize it; default, commit-SHA and revision startpoints leave it
  unset. Clearing restores project-default comparison. Edits are serialized
  per worktree and against removal; validate the ref as a commit before
  writing, then update the index and publish `WorktreeUpserted`.
  `branch` is what was created or attached, then **follows the checkout**:
  an agent or the user can rename or switch the branch with plain git, so
  when a status of a `Ready` row (not owned by a removal or recovery, checkout
  present) names another branch than the row, the daemon rewrites the row's
  branch (store first, `WriteCmd::SetWorktreeBranch`, which sets only
  `$.branch` of the row's JSON; then the index; then `WorktreeUpserted`). The
  observed branch is `WorktreeStatus.branch`, else `WorktreeStatus.rebasing`
  (the branch a rebase in progress rewrites; HEAD is detached until it ends);
  a detached HEAD outside a rebase leaves the row alone. Boot does the same
  for statuses adopted from the snapshot. A row only takes the branch of its
  own checkout and no other row is touched: branches are not unique across
  rows (no store constraint, nothing looks a worktree up by branch, and git
  already refuses one branch in two checkouts), so a stale row that still
  names the branch follows at its own next scan, and an archived row keeps
  the branch it last had (the one `CreateWorktree` with that branch name
  reattaches).
  `label` (`fleet_core::WorktreeLabel`) is the user's optional name for the
  worktree: trimmed, 1 to 120 characters, no control or invisible formatting
  characters, and "empty" is no label (`None`), never an empty one. It is
  **fleet metadata only**: it is never written to git or to a checkout, so an
  attached worktree can have one like an owned one. Clients show it as the
  title (the sidebar row, the page header) with the branch as the secondary
  line (mono) or the row's tooltip, and fall back to the branch when there is
  none. It is set with `update_worktree` and persisted with the row
  (migration 0010).
  `group` (`fleet_core::WorktreeGroupId`, optional) puts the worktree in one
  of its project's **worktree groups** (below); absent = in none, so a
  worktree is in at most one group by construction. Only the group
  operations change it: a full-row write of the worktree (status or branch
  follow, reuse, attach, lifecycle) keeps the stored membership, in the store
  and in the daemon's cache, so it cannot undo a concurrent change.
- **Worktree group** (`fleet_core::group`) — Canopy's sidebar groups:
  `{id, project_id, label, color, retain, rank?, created_at}`. Fleet metadata
  only, never written to git or a checkout.
  - *Scope and label.* Per project. `GroupLabel` is trimmed, runs of
    whitespace collapse to one space, 1 to 80 characters, no control or
    invisible formatting characters, and never text that parses as a
    `grp_…` id (so a request can name a group by id or label without
    ambiguity). The label is unique in its project by `GroupLabel::key`
    (lowercased); Canopy allows duplicate names, fleet does not, so a label
    names exactly one group. At most 100 groups per project.
  - *Color.* `GroupColor`: Canopy's palette, `neutral` and `categorical_1` to
    `categorical_6`, which clients map to theme colors; a newer name reads as
    `unknown` (drawn as neutral, refused on write). A new group takes the
    least-used color of its project, ties in palette order (Canopy picks
    randomly among the least used for a group created by name; fleet is
    deterministic).
  - *Lifecycle.* Naming a label no group has creates the group (assigning a
    worktree, `create_worktree.group`, or `update_worktree_group` that does
    not rename). A group is deleted in the same write as the change that
    takes its last worktree out (ungroup, a move to another group, successful
    removal, detach, a failed checkout, retirement by reuse) unless `retain`
    (default off); a retained group stays, empty. Operational checkout failures and
    interrupted-create recovery clear the failed row's membership. A failed
    removal keeps membership because the checkout still exists. A worktree
    that leaves does not rejoin later. `Archived` is a legacy state that the
    daemon no longer writes; project removal deletes old archived rows and
    their project's groups. Turning `retain` off on an empty group deletes it.
    An empty group made by
    `update_worktree_group` lives until a member leaves it or `retain` is
    turned off. Removing a non-empty group is refused unless its worktrees
    are taken out in the same step (`ungroup`; Canopy's only way to remove
    one).
  - *Order.* A project's top level is its groups and its ungrouped worktrees
    in **one key space**: a group's key is its `rank`, else its creation
    time, like a worktree's, and a tie sorts the group first
    (`TopBlock::tiebreak`). A group created for a worktree takes that
    worktree's key, so it appears where the worktree was (Canopy derives a
    group's place from its first member; a stored key moves a group with one
    write). Members of a group are ordered by their own worktree keys.
    `move_worktree` keeps its rules and never changes membership; when it
    rebalances, the project's groups are re-keyed with the worktrees so the
    interleaving holds.
  - *Collapsed* is per-user view state of each client (the GUI keeps it in
    `gui.json`), never daemon state; Canopy stores it on the group.
  `created_by` (`fleet_core::model::WorktreeCreation`, optional) records how the row
  came to be tracked: `via` (`gui`, `cli`, `mcp`, `delegate`, `daemon` or
  `unknown`), `kind` (`create`, `attach`, `import`, `reuse` or `unknown`; a
  `reuse` record also names the retired row in `reused_from` and its branch in
  `reused_branch`), `client` (the
  asking connection's `ClientInfo` name and version, e.g. `fleet 0.1.0`; absent
  when no client connection made the request) and, for a `delegate` worktree,
  `session` (the delegating session, which may since have been closed) and
  `worktree` (the worktree that session worked in, so a client can follow the
  creation chain without the session's row; absent on rows from before it was
  recorded). `via` and `client` of a `gui`, `cli` or `mcp` record are what the
  client said about itself in its handshake, unverified. `session` and
  `worktree` are the daemon's own knowledge, never client-claimed. That holds
  for a `delegate` record, and, with the `worktree.created_by.session`
  feature, for a `cli` or `mcp` record made by a session caller (§4,
  "Callers"): an agent that runs `fleet wt new` from its shell is recorded as
  `cli` with its session and the worktree that session works in. When the
  daemon knows only that the caller is an agent (a pooled harness, an orphaned
  process), the record says `agent: true` with no session (omitted when
  false). Without the feature, a `cli`/`mcp` record never names a session. It is
  written with the row's first write (the `Creating` insert for a create, the
  attach write for an attach) and never changed after: an existing row reused
  later keeps its original record, including an archived row if reused. A row
  from before it was recorded has
  none and reads as unknown. It is part of the row's JSON, so no migration is
  needed (section 6, "Creation provenance").
  `recyclable_since` (optional, JSON only) is set while the worktree's task is
  finished and its checkout waits to be reused; such a row takes no sessions.
  A reuse retires the row and writes a new one at the same path (section 6,
  "Worktree reuse"). The project carries the matching policy,
  `Project.reuse {warm_pool?, keep[]}`, also JSON only.
- **Session** — one agent conversation bound to a harness and a cwd
  (usually a worktree). `{id, parent: Option<SessionId>, root, depth, harness:
  HarnessRef, worktree_id?, cwd, checkout?, title, state, native: NativeRef, endpoint:
  EndpointProfileId?, created_at, last_active_at}`. `checkout` is the
  fleet-owned worktree a session started by directory (no `worktree_id`) was
  admitted under, recorded so a resume or fork can tell a checkout reused by
  a later task apart (section 6, "Worktree reuse").
  The session row JSON stores `labels`. A missing map reads as empty. Session
  JSON always includes the map. Create accepts the keys `task`, `role`, `phase`,
  and `group`. Each value has 1 to 128 characters from `[A-Za-z0-9._:/#-]`.
  The map has at most four keys and 512 value bytes.
  Create stores a nonempty map with one timed `session_labels` item in the same
  transaction. The daemon publishes the item and the session row. Empty creates
  and retries of the same request do not add a label item. A client requires
  `session.labels` to send a nonempty map. A client without this feature reads
  each label item as a system message with the same ID and position.
  `last_active_at` moves with every state change and, during a running turn,
  with anything the harness reports (items, deltas, usage, notices), stamped
  at most once a second in memory only (no store write or row event; the
  turn's end persists it), so a long command inside one turn does not look
  stalled.
  `state = Starting | Idle | Running{turn} | AwaitingApproval | Parked
  (process released, resumable) | Stopped | Failed`. `Stopped` is not strictly
  final: see "Session lifecycle: park, stop, shutdown, resume" below.
  `last_turn: Option<LastTurn{turn, ended_at, outcome}>` says how the newest
  visible turn ended, because a turn that fails or is interrupted leaves the
  session `Idle` like one that completed, and nothing else on the row told
  them apart (a Codex session whose every turn failed with a 401 read `idle`
  and an empty tail). The actor sets it on a native end or a definite Codex
  start refusal. The refusal does not move the durable native fork point.
  It is persisted and published with the state change that follows
  (`SessionUpserted`). The next visible outcome replaces it, so a later success
  clears an earlier failure. A local end is written to the transcript but
  restores the previous visible outcome.
  Recovery restores it from the durable turn record when needed. It is empty from
  the moment the actor accepts the next turn (`start_turn`) until that turn
  ends: the row stays `Idle` until the harness announces `TurnStarted`, and
  the previous turn's outcome there would be taken for the new turn's by
  someone who just sent it (put back if the harness refuses the turn; the
  `TurnStarted` state change persists and publishes the cleared row). A failure
  message is clipped to `MAX_OUTCOME_CHARS` (2,000) on the row; the turn's
  own record keeps what the harness said. `None` until a turn has ended (and
  on rows written before the field; no migration, the row is JSON).
  The status `running` gauge follows announced busy states. An accepted turn
  can still have an `Idle` row and a zero gauge before `TurnStarted` arrives.
  A check that all accepted work ended must wait for those turn completions.
  A zero gauge alone does not establish that condition.
  `background: Vec<BackgroundTask>` (`fleet_core::background`; at most 16, oldest
  first) is the live agent's background work (shell jobs, background subagents,
  workflows), **volatile**: only a live session has any, the store strips it from
  the row it writes, and it is empty once the agent process is gone. A session can
  be `Idle` and still wait on it (Claude Code starts a new turn when a task ends),
  which is why it is data on the row and not a state: every client that shows a
  session can tell "idle" from "idle, waiting". A task is `{id, kind: shell | agent
  | workflow | other, description, started_at, parent?, agent_type?}`. The
  description is one line of at most 120 characters with the usual credential
  shapes masked (`NAME=value` for secret-looking names, `--token x`, `Bearer x`,
  URL user info, well-known token prefixes): best-effort display scrubbing, since
  the tool call that started it is in the transcript anyway. `started_at` is when
  fleet first saw the task, because no harness reports a start time. There is no
  `status`: the set holds live tasks only and a finished task leaves it.
  **Background work is visible, not folded into idle.** In the GUI, waiting
  includes the agent's own tasks plus direct delegates that are starting,
  running, awaiting approval or holding background tasks. An idle parent with
  such work shows `Waiting`; a delegate awaiting approval shows `NeedsYou` on
  its parent too. Finished delegates and idle delegates without work do not
  count. One model-owned work summary drives the sidebar, tabs, session header
  and drawer. Direct-delegate and subtree counters are maintained on changes,
  so reading a row's waiting state or collapsed roll-up is O(1). CLI `+bg` and
  MCP `background` keep reporting only the agent's own tasks; `fleet session
  tree` shows delegates separately. No wire fields change.
- **Turn** / **Item** — transcript units. Items are full-entity upserts keyed
  by `(session_id, item_id)`: user message, assistant message, reasoning,
  tool call (with status), plan, notice (`ItemBody::Notice`, error severity
  only), turn end (`ItemBody::TurnEnd`), creation and timestamped session state. A reasoning item holds the text the
  provider shares, which is a summary: fleet asks for one at launch (Claude
  `--thinking-display=summarized`) or per turn (Codex `summary: auto`), since
  both default to none for current models. Reasoning the provider keeps to
  itself (encrypted, or stored before fleet asked) is an item with empty text;
  it cannot be recovered later.
- **Tabs (multiple top-level agents per worktree)** — a worktree hosts any
  number of *top-level* sessions (`parent: None`), each on any harness, shown
  as tabs; this is independent of delegation (subagents are never tabs —
  they nest under the session that delegated them). Sessions carry
  `tab_order: i64` (default `created_at` ms; `ReorderTabs { worktree,
  sessions }` rewrites it) and `hidden: bool` (closing a tab hides it and
  stops it if live; history is kept and it can be reopened). `UpdateSession
  { id, title?, hidden?, tab_order? }` renames/hides/reorders one tab.
  `SessionFilter { top_level, include_hidden, … }` lists a worktree's tabs in
  `tab_order` (served by the `(worktree_id, parent_id, tab_order, id)` index
  when hidden tabs are included, `sessions_tabs` otherwise). Concurrent
  agents in one checkout are allowed by design (the worktree lease is a
  count); fleet does not serialize their edits.
  Tab edits are safe against races: **closing stops first, then hides** (if
  the stop fails the tab stays visible and the error is returned, so a hidden
  tab never has a running agent); a **hidden session refuses turns**
  (`SendTurn`/`Steer` answer `Conflict` with a hint to reopen it, because a
  message must not quietly resurrect a closed tab — reopening is
  `UpdateSession { hidden: false }`); an edit of a tab whose agent is
  starting, resuming or ending **waits** for that (up to 30 s, woken by the
  session index, never polling-and-failing) and then applies; `ReorderTabs`
  is **serialized per worktree**, validates every listed session before it
  writes, and puts already-moved tabs back if a write fails.
- **Pins (sessions and worktrees)** — `Session.pinned` and `Worktree.pinned`
  (`bool`, omitted when `false`) put a row in the pinned section at the top
  of the GUI sidebar. A pin is **daemon state**, shared by every GUI and CLI
  of the daemon, and a flag **on the row**, not a separate table: a deleted
  row takes its pin with it, so no pin outlives its row and nothing cleans
  pins up. It is a display preference: it never changes what a session or an
  agent can do. Lifecycle:

  | Event | Pin |
  |---|---|
  | Session stopped, parked, interrupted, closed (`hidden`); daemon restart | Kept (a closed session leaves the sidebar until it is reopened; `fleet pin list` shows it) |
  | Worktree removed or detached; a session row fleet deletes (internal cleanup only) | Removed with the row |
  | Session whose worktree is removed | Kept: worktree removal deletes only the worktree row (`worktrees/lifecycle.rs`), so the session row and its pin stay; the GUI shows such a session in neither section, `fleet pin list` lists it and `fleet unpin` clears it |
  | New session, fork, delegate | Starts unpinned (a fork does not copy the pin) |
  | Worktree recycled | Kept |
  | Worktree reused for new work | The new row starts unpinned, as its group does |
  | Worktree being created or removed | `update_worktree.pinned` answers `Conflict`, as the label does |

  Authority: `update_session` and `update_worktree` are `Change`, so the
  person may pin and unpin anything (the CLI is how agents pin things for
  the person). An agent needs reach to pin or unpin a session: one reach
  rule, the same as `update_session_settings`, covers every
  `update_session` field, so a field cannot be changed on a session the
  agent may not otherwise change. The `fleet::audit` line of a request
  that sets `pinned` also carries `target` (the row id) and `pinned` (the
  requested value); it is written before dispatch, so it records the
  request (a no-op retry included), not the result.
- **Order (the user's order of projects, worktrees and sessions)** —
  daemon state, so every client shows the same order and a move made in one
  window or from the CLI shows up everywhere (`fleet_core::order`). Every
  orderable row has a sort key: `Project.rank` / `Worktree.rank` (optional,
  absent until the row is moved) or else its creation time in ms; a session's
  `tab_order` (above). Siblings sort by `(key, id)`: all projects; a project's
  worktrees; a worktree's top-level sessions (hidden ones included); a
  parent's delegates. A row nobody moved keeps its creation order, so
  existing installs look unchanged, and a new row (created now) sorts last.
  `plan_move` puts a moved row between its new neighbours with **one write**,
  keeping every key at or below the current time (so the "new rows last"
  rule holds); only when two neighbours have no integer left between them
  (or a tail move finds no room below now) are that row's siblings spread out
  again, a rebalance of O(siblings), never of anything else. A move never
  changes structure: no worktree to another project, no session to another
  worktree or parent, no top-level session among delegates or back; the
  daemon refuses such a request with `InvalidRequest`. A session moves with
  its delegate subtree because its delegates keep their parent and their own
  order. Moves of one sibling group are serialized: top-level sessions share
  `ReorderTabs`'s per-worktree lock, delegates a per-parent lock, worktrees
  one per project, projects one. Every full-row writer of projects and
  worktrees keeps the current rank (in memory, in the store, where an upsert
  without a rank keeps the stored one, and in the events it publishes).
  Project and worktree ranks are written in one transaction; a session
  rebalance goes row by row through each session's owner, so one that fails
  part way puts the rows it moved back (best effort, like `ReorderTabs`) and
  returns the error.
- **Session lifecycle: park, stop, shutdown, resume.** Three ways a live
  session loses its harness process, and one way back.
  - *Park* (idle parking, eviction, `park_session`) releases the process of an
    idle session; the row keeps the native id; the next message resumes it.
    Idle-timeout parks increment `idle_parks` per actor before publishing
    `Parked`; the counter does not wait for the rest of the reaper's batch.
    Codex waits at most 2 s for `thread/archive`. If it fails or times out
    while the connection is open, the adapter does not stop the shared
    app-server and does not fail the session (a slow cleanup of
    one idle thread interrupted every running turn on its process). Instead it
    *quarantines* the thread in the process pool: the process drains (it takes
    no new threads or resumes, its other sessions keep their running turns,
    approvals and new turns, and it stops when its last lease leaves), the
    closing session exits at once with its thread id, and the archive request
    goes on in the background with the full request timeout (sent once more
    if it failed). A resume, fork or plugin transition of a quarantined thread
    waits until the old process confirms the archive or has stopped, at most
    `release_wait` (60 s), and then fails as retryable `unavailable`; it never
    loads the thread beside a live old writer. An unconfirmed stop of that
    process keeps the thread refused. A process that drains for more than 2 h
    is logged, never stopped for this cause; daemon shutdown stops every
    process, drained ones included. When the closing session held the last
    lease, the drained process stops at once and that session awaits the stop
    result, so an unconfirmed stop fails it (persisted, never resumable) as
    before. Each quarantine is also written to `run/codex-quarantine.json`
    with the old app-server's pid and start time (reading them sends no
    signal). After a restart, an open of that thread waits while that exact
    process still exists: the restart's orphan sweep signals nothing (an old
    app-server exits on the EOF of the stdin its dead daemon held) and does
    not wait. Because a crash can leave a
    refusal out of the log, fleetd also hands the Codex driver every
    `codex app-server` the sweep found still running (pid and start time, from
    `children.json`), and every load of an existing Codex thread waits until
    all of them are confirmed gone (bounded by `release_wait`, then a
    retryable `unavailable`), whatever the log holds. The
    sweep keeps each survivor in the child registry until a later restart
    finds it gone, and those identities are also kept in the quarantine log
    (`swept`) and removed only after each exit is confirmed: a second restart
    before they exit still refuses loads. Opens of one thread (resume,
    fork, transition) and its quarantine are serialized from this check
    through the load. The rule for every uncertain state is to retire (the
    pre-#57 behavior), never to quarantine: a quarantine that cannot take the
    thread's lock within 500 ms, an unknown process identity or a failed log
    write retires the process, and the thread stays refused (in memory) until
    that stop is confirmed, so no waiting open loads it in between; a log that cannot be read refuses every load
    of an existing Codex thread (retryable `unavailable`) and is not written
    over until it is repaired or removed; a process whose existence cannot
    be read counts as alive; and a quarantined thread whose route is lost
    while the connection is open retires its process. A closed connection, or an unconfirmed unload while Codex has not
    confirmed the session's own turn over (by `turn/completed`; a watchdog end
    does not count), still stops the process at once: then all
    threads on it await the same process-stop barrier before publishing their
    exit, confirmed termination permits
    parking and resume, and unconfirmed termination keeps the failed-close
    rule and refuses resume. The next resume opens a fresh process and reloads
    the conversation from Codex's rollout; an archive whose reply was lost is
    handled by unarchiving before resume.
  - *Stop* (`stop_session`, closing a tab, a tree stop, a forced worktree
    removal) is the **user's decision** to end the agent: a running turn is
    ended as `Interrupted` and the state is `Stopped`. The row still keeps
    the native id (Claude conversation id, Codex thread id), so `Stopped` is
    not strictly final.
  - *Shutdown* (client `shutdown`, the first SIGTERM/SIGINT/SIGHUP, idle-exit)
    **never ends resumable work.** Every live session whose harness reports
    `resume` and that has a native id ends `Parked`, whatever it is doing,
    including a session mid-turn or awaiting approval (the harness'
    `parkable()` is about idle parking and is not consulted). A session with a
    turn running is first told why (`Notice` `daemon_restarted`, "Interrupted:
    the daemon restarted", which names any pending approvals it cancels), then
    interrupted through the harness for up to 3 s so the conversation on disk
    is consistent, then closed; whatever the harness did not end in that grace
    is ended by the close (turn `Interrupted`, approvals `Cancelled`). Only a
    session that genuinely cannot resume (no native id, or a harness without
    resume such as an ACP agent without `loadSession`) is `Stopped`, with a
    `stopped_at_shutdown` notice saying why. All sessions close in parallel
    (256 at a time, sessions with a turn running first) under one 20 s
    budget; Codex's exit grace is 16 s (up to 6 s of teardown RPCs plus the
    9 s process-stop ladder), other harnesses' is 10 s. The daemon logs the count,
    the parked/stopped/failed totals and the elapsed time. A close that finds
    its actor already gone counts as `ended_before_close`, not as a failure. Whatever is still open
    when the budget runs out keeps
    its live row, and the next start recovers it as `Parked` (crash recovery
    is the safety net, not the plan). A session still opening when shutdown
    begins is parked the same way when its open returns.
  - *Interrupted work.* A live session closed by shutdown carries an
    `interrupted` record in the same row write as `Parked` or `Stopped`:
    its timestamp, `shutdown` cause, whether a turn was in progress (including
    a pending start or approval), and how many approvals were cancelled,
    captured before draining the harness. Actors outside the active shutdown
    close batch also capture this snapshot before handling harness events, so
    retirement of a shared Codex process cannot park a sibling without its
    interruption record. Later snapshots retain the first timestamp and any
    mid-turn observation. They check the active turn's continuation flag again
    and count each pending approval once. Sequential late approvals increase
    the total. The actor refreshes the snapshot before approval removal, turn
    end, and exit.
    Crash recovery records `crash`
    only for rows recovered as `Parked`, with zero known approvals. Another
    interruption keeps the original timestamp and remembers either turn
    being in progress, except that a shutdown or crash never replaces a
    `usage_limit` record. Idle parking and a person's Stop create no record.
    Every record change publishes `SessionUpserted`; indexed interrupted
    listings visit only recorded rows and filter by `cause`
    (`interrupted_cause`). A person's resume, message, Stop or tab close
    clears it, including lifecycle no-ops. Dismiss checks reach and permission
    inside the row edit that clears each record. It cancels the session's
    usage-limit retry only after the clear succeeds. A failed interrupted
    resume keeps the record with `resume_error` only if its timestamp still
    matches (a concurrent stop or dismiss wins).
    An explicit resume and a bulk restart resume check the caller's current
    reach and permission in the row edit that clears a stop. They check
    again after admission when they reopen the root. A stopped descendant
    has no admission step: they check before its row reopen is announced. A
    cold open checks again in the startup task after endpoint and plugin
    preparation, just before the harness driver opens; a refusal there opens
    no harness. It checks once more after the driver opened and before the
    broker is told of the reopen; a refusal there closes the harness that
    already opened and changes no broker state. **Named limit:** the window
    between the check before the open and the open itself includes the
    adapter's own wait inside `driver.open` (Codex, for example, waits for
    a thread slot before it opens). So a harness may open after the caller's
    authority narrowed, but the check after the open closes it, and no turn
    runs without the later checks.

    *Usage-limit stop.* A failed turn with limit evidence or a retry hint writes
    `usage_limit`, `mid_turn: true` and `limit: UsageLimitStop { resets_at,
    kind, endpoint, short_retry }` at the turn end. It writes this whether or not automatic
    retry is on. It writes nothing when a person's Stop closes the session, or
    for a delegate turn inside an active delegation run. A shutdown or crash
    keeps `cause`, `limit` and `at` (`merge_interruption`) and ORs in
    `mid_turn`. Automatic restart recovery (`resume_interrupted` with
    `automatic`) skips these rows, because the scheduled retry owns their
    timing. A continuation of such a row sends `USAGE_RESUME_TEXT`, not the
    restart text. A compaction does not clear a usage-limit stop or cancel its
    retry. Restart interruption records keep the existing main-branch
    behavior. Startup reconciles each stop with the scheduler (see
    "Scheduled sends"). `resume_interrupted` and `dismiss_interrupted` take
    `cause`. With `all`, they select the rows whose own record has that
    cause. An id whose record has another cause is refused. A request with a
    continuation checks current reach and permission for each row. For a
    usage-limit row, the request schedules a separate send at `now + 10 s ×
    its 0-based position` in the request
    (`ScheduledSendService::expedite_usage_resumes`).
    It leaves the automatic retry untouched and works even when automatic
    retry is off. The send carries `USAGE_RESUME_TEXT`, the same stop's `at`,
    and the requesting caller as its `creator`, so dispatch checks that
    caller's authority again. A pending caller-created send for the same stop
    is reused only when the same caller created it and its text is still
    `USAGE_RESUME_TEXT`. A row whose session has a newer stop is
    refused. The request reopens no usage-limit session and starts no harness.
    It lists each row in `InterruptedOutcome.queued`. Each retry later uses
    normal scheduled-send dispatch, with `System` provenance, the idle-or-parked
    check, and the `stop_at` guard. The first accepted turn clears the record,
    and the other send is cancelled as `superseded`. With
    `continue_turns: false`, the request clears a usage-limit record and
    cancels its retry without reopening the session. During shutdown or crash
    recovery with `continue_turns: false`, Fleet can open an eligible idle
    Antigravity delegate’s harness without sending a continuation.
    Clients check `sessions.usage_limited` before they send `cause` or
    `interrupted_cause`.

    `get_on_restart` / `set_on_restart` choose `auto_resume` (default) or
    `manual`, stored in daemon `kv`, with no `config.toml` key. Forgetting
    the stored choice restores the default; a change announces the
    `on_restart` catalog. Once the broker has recovered and the server is
    serving, one background recovery task reopens interrupted roots through
    ordinary admission, `max_starting` and worktree leases. It bounds
    outstanding reopens and shutdown cancels its waits. Manual mode starts
    nothing. Interrupted delegates reopen as parked rows unless they need a
    continuation or are idle Antigravity delegates; person-stopped descendants
    are never selected.
    Startup recovery checks the Antigravity automatic-resume guard before
    reopening a session or sending a continuation. With `[antigravity]
    auto_resume = false`, it leaves the session parked and
    records a visible note. The guard does not restrict manual resume.
    An interrupted Antigravity session counts as resumed only after recovery
    opens or finds a live harness. If the driver or agent is missing, the
    agent is unavailable, or the reopen only restores a parked row, recovery
    keeps the interruption and records the reason. Recovery opens the harness
    for idle Antigravity delegates when the guard permits it, unless an
    ancestor is stopped or missing. Roots that wait for a saved model choice
    stay parked and keep the interruption. Usage-limit retries check
    availability before recovery schedules or dispatches them.
    Only acceptance by a live harness clears the interruption on a retry.
    Both automatic and manual restart recovery wait for the worktree index
    before reopening shutdown or crash sessions. Usage-limit requests do
    not need that wait because they do not reopen sessions.

    A shutdown or crash record resumed with continuation gets one System turn:
    "The fleet daemon restarted and interrupted your last turn. Continue
    where you left off." Held delegate reports lead this turn just as they
    lead a person's message, with the same claim rollback if rejected. Its
    record stays until the actor accepts the turn. A continuation
    waits up to 30 s when the actor or resumed native harness refuses it as
    busy (Claude can briefly report a native turn after initialize). Only a
    definite busy refusal is retried; timeouts are ambiguous and are never
    retried. Shutdown or a changed interruption cancels the wait. Each
    recovery logs its session id and publishes `restart_resumed`,
    `restart_continued`, or `restart_resume_failed` notices; failures retain
    `resume_error`, and a failure to persist that error is logged separately.
    A delegate continuation
    uses its parent's broker follow-up path (tree concurrency, a new
    generation and completion notice). Idle sessions get no turn. If the
    interrupted turn was itself this restart continuation, `continued` is
    recorded and automatic recovery reopens it without continuing again;
    an explicit interrupted resume may still continue it. The actor batches
    an active continuation's private store marker with the session row, then
    clears it with the turn's end; crash recovery can therefore recognize
    the same continuation even after its interruption record was cleared.
  - *Resume* (`resume_session`, `fleet session resume`, `fleet_session_resume`,
    the GUI's **Resume**) brings a `Stopped` (or `Parked`) session back: its
    row is reopened and its harness is started on the native conversation
    through the ordinary open path (admission, worktree lease, resume spec),
    so it ends `idle`, ready, **without a turn being sent**. It is allowed for
    any stopped session that qualifies now (a registered driver with the
    `resume` capability and a native id), **whatever stopped it, including the
    user's own Stop** and rows written by older builds, which carry no stop
    reason. A session that does not qualify is refused with `Unsupported` and
    the reason; a `Failed` or closed (hidden) session, or one whose working
    directory is gone, with `Conflict`; a live session is left as it is. If
    the harness fails to start, the row stays `parked` (it still resumes on
    its next message) and the error says so. `scope: tree` also reopens the
    stopped descendants, but only as `parked`: starting a process per
    delegate of a large tree at once is what admission exists to prevent, and
    a parked delegate resumes on its first message anyway; those that cannot
    be reopened are listed in the answer (`refused`), not failed.
  - *Fork* (`fork_session`, `fleet session fork`, `fleet_session_fork`, the
    GUI's **Fork** in the session's `…` menu) makes a **new top-level session
    in the same worktree** (or cwd) from a settled one, with the source's
    harness, model, effort, permission mode, endpoint and plugin selection.
    An explicit native sign-in choice takes precedence over a stored profile.
    A fork never picks up a daemon default endpoint that its source did not use.
    After admission, the fork reads the source's route under the source tree's
    route permit and holds that permit through the driver open. It sees endpoint
    choices committed before that read.
    It opens through the ordinary create path (worktree lease, admission)
    from the source's native ref. Claude uses the captured native point.
    ACP uses its latest-only operation only when that point is confirmed latest.
    Codex forks unchanged from main.
    The row records the fork's own native id,
    never the source's. After the native fork opens and before it is
    registered, fleet copies the source's ended turns (through the captured
    point on Claude and ACP), their items and input records, and the persisted
    turnless items (`WriteCmd::CopyTranscript`, ids and order kept). The source is checked after
    admission and again after route validation. The fork takes its last turn
    from the source after validation.
    If the requester disconnects during validation, no fork is created.
    The daemon checks that the caller may use the inherited permission mode
    before copying history and again before registering the opened fork.
    It is titled `"<title> (fork)"`
    (not suffixed twice), moved right after the source among the worktree's
    tabs (`move_session … after`), and ends `idle` with no turn; the source is
    left exactly as it was. Nothing pending travels: staged attachments,
    pending approvals, a pending plan and queued messages stay with the
    source. Refused with `Unsupported` when the harness lacks `fork`.
    An unconfirmed ACP copy point is a retryable `Conflict`. Claude and ACP
    need a recorded native point. A legacy turn without an item-sequence
    position can still block a checked copy. Refused with `Conflict` while a
    turn runs or waits on an approval (the native history is still being
    written; no harness forks mid-turn here), for a delegate, a closed tab, or
    a `Starting`/`Failed` session. A caller cannot select a different point.
    This follows Canopy's "fork chat" for the
    whole-history case (same worktree, beside the source, selected, idle).

    | Step | Rule |
    | --- | --- |
    | Prepare route | A fork preserves an explicit native sign-in choice. For Antigravity, take the tree route permit before selecting the source route. For other harnesses, validate before taking that permit. A source route edit during validation does not move an already prepared route, except that a new native sign-in choice refuses a prepared endpoint route. The permit follows the native open until it returns or 150 seconds after admission, even if the caller cancels. Recovery uses the route prepared for the child. |
    | Capture and open | Capture a durable native boundary after validation for Claude and ACP. Claude opens at the exact recorded point. A later unsolicited turn is outside the copy. ACP opens at latest (`at: None`) only when the source hold excludes input, no native input is queued or in flight, and the recorded copy point is still the latest native point. Each new turn reserves a position in item sequence, even when it has no items. Use that position, not end time, for the SQL cutoff and the latest-point check. Legacy itemless turns with no recorded position leave the cutoff unconfirmed; refuse instead of silently omitting them or guessing their order. If the ACP source is not quiet at the recorded point, return a retryable `Conflict` that explains why. Codex uses its existing unpinned native fork and unbounded SQL transcript copy, without a history checkpoint. |
    | Register | Check the caller's authority after restoring the transcript. In both copy and registration, check the epoch and claim the commit fence in one writer step, serialized with epoch changes. A changed epoch refuses the transaction. |
    | Discard | A close request is not cleanup proof. Delete the reservation only after confirmed native discard, proof the driver was never called, confirmed reap of the dedicated Claude child, or a definite Claude open failure before the process starts. The Claude adapter reports every successful spawn before initialization. ACP cleanup uses the same gateway launch environment as normal open. Codex cleanup uses the shared app-server profile builder. An open timeout or missing handle alone is not proof. Otherwise retain the reservation for recovery. |
    | Recover history | A reap proves that the adapter is quiet, not that the transcript agrees. Keep a turnless fence if agreement remains unknown. Delete the pending row only on proven agreement. Report an unresolved conflict visibly. A synthetic end does not replace the last native turn or its capture boundary. |

    The ACP latest-point check compares against the recorded source point.
    It does not advance that point to a newer transcript boundary.
    Tests open a quiet ACP fork at the recorded point, refuse dispatch before
    `TurnStarted`, and refuse a newer native point without opening a child.

    **Fork reservation lifecycle.** A handoff here means changing the source's
    harness or native conversation before a later fork. It never retargets a
    reservation already made for a child.

    | Phase | Claude | Claude after handoff | Codex | Codex after handoff | ACP | ACP after handoff |
    |---|---|---|---|---|---|---|
    | Dispatch checkpoint | One row per turn. A turnless marker has its own row. A checked fork refuses any unresolved row or lookup error. | Check all outgoing rows before applying or parking. On a blocking row or lookup error, defer the handoff, post a notice, and send on Claude. | No Codex checkpoint; send and resume are unchanged. | Check the outgoing harness, not the target. Apply the same handoff rules. | One row per turn. A turnless marker has its own row. A checked fork refuses any unresolved row or lookup error. | Check all outgoing rows before applying or parking. On a blocking row or lookup error, defer the handoff, post a notice, and send on ACP. |
    | Reconcile dispatch | Repair only the matching row. A durable native end, not a local end followed by closure, settles that turn's checkpoint-write-only failure. Failure-write retries retain the original owner and binding. | Exit proof for a bound turnless marker must match its PID and start time. The opening actor can certify an unbound marker with its nonce. Retry a timed-out proof write. Report an expected marker with no match as a close error, not proof. Proceed silently if the transcript is complete; otherwise post a notice naming the possible gap. Keep the checked-fork restriction until native history agrees. | No change. | Apply the same rule to outgoing checked harnesses. | Apply the same turn-specific repair. An unconfirmed report rules out only its own native conversation. | Apply the same rules using the shared process identity. Closing a slot or exiting a replacement process is not proof for the original marker. |
    | Reserve | Save the prepared route and exact source point before open. | Check the outgoing checkpoint before handoff. Reserve only a point from the current conversation. | Save the prepared route before unpinned open. | Check the outgoing checkpoint before handoff. Reserve on the current route. | Save the prepared route and the quiet, current source point before open. | Check the outgoing checkpoint before handoff. Require a point from the current conversation. |
    | Child created | Track the dedicated process from spawn. | Track the new Claude process, never the outgoing one. | Keep the child private while the native request runs. | Keep the new Codex child private on its prepared route. | Keep the child private while the native request runs. | Keep the new ACP child private on its prepared route. |
    | Native ID learned | Save the ID as soon as it is available, including after cancellation. | Save the new Claude ID against its reservation. | Save the reply ID before initialization continues, including on a late reply. | Save the new Codex ID against its reservation. | Save the reply ID before open-time settings, including on a late reply. | Save the new ACP ID against its reservation. |
    | Open | Use the exact recorded point. | Use the exact point of the current conversation. | Use main's unpinned open. | Use main's unpinned open on the current conversation. | Open at latest only while the recorded point still agrees. | Open at latest only while the current conversation and its point still agree. |
    | Publish | Register after the authority and commit-fence checks. | Register the child of the checked conversation only. | Register after the authority and commit-fence checks. | Register the child of the current conversation only. | Register after the authority and commit-fence checks. | Register the child of the checked conversation only. |
    | Discard requested | Stop the live child; retain the reservation until proven. | Stop the reserved Claude child, not the outgoing conversation. | Archive the known ID with the shared launch profile and source environment. | Use the reserved Codex route and inheritance scope. | Close the known ID on the reserved route with the normal launch environment. | Use the reserved ACP route, not the outgoing route. |
    | Discard confirmed | Clear on confirmed discard or dedicated reap, or proof no process started. | Apply the same proof to the reserved Claude child. | Clear on confirmed archive, including a late reply or an already archived result, or proof the driver was never called. | Apply the same proof to the reserved Codex child. | Clear on confirmed close, including a late reply or an already closed result, or proof the driver was never called. | Apply the same proof to the reserved ACP child. |
    | Caller cancel | Keep the child private; retain unknown identity unless no spawn is proven. | Use the reserved child and route for cleanup. | Keep the child private; retain an unknown ID and record any late reply. | Ignore later route changes; clean up the reserved child. | Keep the child private; retain an unknown ID and record any late reply. | Ignore later route changes; clean up the reserved child. |
    | Restart recovery | Retry known cleanup or use confirmed dedicated reap; retain without proof. | Recover using the reserved Claude route and identity. | Retry archive of a known ID; retain unknown IDs and unconfirmed discards. | Recover using the reserved Codex route and identity. | Retry close of a known ID; retain unknown IDs and unconfirmed discards. | Recover using the reserved ACP route and identity. |

    Recovery writes a local end to its own turn record and makes it the
    visible `last_turn` only if it does not replace a newer outcome. It also
    restores a legacy ended row without `native_end` as a visible outcome.
    Neither establishes a native fork point. A native point belongs to the
    harness and native conversation that recorded it. A checked copy binds
    its captured boundary to the new child conversation; other inherited
    ends are not rebound. Check the outgoing harness before a handoff,
    regardless of its target. A provisional target open
    does not write to the outgoing conversation's checkpoint. Wait reports
    a recovered non-completed outcome even when its session is parked.
    Restart sweep proof that the old children are gone counts as exit
    proof, not transcript agreement. Restart and automatic resume proceed
    even without that proof.

    | Checkpoint phase | Checked fork | Handoff and send |
    | --- | --- | --- |
    | Record | Each dispatch owns a row keyed by session and turn. The turnless marker is a separate row. A reopen issues an opening nonce and binds its marker to the observed process (PID and start time), never to a replacement. Failure class and exit proof belong to the exact row. Retrying a failure write retains the original owner and does not remove a binding. | A checkpoint never prevents a send or resume. |
    | Check | Refuse if any unresolved row exists or the lookup fails. | Check all outgoing rows. On a blocking row or lookup error, defer only the handoff. A live or cold send runs on the current harness, leaves the handoff pending, and posts the notice. |
    | Reconcile | Repair only the matching turn; never remove or downgrade another turn's evidence. A clean durable native end clears its own promotion or checkpoint-write-only failure and may clear a stale turnless marker. A local end with late closure does not settle a checkpoint-write-only failure. Any other write failure needs proof of native history agreement. | Confirmed exit covers the actor's owned turns. A bound turnless marker requires the exact PID and start time; the opening actor can certify an unbound marker with its nonce. Each proof write has five seconds, with one retry using the same identity. The turnless marker proof checks its time budget once, before its first inline try. Before 20 seconds have passed it makes up to two tries, and the second can start after 20 seconds; at or after 20 seconds it makes one try. The budget starts when the close begins, or after the process exit wait when no close is in progress; a refused close leaves no start. After a timeout or a transient store error (SQLite, full disk or commit failure), a background retry writes it again about once a second for a fixed number of tries; it needs a non-empty claim count of the session that stays unchanged, and a lasting store error (a refusal is one), shutdown or a change of that claim count (such as an opening) stops it. A proof write that timed out can still commit later; the store owner guard stops it from changing the marker of another owner. A later failure write leaves a proven marker that already records a failure as it is. An expected marker with no matching row is not an acknowledgment: the close reports the failure, the marker record stays unresolved and holds no dispatch, and only a failed turn proof holds dispatch until its retry succeeds. With proof, proceed silently if Fleet holds the complete transcript (including recovery of the only missing end); otherwise name the possible gap in a notice. A reap alone proves quiet, not completeness. |
    | Report | Keep each unconfirmed dispatch under its turn ID and capture its native conversation at dispatch. ACP checks only reports for the conversation it would fork. Remove the matching report on reconciliation with exit proof and a durable outcome, or on a matching clean durable native end. Detail shows the newest remaining report. | Never replay an unconfirmed dispatch. |

    - *Claude and ACP snapshot model.* Preflight refuses an unsettled source
      with `Conflict`, without taking a history hold or waiting for admission.
      Compare the preflight harness and native conversation ID after
      admission. Refuse a changed conversation before reserving a child.
      Keep the model-check and compaction exclusion after admission. Ordinary
      turns may complete during route validation. After validation, try to
      take a shared history hold without waiting. Under that hold, check that
      the source is settled again and capture its native ref and last durable
      turn. The native fork and checked SQL copy use that point. The copy
      includes the ended turns and their items and input records, and persisted
      turnless items, but not the source's `SessionCreated` item. A missing turn
      record does not count as an ended turn. Stage the input records with the
      private copy and publish them in the registration transaction. Keep the
      existing authority and source checks.
    - *Conflicting writers.* Ordinary, scheduled, resumed, and broker-notice
      turns all take the source mutation hold **before** the adapter call.
      Keep it for native writes and all linked items and turn records until
      the adapter is quiet and the writer confirms that the turn, transcript
      and settled state committed, or until the adapter confirms nothing
      started and any local writes have settled. Plain resume and all other
      source reopens conflict before `driver.open`, even with no prompt.
      They protect native refs and opening items through commit,
      with no gap before a first turn takes over. A steer, approval answer
      or interrupt that can write history stays with its original turn; an
      in-flight or ambiguous steer keeps the source unforkable after turn end
      until the adapter proves it cannot start another turn or write more.
      Compaction follows the same durable release rule. A failed history or
      state write, or an uncertain dispatch, leaves the source unforkable
      until native history is quiet **and** its durable transcript and settled
      state are reconciled. A timeout, an apparent `Idle`, or a reopen alone
      does not prove both. Attempt the durable recovery checkpoint before a
      history-changing call. If it cannot be written, invalidate fork
      eligibility; the checkpoint is not a send or open precondition.
    - *Dispatch checkpoint.* **None** means no pending row. A **turnless
      marker** is a durable pending row without a turn id; write it before a
      turnless native operation. It can outlast the operation if history is
      still unreconciled. **Promoted** means
      the pending row has the durable id of a dispatch that may reach or
      have reached the adapter. **Settled** means the quiet native history
      and durable transcript and state agree; settlement removes the pending
      row. None alone is not proof of settlement. Fork requires settlement.
      Step 2 tests use bounded event gates, not sleeps.
      - **Dispatch accepted:** Insert a row for the new id. Existing rows,
        including any turnless marker, remain independent.
        After the write attempt, recheck the final prompt guard,
        including scheduled-send supersession and the authority epoch,
        immediately before the adapter call. Do not await unrelated work
        after that check. Pass the checked
        epoch to the adapter for its commit check. Acceptance keeps the
        promotion. Test: gate adapter entry and read the durable id there.
      - **Final guard refused:** With the new id durable and no adapter call,
        conditionally remove the new row without touching a prior marker. Test:
        revoke authority during the write and verify no call and restoration.
      - **Adapter refused:** With the id durable, a definite not-sent reply
        uses the same restore. A timeout or ambiguous reply keeps the id.
        Restore only the row for this session and refused turn id. Read back
        absence of that exact row after the writer finishes. Do not touch a
        different id. Test: fail the restore, then verify that a retry for
        the old id cannot change a newer checkpoint or clear its block.
      - **Restore not confirmed:** Bound each restore and read-back attempt
        to five seconds total. If it cannot confirm restoration, show
        `dispatch blocked` and the reason `checkpoint restore not confirmed`
        in session detail and refuse checked forks only. The live actor owns
        reconciliation; on teardown it hands the refused id and prior state
        to the daemon's session recovery, which owns parked and stopped rows.
        Neither delays another send. Clear this fork restriction when
        read-back confirms the restore or restart recovery durably retires
        the same id. A remaining turnless marker still excludes a fork.
        Test: fail restoration for live, parked and stopped sessions; check
        the visible block, then verify each owner clears it only on proof.
      - **`TurnStarted`:** Persist the matching running turn and keep its
        promotion if one was written. An older promotion remains in place
        until it reconciles; a new turn cannot retire it. Test: release the
        start event and verify that a matching promotion still names that turn.
      - **Normal turn end:** The actor owns the promoted id until the matching
        end is durable and the adapter is known to be quiet. Clear it when
        history agrees. Earlier uncertainty remains on its own row.
        Test: a normal end clears the promotion and permits a fork of the
        settled history.
      - **Failed turn end:** Use the same rule. A local failure event, even
        when durable, is not native closure. With exit proof, a write failure
        stays on its turn; other uncertainty can become a turnless fence. A definite
        Codex start refusal remains the newest visible outcome; it is not a
        native turn end.
        Pooled-thread idleness alone is not proof for a specific turn. Test:
        persist a local failure and delay native closure; verify the matching
        id still blocks forks, then verify demotion on confirmed
        quiescence without using it as a fork point.
      - **Settlement failure:** Keep the last durable checkpoint, including
        its id if promoted. Do not claim settlement or overwrite that id on
        a new send. The live actor retries within five seconds; daemon
        recovery takes over on teardown or restart. Read back the same id
        after a settlement timeout; clear its block if the write committed.
        Retain and retry a matching end that could not be written. Read back
        the retained end with a five-second bound. If it committed, settle
        when native closure is confirmed. Recovery
        uses a matching end on the session row if the turn record is missing
        its outcome. Confirmed recovery deletes the checkpoint only when
        history agreement is proven. If agreement is unknown, keep a turnless
        fence for turnless work or retain evidence on the matching turn.
        A confirmed reap proves quiescence, not history agreement.
        A failed settlement stays visible.
        Recovery requires a confirmed process exit or reap
        for proof of quiescence. An ACP exit after a native close timeout
        does not prove quiescence. Without
        proof, session detail shows an unresolved `dispatch blocked` status
        for fork eligibility only. Its reason
        says that process exit is not confirmed and points to the person-only
        repair below. Neither time alone nor another
        turn's clean end can clear the block for an unresolved promotion or
        a write-failure fence.
        Test: reject settlement and the actor retry, then verify
        recovery clears the id only with proof and otherwise keeps the block.
      - **Crash before `TurnStarted`:** A durable promotion survives without
        a running row or start event. It identifies a possibly sent turn,
        not proof that the adapter received it. Test: crash at adapter entry
        before the start event and verify recovery finds that exact id.
      - **Restart:** Reconcile pending checkpoints on all rows, including
        parked and stopped. Normal restart and auto-resume are independent of
        reconciliation. Restore a proven refusal;
        reuse a committed end or record interruption only with durable
        evidence of native acceptance.
        If the durable id could be a refusal or a possibly sent turn, record
        `dispatch unconfirmed` with that id in session detail, not a confirmed
        interruption. Never replay it. Retire the id only when the previous
        adapter is known to be quiet and the resolution is durable. Until
        then, keep the fork restriction and show the reason in session detail.
        Keep the matching write-failure row, or a turnless marker for an
        exited dispatch without a write failure, if agreement is unknown. A turnless
        marker does not invent an interrupted turn. Test: restart after a failed
        restore on a parked or stopped row; verify the unconfirmed outcome,
        no replay, and a fresh durable id before a second send.
      - **Resumable harness exit:** Keep the promoted id until the outcome
        and parked state commit and the adapter is known to be quiet. An
        exit after an ambiguous dispatch with no `TurnStarted` records
        `dispatch unconfirmed`, not an interruption: exit can prove quiet,
        not acceptance. Keep the matching write-failure row or a turnless
        marker if native agreement is unknown. Test: gate the exit commit for a confirmed running turn and
        for an ambiguous dispatch; verify the id before commit, then check
        the outcome and marker in each case.
      - **Scheduled-send supersession:** The final actor check after the
        durable write is the cutoff. A retry superseded by that check takes
        the final-guard refusal path. Supersession after the cutoff does not
        cancel an already accepted dispatch. Test: supersede during the write
        and verify restore with no call; supersede after the check and verify
        the accepted dispatch proceeds once.
    - *Permanent dispatch-block repair.* This is a local
      person's attestation, not native closure, exit proof, or permission to
      replay. The following rows distinguish repair from ordinary recovery.
      The `path:line` references identify the main baseline before repair.
      Migration `0029_dispatch_repair.sql` adds the durable repair state.

      | Existing evidence | Repair reads | Repair writes and exclusions |
      | --- | --- | --- |
      | **Promoted checkpoint** (`turn_id IS NOT NULL`), one per `(session, turn)`, with start and exit evidence and a captured native conversation when available. Migration 0025 copied old keys without a binding (`crates/fleet-store/src/migrations/0025_dispatch_checkpoints.sql:3`, `crates/fleet-store/src/migrations/0025_dispatch_checkpoints.sql:19`, `crates/fleet-store/src/ops.rs:1697`, `crates/fleet-store/src/forks.rs:411`). | Preview the oldest eligible row (ascending `rowid`). Check acceptance and matching proof for that exact revision; `native_started` is acceptance, not closure. A local end is not a native end. An unbound row follows the same eligibility rules. Use exact-turn or original-owner evidence; a conversation match requires a captured binding. | Retire only `(session, turn, generation)`. Never borrow the session's current binding, demote the row into a turnless marker or change another promoted row's flags, binding, order or generation. |
      | **Promoted write-failure checkpoint.** `Checkpoint` means the checkpoint write alone failed, `EndRecord` means only the matching end may be missing, and `Transcript` means history items may be missing. `transcript_complete` is separate from exit and native agreement (`crates/fleet-store/src/ops.rs:33`, `crates/fleet-store/src/ops.rs:1712`, `crates/fleet-store/src/ops.rs:1729`). | Read the failure class and completeness on the selected turn. A pending failed-write, restore or proof retry is not a permanent block. A matching durable native end refuses manual repair even if normal reconciliation retains evidence of a wider gap. | If the selected row otherwise qualifies, preserve its prior failure class and completeness in the audit. Its repair fence must not read as an ended turn or complete transcript. Never repair another turn's failed write or complete missing history. |
      | **Turnless marker** (`turn_id IS NULL`), at most one per session, independent of all promotions. It covers opening or other turnless work or retained history uncertainty. It can be unowned, opening-owned by nonce, or bound to the observed PID and start time; failure class, transcript completeness and exit proof are still independent (`crates/fleet-store/src/migrations/0025_dispatch_checkpoints.sql:16`, `crates/fleet-store/src/ops.rs:53`, `crates/fleet-store/src/ops.rs:1707`, `crates/fleet-store/src/ops.rs:1755`, `crates/fleet-store/src/ops.rs:1791`, `crates/fleet-daemon/src/sessions/open.rs:653`). | Never a candidate. Read its presence for the remaining-checkpoint guard. Keep main's owner-matched proof and handoff rules, including a notice for a possible transcript gap after exit (`crates/fleet-store/src/forks.rs:317`). | Never insert, clear, bind, replace, mark exited, mark complete or alter a main turnless marker in repair. This includes a marker without an owner and a marker with a write failure. A proof for the repaired turn does not certify the turnless marker. |
      | **Unconfirmed-dispatch report**, one per turn, with nullable native binding (`crates/fleet-store/src/migrations/0025_dispatch_checkpoints.sql:23`, `crates/fleet-store/src/ops.rs:1771`, `crates/fleet-store/src/forks.rs:454`, `crates/fleet-store/src/forks.rs:468`). | Read the selected turn's acceptance evidence. A report is neither a candidate nor proof. An unbound report is visible in session detail but cannot match any exact-conversation query. | Preserve existing reports, including unbound reports. For unknown acceptance and a missing report, insert only the selected turn's report in the same revision-guarded transaction as retirement. Use the captured binding or write both binding fields as `NULL`. Never infer an interruption, change `last_turn`, or replay the turn. |
      | **In-memory unresolved write, restore, or dispatch block**, keyed by turn (or by no turn for turnless work). Main retries settlement and clears confirmed blocks by exact turn (`crates/fleet-daemon/src/sessions/source_use.rs:245`, `crates/fleet-daemon/src/sessions/source_use.rs:279`, `crates/fleet-daemon/src/sessions/source_use.rs:319`, `crates/fleet-daemon/src/sessions/source_use.rs:365`, `crates/fleet-daemon/src/sessions/checkpoint.rs:267`). | Under the repair-exclusive hold, distinguish actionable work from the retired revision's passive block. Include unresolved work for other revisions and for turnless work in the parking decision. | After commit, disarm only the retired revision's continuation and clear only its block before releasing the hold. Never consume any other retry or clear any other block. |
      | **Interruption and restart claim.** A restart claim names a continuation attempt, not the owner of the current `interrupted.mid_turn` flag (`crates/fleet-store/src/migrations/0013_session_interrupted.sql:16`). A new interruption can bind its flag to the exact still-existing promotion when its writer knows the owner. The binding lasts only for that interruption and promotion, not a replacement row. Recovery of a new mid-turn crash replaces the binding in the same transaction, even when the visible interruption is unchanged. It binds the recovered turn if its promotion exists, or clears ownership. | In the repair transaction, require the binding to match the selected checkpoint's current generation. Do not infer ownership from a stale restart claim or an unbound legacy interruption. | Clear `mid_turn` only with that proof. Delete a restart claim only if it names the repaired turn. A later interruption and every other claim remain untouched. |
      | **Repair fence** (new), distinct from the main turnless marker. It records unknown agreement after a particular repair. | Ordinary history-copying forks and handoffs must not treat a repaired source as settled. A repair fence is not a pending dispatch and by itself does not block parking or normal sends. | Create the selected turn's fence atomically with retirement. Leave any earlier repair fence untouched. Clear a fence only with proven agreement at a quiet boundary for that fence's revision. Never use the fence to change ordinary main checkpoint or proof state. |

      - **Repair-exclusive hold.** Close the per-session source-use gate to
        new dispatch, open, fork/handoff, invalidation and teardown work;
        drain admitted work through its final write, proof and retry handoff.
        Work already admitted can finish under its existing permit. Teardown
        owns a permit through final proof, settlement, and actor cleanup;
        publishing a terminal state is not completion. Drain writes already
        handed to the writer even if their acknowledgements timed out. If
        the source is still live or the drain cannot complete in time, refuse
        repair; do not stop the source on the person's behalf. Hold exclusive
        access from the final eligibility check through durable outcome and
        exact-revision in-memory cleanup. A second repair waits or fails
        without writes; after acquiring the hold it must validate its own
        revision again. Preview takes no long-lived hold. Main's dispatch
        holds are counted, and invalidation does not drain by itself
        (`crates/fleet-daemon/src/sessions/source_use.rs:167`,
        `crates/fleet-daemon/src/sessions/source_use.rs:221`,
        `crates/fleet-daemon/src/sessions/actor.rs:9738`).
      - **Writer-side revision fence.** Allocate a durable, non-reused
        generation for each promotion and advance it on changes to the
        checkpoint or its eligibility. `guard_dispatch_write` reads the
        current revision just before each ordinary write for still-authorized
        work, not when that work was first authorized. It also reads the
        turnless stamp if the write can touch that marker. Startup proof uses
        its earlier captured targets instead of reading a new stamp.
        Before any side effect, the writer checks their exact revision in
        the same transaction. A stale operation may not insert a missing row,
        clear a report or turnless marker, or write part of a stale batch.
        Retries retain their stamp unless revalidated as current work for the
        same still-owned promotion. Multi-turn proof/recovery uses exact
        stamped targets, not a session-wide update that can reach later rows.
        Restart also snapshots the revision of an existing **unowned**
        turnless marker. Its exit proof requires the same still-unowned
        revision; a replaced or newly bound marker cannot inherit it.
        Repair cannot change any turnless marker.
        A new dispatch reserves its promotion identity before `BeginHistory`.
        If that write fails before inserting, only the still-admitted attempt
        may create the first row with that identity and checkpoint-write
        failure. If the begin committed despite a lost acknowledgement,
        the fallback must match that same promotion. It must not downgrade
        existing proof or bypass the dispatch fence. A stale continuation
        cannot create or update a row through this fallback. Keep durable
        retirement evidence for the repaired turn even after its history fence clears.
        Repair uses a separate transaction, not ordinary settlement. It
        compares the exact preview revision and refuses a missing, changed,
        or proved target with `Conflict`; it never selects a substitute
        (`crates/fleet-store/src/ops.rs:1712`,
        `crates/fleet-store/src/ops.rs:1826`,
        `crates/fleet-daemon/src/sessions/checkpoint.rs:243`).
      - **Eligibility after upgrade or restart.** Upgrade assigns existing
        promoted rows a revision and an unassessed disposition without
        changing their evidence. Finish startup recovery before preview.
        Ordinary recovery rechecks each outstanding promotion, including
        on parked or stopped sessions. It records a revision-guarded,
        durable disposition: retryable while any restore, settlement or
        proof path remains actionable or unacknowledged; permanently
        unconfirmed only after a successful assessment finds no matching
        proof, no pending retry/write and no remaining owner or proof source
        that recovery can use. This disposition records exhaustion of
        Fleet's recovery paths, not proof of process exit. Matching closure,
        durable native end, confirmed exit or reap leaves the row ineligible
        for repair; ordinary recovery may settle it or retain it for a
        different unresolved gap. An active owner, an incomplete assessment,
        a store error or a timed-out write leaves the row ineligible until
        reassessed; scan completion and reports alone never qualify it.
        Keep observed native closure pending until a guarded proof write
        succeeds. A failed proof write is retried, not treated as missing
        evidence. A settlement attempt's deadline includes its revision
        read; writer retries within that attempt retain the original stamp.
        A failed startup target read is retried before readiness without
        discarding confirmed exit proof. Once captured, a target revision
        and proof generation stay fixed across proof-write retries.
        If startup leaves process recovery pending, the read-only orphan
        recheck feeds its exit proof back only to the revisions captured at
        startup. A changed generation, a later turn or a replacement marker
        is not covered. When there is no eligible checkpoint, the preview
        names the oldest retryable one as not ready and issues no token.
        On restart, revalidate saved dispositions against recovered proof and
        retries before preview. Persist any change with a new revision; an
        unchanged permanent disposition stays eligible once revalidated
        (`crates/fleet-daemon/src/sessions/checkpoint.rs:198`,
        `crates/fleet-daemon/src/sessions/recovery.rs:115`).
      - **Failure attribution and parking.** When teardown alone causes
        `Failed`, the terminal write records the exact causal turn and a
        durable state-transition identity with that state. This also applies
        when the adapter reports unconfirmed exit during an ordinary park,
        before Fleet's exit timer expires. Missing or mixed
        attribution is not inferred from a reason string, an upgraded row,
        or the current checkpoint list. A superseding lifecycle transition
        or unrelated failure invalidates the attribution, even if the new
        state is also `Failed`. An explicit stop invalidates it even when
        the session retains its existing failed state. The attribution
        survives restart and repair of its causal turn. After retiring the selected revision, park in
        the same transaction only if the current failure still matches that
        attribution and no blocker remains. A blocker is any remaining main
        checkpoint for the session (promoted or turnless, including exit-proven write
        failures), or any unresolved in-memory history work other than the
        retired revision's passive block. Read durable blockers in the
        transaction and in-memory blockers under the exclusive hold. This
        uses main's fork restriction, not handoff's weaker predicate; a
        concurrent checkpoint admitted before the hold counts. Reports,
        repair fences and audit records do not count. The last repair may
        park regardless of which repair retired the causal turn. Clear the
        attribution on parking. Preserve deliberate stops, unrelated
        failures, session and native bindings, turn, transcript and input
        records (`crates/fleet-daemon/src/sessions/actor.rs:9706`,
        `crates/fleet-daemon/src/sessions/actor.rs:9745`,
        `crates/fleet-store/src/forks.rs:306`,
        `crates/fleet-store/src/forks.rs:317`).
      - **History and forks.** At the first quiet boundary after repair,
        compare the adapter's native history with the committed transcript
        under the source hold. Agreement during repair can clear only the
        fence installed for the selected revision; startup can reconcile
        each saved fence against its own revision. A best-effort replay
        projection is not proof.
        No adapter currently supplies proof, so a repaired source can only
        use `fleet session fork <source> --fresh-history`, subject to the
        remaining main checkpoint restrictions and ordinary authorization.
        That starts a new native conversation and copies no history or
        source binding. It neither clears a fence nor changes the source.
      - **Authority and claim.** Preview, confirmation and outcome lookup
        require exact daemon-verified `Caller::Person` on the local socket
        before target lookup. `is_person()` also admits `Internal`; reject
        it, agents, delegates, Remote Control and unverified callers. A
        client label is not authentication. Keep the existing
        [process-tree trust limit](#caller-trust-limits). The dry run displays
        the full session and oldest eligible turn IDs and an attempt ID for
        outcome lookup. The person checks that previous native work has
        stopped and types both IDs exactly. The single-use token binds the
        verified principal, socket connection, attempt and exact revision.
        At the writer's final guarded decision, claim the token atomically
        against disconnect and expiry. If either wins first, even a queued
        confirmation cannot write. A successful claim consumes the token;
        its transaction and hold cleanup may finish without the socket.
        Restart invalidates unclaimed tokens; an uncommitted transaction
        rolls back. There is no bypass flag, MCP tool, or new authority
        (`crates/fleet-daemon/src/policy.rs:329`,
        `crates/fleet-daemon/src/server/conn.rs:263`,
        `crates/fleet-daemon/src/server/conn.rs:699`,
        `crates/fleet-store/src/writer.rs:85`).
      - **Audit, lost reply and bounds.** In the retirement transaction,
        record the verified local UID, timestamp, attempt ID, exact session,
        turn and generation, prior disposition, resulting state and repair
        fence; never store the token, caller labels, free-form data or
        secrets. A reconnecting person with the same verified UID can read
        the result by exact session, turn and attempt ID. A live attempt
        without a final outcome is pending; return not committed only when
        the attempt can no longer commit and the audit is absent. Order
        expiry before the submission check and serialize that check with
        confirmation. Publish a parked session from the committed writer
        snapshot, without waiting for a reader. After restart
        the recovered audit is authoritative. The receipt survives source
        deletion for the lifetime of the store, but if both source and exact
        receipt are absent, return unavailable, not "not committed".
        Lookup never replays repair or selects another checkpoint.
        Give the quiet history read and
        writer decision separate five-second budgets. Discard a late read
        result; a late writer claim leaves prior state intact. An on-time
        claim can acknowledge later.
        Ordinary turn-start and teardown revision reads also have a five-second
        deadline. A failed read cannot authorize an unguarded write; retain the
        checkpoint and retry observed exit proof for the owned turns and marker.
        Late orphan recovery attempts each captured session once per recheck;
        unresolved sessions keep their original stamps and retry after the
        orphan recheck interval without blocking the rest of the queue.
      - **Contract tests.** Cover drain and competing repairs; stale proof,
        upsert and settlement; oldest eligible order; both repair orders and
        superseding lifecycle writes; upgrade and restart assessment;
        unbound reports and untouched turnless ownership; first-quiet
        fencing; authority before lookup; disconnect on either side of
        claim, lost-reply lookup and restart; audit atomicity and deadlines;
        the admitted first-insert fallback and stale continuation; scoped
        unowned restart proof; and receipt lookup after source deletion.
    - *Invalidating writers.* Park, stop, exit, source removal and persisted
      turnless items (including lifecycle and error items) can change the
      copy. A late input record follows the same rule as a late item. Before
      touching the source or buffering a history write, mark
      the mutation in flight and invalidate every fork that has not claimed
      commit. This also covers unsolicited exits, item amendments and
      native-ref updates outside a protected turn. No new fork captures
      while the mutation is pending; a failed write requires reconciliation.
      An adapter that could still write native history without a protected
      operation is not settled. Mandatory teardown need not wait for the
      fork's open. If the copy has already claimed commit, it has finished
      reading both histories; subsequent source writes are outside that
      snapshot. Reads, row-only metadata, notices that are only published as
      events, and writes to another session do not change the copied history.
    - *Commit and cancellation.* One detached fork task owns the holds,
      child reservation and publication, even if the caller goes away. Before
      native open, durably record the source and child reservation. Record a
      native cleanup identity where available: a preallocated child id or an
      owned opening resource. Record any returned native id against the
      reservation. ACP records the fork reply before applying open settings.
      Codex records the new thread before injecting any history. Run the
      source check, history copy and commit receipt in a
      fork-only store transaction, never with unrelated writes. The copy
      stages a private child;
      only the owner can publish it. After the copy has read the source and
      immediately before SQLite `COMMIT`, the writer atomically claims commit
      or sees that cancellation, invalidation or expiry won. If abort wins,
      roll back only the fork. If commit wins, caller cancellation cannot
      revoke it. Only a confirmed commit lets the owner register the child.
    - *Native cleanup limits.* An ACP agent assigns the child id in the
      `session/fork` reply. If Fleet cannot own an opening resource beforehand
      and that reply is lost, the agent may retain an orphan session. Codex
      assigns the child thread id in the `thread/fork` reply. A shared app-server
      may have no recoverable per-fork resource; a lost reply can leave an
      orphan thread. The same limit applies to the Codex capability transition
      that opens the fork with `thread/start` when plugin roots differ. This
      is an accepted limit for both adapters. Fleet never
      publishes the orphan. If an id later becomes known for that attempt,
      Fleet attempts cleanup on a best-effort basis. Never tear down a shared
      server or touch the source to clean up an unidentified child.
    - *Bounded reconciliation and cleanup.* Preflight and admission share the
      request's admission deadline. One 120-second deadline after admission
      covers validation, open and claiming commit. Wait at most 5 more seconds
      for the writer's outcome after expiry, cancellation or invalidation.
      If the acknowledgement is lost or that wait ends without a result,
      show `fork commit unconfirmed` in the source's session detail. Return
      `Unavailable` to a waiting caller with the reason and the warning that
      the copy may have committed but registration is not confirmed. Read
      the durable receipt on a fresh connection within 10 more seconds.
      A receipt proves commit; an absent receipt proves rollback only after
      the writer has finished or the commit decision has been irrevocably
      aborted. On confirmed commit, register the child; on confirmed abort or
      commit failure, discard it. At the reconciliation deadline, if still
      unknown, the owner closes publication for that attempt and aborts any
      unclaimed commit. A claimed commit has finished reading the source and
      can finish writing only private child data. A late commit after drain
      cannot register a child or change the source.
      Release this attempt's source holds on every outcome, including this
      deadline. Show each outcome in the source's status or an event-only
      notice: registered, discarded, or unconfirmed and not registered. Clear
      `fork commit unconfirmed` by the 10-second bound, or on restart, even
      if cleanup is pending. If several attempts are unconfirmed, keep the
      status only while another attempt is still within its bound. The
      reservation is already a durable cleanup record. Releasing the source
      does not require a further write. A private open that already received
      a child id keeps its adapter until the writer acknowledges the identity
      write or closes, even under writer backpressure. This does not extend
      publication, the caller wait, or the source hold. After the background
      open deadline, give the adapter at most 30 seconds to finish once the
      identity write returns. Bound each native cleanup attempt to 30 seconds.
      On restart, recovery preserves registered children and shows the outcome
      for unfinished attempts on their source.
      It discards unregistered staged rows and closes known owned native
      children or opening resources, including an ACP child on its endpoint
      when that route is available. The reservation records the route prepared
      for the child, including native sign-in, independently of source edits.
      A late child follows the same cleanup
      path and is never registered on an abandoned attempt. Failed cleanup
      leaves a durable record for another bounded recovery attempt, not a
      source hold.
    - *Send priority.* An authorized interactive person send that meets
      either the validation hold (including a guarded send) or the history
      hold returns `Conflict` without reaching the adapter. Before returning,
      reserve one retry slot on the source for the daemon-classified person,
      not a connection or process. The `Conflict` names the reserved holder
      (`person`) and carries `retry_after_ms` so callers can display “retry
      after 1 second” while holders drain. Retrying before drain returns the
      same guidance without extending the slot. No new fork may join while
      the slot stands.
      Existing holders drain within 135 seconds of their admission, even
      when the writer outcome cannot be confirmed. When the last hold drains,
      open the five-second window and publish an event-only ready notice.
      The first authorized interactive person retry in that window claims
      the mutation hold and proceeds through normal send checks, even if it
      missed the notice or uses a new connection. For a cold source, it claims
      the hold before loading broker notices for a stopped session, preparing
      the route, or waiting for admission. It keeps the hold through
      reopen and dispatch. During the window, the reservation
      blocks other sends, optional compaction and plain reopen. Their priority
      `Conflict` names the holder and gives the remaining `retry_after_ms`.
      Mandatory teardown still proceeds. Refused broker notices stay pending.
      The slot expires five seconds after drain if no person claims it.
      The slot is keyed by session id and survives nonterminal teardown.
      Every follow-up open applies the same gate, even if the old actor is
      gone. An authorized stop or removal may cancel the waiting person send
      but never transfers its priority to another caller.
      CLI text and JSON show the holder and `retry_after_ms`; MCP shows
      the same holder and delay. The CLI and MCP skills document the fields
      their callers receive.
    - *Step 2 tests.* Use bounded event gates, not sleeps. Test a fork before
      `TurnStarted` and before the end commit; a cold reopen and a turnless
      write; steer racing turn end; an uncertain dispatch; a crash before
      `TurnStarted`; and recovery after a failed history write. Pause a fork
      after capture and after native open. Update the existing native-open
      snapshot test: refresh the native ref during validation. The native
      fork uses the refreshed ref, the source send gets `Conflict` without
      reaching the harness, and the native and SQL histories agree. Verify
      that the source is still held immediately before expiry, then observe
      the expiry and hold release at admission plus 120 seconds while the
      test clock is still paused. Do not resume the clock to observe expiry.
      Gate cancellation on both sides of the writer's commit decision and
      test expiry with a controlled clock. Verify cleanup after abort,
      publication after commit, and an abort alongside an unrelated write
      that still commits. Test both recovery of an unknown writer result by
      receipt and an unreadable receipt at the deadline: the source drains,
      the child stays private, and restart cleans it up. Let a claimed commit
      finish after drain and verify that the child stays private and the
      source history and native ref are unchanged. Lose the native reply in
      fake ACP and Codex opens without an owned resource. Verify no child is
      registered, even if an id later becomes known. Race overlapping forks
      with a person send, including a guarded send during validation. Verify
      that an interactive retry succeeds in the window without the notice,
      and that optional compaction and plain reopen conflict until the window
      ends. Verify that new forks can join after an unclaimed slot expires
      and that a refused broker notice stays pending.
  - *Handoff* (`update_session_settings` with `handoff`) moves
    a session to **another harness in place**: same id, worktree, transcript,
    delegates and permission mode. A queued handoff
    (`Session.handoff.pending`) is applied by the next **unconditional** turn
    of a person or an agent (`sessions::handoff::may_hand_off`); a
    conditional or scheduled send, a usage-limit retry, a restart
    continuation and a compaction run on the current harness and leave it
    pending. The actor answers `Reopen` (nothing sent); the send path parks
    the old harness through the existing close path with
    `ClosePolicy::Handoff` (idle only, but also with background work, no
    resume or no in-place park); the cold open then opens the target from a
    target row (driver, model, effort, the authorized mode and never a
    reported higher one, endpoint, and `resume` from the matching earlier
    conversation or none) while the open's `Starting` and failure writes keep
    the durable old row. The actor's first `Idle` write commits the target
    row (old native ref into `handoff.earlier`, `handoff.due` set, no
    `authorized_mode` or `model_hold`), then writes the applied
    `HarnessTransition` before the first turn, whose input is the handoff
    context (`sessions::replay`) followed by the turn's own blocks; every
    user item of that turn shows only the turn's own blocks. A definite
    refusal of that turn keeps `due`, and the next qualifying turn carries
    the context again; otherwise `due` (and a return's earlier entry) goes. A
    target that does not open refuses the turn, not sent, keeps the old
    harness parked, drops the pending record (and a failed return's earlier
    entry) and writes a failed transition with a fixed `HandoffFailure` code.
    Background work refuses the request without `force`, and a turn that
    meets work started later is refused the same way; with `force` the work
    is listed in the transition and the context. Edits wait while a session
    is opening, so a cancel cannot race the commit; the open holds the
    source-use slot a compaction takes, so a fork cannot pair the old
    harness with the new native ref.
  - *Compact* (`compact_session`, `fleet session compact`,
    `fleet_session_compact`) summarizes a **top-level** session's
    conversation **in place**: the session keeps its id, native id,
    worktree, delegates, board delivery and pending approvals. Codex compaction
    is a thread operation (see §7.2). Other harnesses run it as a turn of the
    session through the actor's ordinary start path
    (`start_turn_as` with `Dispatch::Compact`), so the busy check, the
    authority rechecks before the dispatch and the turn lifecycle are the
    turn's own. No held delegate report, rider or attachment goes with it,
    it settles no question or plan, and it applies no pending plugin, model
    or effort change: those wait for the next real turn, so a change that
    needs a restart cannot refuse a compaction. The harness does the work
    (`HarnessSession::compact`, capability `compact`; `compact_instructions`
    when it takes instructions): Claude gets `/compact [instructions]` as the
    turn's user message. In this structured command, an allowed file mention
    becomes its checked path as text. If an at sign still precedes a non-whitespace character,
    Fleet refuses the request instead of sending a normal turn. Otherwise the CLI runs native compaction.
    The turn ends on the CLI's `result`, or 15 s after
    a `status` with `compact_result` when no `result` follows (notice
    `compact_ended_without_result`). An adapter can end a compaction's turn
    before its harness confirms it, so turn-based compaction keeps one
    `fleet_harness::CompactionState` (`None`, `Running`,
    `MayStillRun`) and moves it only with `CompactionState::step`, from
    every end path: `Sent` when the compaction is committed; `Confirmed`
    for the harness's own end (completed, failed or interrupted), or for an
    adapter's terminal compaction report; `Refused` for a definite refusal;
    `Abandoned` when the adapter ends the turn itself and the harness may
    still compact; `Closed` when the writer is gone. Claude's stream does
    not say which turn a `result`,
    an `init` or a report belongs to, so after the Claude adapter ended a
    turn itself (the watchdog, a defensive end), nothing in the stream
    resolves anything: `HarnessSession::needs_fresh_process` is true for
    the rest of that process, an abandoned compaction stays `MayStillRun`
    until the reap (and only a confirmed process exit counts: a close whose
    exit is not confirmed is reported as a failure), and the adapter
    refuses a compaction itself. The daemon refuses a compaction (direct,
    or a queued one at its start, which ends its turn `Failed` after
    `compact_skipped`) and a fork of such a session with `Conflict`: "needs
    a restart: stop and resume it". A resume opens the stored conversation
    on a fresh process. There is no automatic restart yet.
    Ordinary sends are not affected.
    Interleaving tests cover ordinary and compaction turns on one session.
    `HarnessSession::compaction_unresolved` is true while the state is not
    `None`, and a fork of the session is refused then (the session can read
    idle while the conversation may still be rewritten). Codex does not use
    `MayStillRun` for compaction: it submits an idle-only thread operation,
    not a Fleet turn. The marker protects fork capture, not ordinary sends;
    neither its observation nor its release settles another request. ACP has
    no dedicated request to start compaction. An ACP agent with
    `compact_by_command` can compact when its current command list advertises
    `/compact`. Other ACP agents
    return `Unsupported`. Compaction waits for cancelled prompts to settle;
    if they outlast the cancel grace, a queued compaction fails without
    sending `/compact`. After reattaching with unsettled prompts, compaction
    waits for those prompts' own replies or confirmed exit of the process
    that ran them. Use the explicit compaction operation; an ordinary prompt
    or steer cannot send `/compact`. The ACP preflight returns `Unsupported`
    for a raw `/compact` prompt or steer on the caller's resolved input,
    before a generic unsupported-steering refusal, without broker mail or
    notices. A live actor checks before broker preparation; a cold resume
    preserves the caller input and checks it before deferred plugin or
    settings restarts. The adapter keeps its final check after rider
    authorization, because that check can remove mail and change the input. A
    local refusal does not restart the agent. A sent `/compact` has a bounded
    response time and cannot receive approvals.
    On an eligible idle session the compaction starts at once; while a turn runs it
    is **queued** in the actor (one at a time, not durable) and starts when
    that turn ends, at the top of the actor loop before the next command, so
    an agent compacts its own session from inside its turn (it must not
    wait on that turn from its own turn). A queued compaction that cannot
    start then, or that the session's close drops (stop, park, crash,
    before the running turn ends), sends a `compact_skipped` notice and a
    `TurnEnded` with `Failed` for its turn id, so every accepted compaction
    turn ends exactly once and its followers are released. A compaction the
    harness reports as failed (Claude's `compact_result: failed`), or that
    Claude ends with neither a `compact_boundary` nor a `compact_result`,
    ends `Failed` whatever frame ends its turn. A pending approval, question
    or plan is checked when the compaction is asked for (queued or not) and
    again when it starts. While it runs, every steer into it (`send --steer`,
    a scheduled steer, an async answer) is refused with `Conflict`: the
    harness would run it as a new turn after the summary. A compaction and
    a fork of the same session never overlap (`sessions::source_use`): a
    compaction holds its session from right before its dispatch until its
    turn settles or the adapter confirms it did not start. A fork holds its
    source from admission through the native fork and SQL history copy (see
    snapshot model above). Under that hold it refuses a source whose harness
    reports a compaction unresolved (above). If compaction started, release
    its hold only after the native compaction is settled and the store commits
    its transcript, last turn and settled state. Publish `Idle` after release.
    On exit, unresolved history remains unforkable until recovery reconciles
    it. The other side is refused with `Conflict` (a queued compaction is
    skipped), never made to wait. For turn-based compaction, the answer is
    `CompactStarted { turn, queued, own_session }`; `own_session`
    (left off the wire when false) says the caller is the session's own
    agent, and the CLI and the MCP tool then warn that a queued compaction
    starts only when that caller's turn ends (`--wait` does not follow it).
    Codex requires both sides to advertise `session.compact.thread`; a
    legacy client receives `Unsupported` before submission. Codex returns a
    `CompactThread` operation receipt, not a turn. With `observe: true`
    (`--wait`), the status is `unknown` whether or not the thread later
    reports an item: observation does not establish its trigger.
    The compaction is measured through the turn's compaction notice
    (`compact_boundary`, `context_compacted`), which carries
    `Notice::compaction { trigger, tokens_before, tokens_after }` as far as
    the harness reports them (Claude's `compact_metadata.pre_tokens` and
    `post_tokens`; Codex none). That is an optional field, not a new event
    kind, because data-carrying `EventKind` variants are version-gated and
    a field reaches older readers unchanged (the `Notice::limit` precedent).
    Automatic compactions carry it too, with `trigger: auto`. Refused with
    `Unsupported` for a harness without `compact` (or without
    `compact_instructions` when instructions are given), `InvalidRequest` for
    instructions over 2,000 characters, and `Conflict` for a delegate (the
    broker would settle its delegation on the compaction's turn end), a
    closed tab, a session with no live harness (parked, stopped, starting,
    failed: compacting it would mean resuming it first), a compaction
    already queued, or a pending approval, question or proposed plan unless
    `confirm` is set (it stays pending; the summary may not keep its
    context). Callers follow the reach rules: the person, and an agent for a
    session it may reach (`check_reach` before, the request's send guard
    again right before the dispatch).
  - *Send to resume.* A message from a person (`send_turn`: the GUI composer,
    `fleet session send`, `fleet_session_send`) to a `Stopped` session that
    qualifies for resume **is** a resume: the session is reopened exactly as
    above and the message runs as its first turn, so there is one rule and
    no "resume it first" step. A stopped session that cannot resume refuses
    the message with `Unsupported` and the reason (the GUI keeps the
    composer disabled and says it). Messages from agents and the broker
    (`Provenance::Agent`, `DelegateNotice`) never wake a stopped session.
  - *Scheduled sends* (`fleet_core::scheduled::ScheduledSend`,
    `fleet-daemon::scheduled`). A message to send to a session at `due_at`
    (at most 366 days ahead): its `TurnInput` (text and attachment paths,
    read and copied **when it fires**; at most 64 text blocks, any other
    content block is refused,
    a path is at most 4 KiB, every attached file must exist, and one under
    `$FLEET_HOME/attachments` (a staged upload), compared after resolving
    `..` and symlinks, is refused because uploads are swept after a day or
    when the session stops), its `SendOptions` (`if_state`,
    `steer`, checked when it fires), who created it (`ScheduledBy::Client {
    client }`, the handshake's client name, at most 64 bytes, or
    `ScheduledBy::UsageLimit { attempt, resets_at, limit_kind, stop_at }` for
    the daemon's own resume after a usage limit, §3) and a state: `pending` →
    `sending` → `sent` (with the turn) or `failed` (with the refused send's
    error code and message), or `cancelled`. `ScheduledSendService` keeps the
    open records (`pending`, `sending`) in memory in due order; one timer task
    waits on a `Clock` (the system clock; a `ManualClock` under
    `test-support`) until the earliest due time or a wake, and starts at most
    8 sends at once (so a restart with many overdue sends does not flood
    admission with resumes). Every transition is written to the store first, then
    applied in memory and published as `scheduled_send_upserted`, under one
    async mutex: firing takes a record from `pending` to `sending` under it,
    and cancel and update require `pending` under it (else `Conflict`), so a
    race has exactly one winner. `sending` is written **with the turn id
    before delivery** (`SessionManager::send_turn_scheduled` passes it down
    as `TurnPlan.turn` to the live start and to `resume_and_start`), so a
    daemon that stops mid-send never sends twice. Scheduling through the CLI
    (`fleet session schedule`) or MCP (`fleet_schedule_send`) returns the
    scheduled record, not a delivery receipt. Poll `fleet scheduled show`
    or `fleet_scheduled_send` for the delivery outcome:

    [`classify_scheduled_send`](../crates/fleet-daemon/src/scheduled/outcome.rs)
    maps delivery evidence to exactly one row. Shutdown does not change a
    verdict that the actor or harness already gave.

    | Outcome | Cause and daemon action | CLI / MCP show |
    | --- | --- | --- |
    | Reservation write failed | The scheduler could not confirm the initial `sending` write. Leave the record queued and retry the reservation, without handing anything to an actor. | `pending` with no turn ID while queued for retry. |
    | Delivered | The harness accepted the turn or steer, even if recording the owned `Sent` verdict failed. On restart, a durable native end for the exact reserved session and turn also proves delivery. Commit the accepted turn row and receipt together. | `sent` with the accepted turn ID. |
    | Rejected before dispatch | A guard, predicate, attachment, capacity, reopen preflight, or first owned `Submit` claim refuses before submission; the actor never reads a queued command for a non-restartable close; an adapter cannot reserve a queue slot or exits before an acknowledgement required for native submission; the reopened harness exits before its first turn; or the harness proves refusal, including two refused attempts with claimed reports. | `failed` with the refusal code and message. |
    | Restartable before dispatch | Park the idle harness and resume with the new settings. Keep the same scheduled turn ID and the idle predicate for this park. | `sending` while reopening, then the actual delivery outcome. |
    | Idle or handoff park wins before dispatch | A park closes the actor's mailbox or leaves a queued start unread. Re-resolve after it closes, resume, and deliver with the same scheduled turn ID. Check `if_state` against the resolved state. | `sending` while resolving or resuming, then the actual delivery outcome; the park itself is not a failure. |
    | Actor closes before enqueue | The mailbox refuses the start command before it was queued. A known idle or handoff park uses the restartable park row, even once the mailbox has closed. A shutdown cancellation uses the shutdown row. | `failed` with the closing reason only for other closes. |
    | Unknown delivery | Dispatch may have happened and no definite verdict survives, including an interrupted `sending` record without acceptance evidence. Never replay. | `outcome_unknown`; check the session before scheduling a replacement. |
    | Accepted, receipt not yet durable | Acceptance is known but the turn-and-receipt write fails. Release the delivery permit before waiting and retry only the receipt, with a finite budget per send. After exhaustion treat the record as history for retention and startup loading; never replay it or relabel durable acceptance evidence as unknown. | `sending` with the accepted turn ID and `accepted_turn_pending` when that evidence is durable. The record cannot be changed or cancelled, even if the retry budget ran out. |
    | Accepted, turn already retired | A repair retired the accepted turn before receipt persistence. Stop retrying the receipt and retain the known acceptance. Never recreate the retired turn or replay delivery. | `sending` with the accepted turn ID and receipt warning when that evidence is durable, not `outcome_unknown`. |
    | Forced removal drops first turn | Removing the checkout drops the first turn before dispatch, including after the open has committed and before the actor asks the harness. If removal instead races the actor's verdict, use the row for that verdict. | `failed` with the removal reason. |
    | Shutdown before dispatch | Graceful shutdown proves the send did not reach the harness, including a cancelled handoff admission or a cancelled owned-input commit that the writer did not claim. Keep that cause when rewriting an error. Return the send to the queue without a turn ID. | `pending`; the next start may deliver it once. |
    | Superseded | The scheduler's usage-limit retry was replaced before dispatch. | `cancelled` with `superseded`. |
    | Automatic resume disabled | With `[antigravity] auto_resume = false`, the guard blocks a saved automatic usage-limit retry during startup or before dispatch. Do not open the harness or send a turn. The guard does not restrict manual retries. | `cancelled` with `automatic_resume_disabled` and a reason. |
    | Antigravity unavailable at startup | A saved automatic usage-limit retry still matches its stop, but the harness is unavailable. Keep the session parked with the reason. Leave the retry out of the dispatch queue until the next start checks availability again. | `pending`, with no delivery attempt or turn ID. |
    | Antigravity launch refused | A scheduled send or retry needs to open Antigravity, but `delegates = false` requires a verified person to open the harness. | `failed` with `unauthorized` and the setting name; do not retry. |

    A recurring client send keeps one `sch_` row and uses the same delivery checks
    for each occurrence. `--every` and `every_s` set a fixed interval of 60 seconds
    to 366 days. Clients require `scheduled_sends.recurring` before sending this
    option. An absent interval keeps the one-shot behavior in the table.
    Busy and known shutdown before dispatch keep the same occurrence pending.
    A final outcome advances `due_at` to the first cadence instant after completion
    or recovery. Missed intervals combine into one occurrence. The row keeps only
    the latest occurrence outcome. A pending cancel stops future occurrences.
    An accepted turn and the next pending revision commit in one transaction.
    Recovery includes recurring `accepted_turn_pending` rows, which pruning keeps.
    For an accepted send, Fleet retries the receipt write only. Fleet records the acceptance even if the turn is no longer recorded. Fleet skips replay when the outcome is unknown.

    The accepted-turn insert never overwrites an observed turn or recreates a
    retired turn, and supplies no native start or end proof. Acceptance-only rows
    are visible to receipt readers but do not count as history for cold resume
    or fork. A durable turn start or end replaces the acceptance-only flag.
    Cancelling admission never clears the person's pending harness switch.
    Firing is the ordinary send
    path with the creator's provenance (`Human` for a client's record), so a parked
    session resumes and a person's record reopens a stopped one; a `System`
    record lets held delegate reports lead it (`TurnPlan.held_first`, as the
    restart continuation). A due send waits in line, still `pending` and
    without a delivery slot, while its session is getting another scheduled
    send (one per session at a time, so two due together go one after the
    other), is settling (starting, resuming or closing: every send waits,
    steers too), or is running a turn (only a send that does not steer
    waits; a steer goes into the running turn). `SessionManager::activity` is
    the index read behind this. Fleet checks a settling session every second
    until the settling deadline. Fleet then attempts delivery. A session that is
    still settling can refuse the send with `conflict`. For a send that does not
    steer, Fleet checks a running turn every 5 s with no limit. Fleet sends when
    the turn ends. A failed send an agent made posts one `scheduled_send_failed`
    notice to the session that made it
    (`ScheduledCreator::Session.notify`, the caller's attributed session,
    never an authority; none when fleet does not know it; best effort, so a
    stop right after the failure can lose it). A record whose session row
    is deleted (the delete cascades to the stored record) ends in memory
    when a due-time, reservation or outcome write for it fails
    (`end_gone`): it leaves the line, its usage group moves on, the end is
    announced, and a record without an outcome fails `not_found`. So an overdue send that races restart recovery's resume of
    its session is still sent, and busy targets never hold the slots of
    sends that can go. A session that turns busy or
    starts resuming between that look and delivery is waited for by the send
    itself (`TurnPlan.wait_until`, `SCHEDULED_RACE_WAIT`, 10 s: on
    `slot_changed` while `Opening`, polling a busy actor every 250 ms; for a
    scheduled send the actor answers `Busy` before it checks `if_state`), so
    the daemon checks `if_state` against the state at delivery. A restart for
    pending settings preserves the matched idle state across its own park. A send
    that does not steer and still meets `Busy` when that wait ends, or that
    the harness refuses as busy before it takes the input
    (`RetryAfterUnsentEnd`), gets `UnsentCause::Busy` and goes back to `pending` behind a 5 s look, if a
    client made it; a usage-limit retry fails `conflict`. A scheduled `Human` send keeps a person's reopen
    and stop rules but is not their live reply (`TurnPlan.scheduled`): it
    settles no open async question or kept plan and does not mark the session
    seen by a person (the orchestrator's call; the owner may overrule it).
    Only cancellation caused by daemon shutdown before dispatch (the next
    start sends it once) and that `Busy` put the record back to `pending`
    with no turn.
    Fleet holds at most 100 open records per session and 10 000 in all.
    The 64 MiB open-queue budget includes text, attachment paths, and creator trees.
    A one-shot send frees capacity when it finishes. Cancelling a schedule also
    frees capacity. A recurring schedule keeps its slot and its 1,056-byte
    diagnostic reserve as part of the budget across occurrences until you cancel
    it or remove its target.
    Shutdown waits (at most 10 s, `ScheduledSendService::drain`) for the
    sends being delivered or finalized to record their outcome before it flushes the
    store. A durable shutdown-before-dispatch verdict returns to `pending`;
    an interrupted `sending` record without a verdict is never replayed.
    The timer starts when the server serves
    (`Kernel::start_scheduled_sends`, beside restart recovery), after the
    session MCP listener exists, so a session an overdue send opens gets its
    fleet tools; it then waits for the worktrees (`wait_ready`), so a record
    due while the daemon was down fires once without failing on a missing
    worktree. Other final records older than 30 days are pruned daily and at
    start. Every record of a session that has an interrupted record stays,
    so startup can always tell a cancelled or sent retry from a missing one. A pending send keeps an idle-exit daemon running, so it may rarely
    restart. The system clock sleeps at most 30 s at a time and reads the
    wall clock again (the monotonic clock stops while the machine sleeps),
    so a laptop closed past a due time fires within 30 s of waking. Every
    transition's event is published under the same mutex as its write, so
    the journal's order is the store's. The event bus counts a record's text,
    attachment paths and names, client name and error toward its byte bounds.
    A daemon with `idle_exit_after` does not exit idle while a send is
    pending or being sent (`ScheduledSendService::has_open`). A session's
    records are deleted with it (foreign key cascade).
  - *Usage-limit retries* (`scheduled.rs`: `usage_resume_due`, the probe
    group functions). A `UsageLimit` retry has one due time, chosen by its
    reset and kind:
    - A known reset `R` with kind `rate`, a `Retry-After` of 1 to 60 s and no
      other reset source: `R` plus a session stagger under 30 s.
    - A known reset `R` in any other case: `R` plus 60 s plus a session
      stagger under 120 s. If the kind is unknown, ignore a reset more than
      two hours away.
    - For a bare 429, the daemon reads the cached quota for the account that
      served the turn. If a full quota window gives a reset, use that reset.
    - A retry hint without limit details uses kind `rate` and delays of 1, 2,
      5, 10 and 10 minutes plus a session stagger under 30 s.
      A `Retry-After` header on a 503 or 408 does not change the wait.
      If all five retries fail, the daemon posts a notice and stops the sequence.
      After a restart of fleetd, a pending retry keeps its due time and its
      count of tries starts again. A new failure counts its tries from the first.
      The daemon does not retry an exhausted stop after restart. Attempts from
      the other sequence do not count as short tries.
      The daemon keeps the notice in the session's Fleet
      transcript and in its parent's Fleet transcript, if it has a parent.
      The daemon does not send the notice to the parent model.
      The notice after the last try is best effort: it can be lost if fleetd stops right after the last failure.
      A retry is dropped when the limit of scheduled sends is full, as before.
    - Other unknown resets: now plus the ladder step for `attempt` and a session
      stagger under 30 s. The ladder is 5, 10, 20 and 40 minutes, then 60
      minutes for every later attempt.
    Automatic retry due times are at least 60 s from now and at most 366 days
    ahead. An interrupted resume can set an earlier due time (see "Interrupted
    work"). The session stagger is a hash of the session id, so it is the same
    after a restart.
    - *Probe group.* Only automatic retries (no `creator`) with no known
      reset can join a group. Short retries do not join a group.
      The group key is the session's endpoint id. The first retry due in the
      group is the probe. The scheduler uses that turn as the probe. It does
      not send a separate request.
      The other retries are held. A held retry stays `pending` and is not
      due. Its due time shows the group's next time plus a stagger under 30 s.
    - A probe turn that completes releases the retries held when it started.
      They become due 15 s, 30 s, 45 s and so on after the release, in due
      order. Fresh retries keep their backoff and join the next probe cycle.
    - A probe turn that hits the limit again moves the group to `waiting`
      until the probe's new due time. The held retries follow that time.
      If the turn qualifies for a short retry, the scheduler hands the probe
      to the next held retry instead.
    - A probe turn that ends without completing (other than a new limit hit),
      a refused send, a cancel, or no turn end within 30 minutes hands the
      probe to the next held retry at its due time. There is no mass release.
      The outcome applies to the endpoint that the actor's turn actually used.
      A failed write during handoff leaves the group blocked until retiming
      succeeds on retry.
    - Group state is in memory. On start, the scheduler rebuilds it from the
      pending retries with no known reset, other than short retries.
      Overdue retries in the same group wait behind one probe.
    - *Cancel.* A pending retry is cancelled as `superseded` when the session
      moves on. A deferred retry that is superseded leaves a `cancelled` record.
      A cancel never removes a hit newer than the caller's mark, so the send's
      own failed turn keeps its retry.
      Superseding a usage-limit stop cancels every pending usage send for that
      stop, including automatic, caller-created and legacy sends without
      `stop_at`. A delivered usage send cancels its siblings for the same
      stop and the legacy sends; a delivered legacy send cancels only the
      other legacy sends. Sends for a newer stop are never cancelled.
      - A person's or agent's send, a steer, or a scheduled send that is
        accepted. It cancels the sends of the stop it observed before it
        waited for the scheduler, so a newer usage hit that landed during the
        wait keeps its retry.
      - An accepted interrupt cancels the short retry for its turn. It does
        so even if the turn fails before the harness accepts the interrupt.
        Restart does not restore that retry.
      - An explicit resume that succeeds. It also clears the record. A failed
        resume keeps the record (`resume_error`) and the retry.
      - An interrupted usage-limit resume with a continuation schedules a
        separate send with fixed text, the caller as creator, and the same
        stop guard. If authority is refused at dispatch, the automatic retry
        is untouched. The first accepted turn clears the record and the other
        send is superseded.
      - An interrupted usage-limit resume without a continuation clears the
        record and cancels its retry without reopening the session.
      - A dismiss, a stop (for a tree stop, its descendants too), a hide (stop
        first, then clear) and worktree removal
        (`clear_removed_worktree_usage`). Each clears the record too.
        A live Stop snapshots the mark when the actor accepts the command,
        not when the caller queues it. After a successful close, cancellation
        uses that exact mark under the same lock as retry creation.
      - The retry's own turn, when accepted: the record clears like any send,
        and the retry is `sent`.
      - Fork: the source keeps its record and its retry. The fork has neither.
      - An endpoint or auth change: the record and the retry are kept.
    - *Dispatch guard.* A retry carries its stop's `at` (`stop_at`). Admission
      refuses it unless the session's current record is a usage-limit stop with
      that `at`. A refused retry is `cancelled` with code `superseded`. A retry
      written before `stop_at` existed has no stop to match: admission
      refuses it instead when the session has a usage stop newer than the
      retry (see *Startup*).
    - *Startup.* Before the timer starts, the scheduler reconciles usage
      stops. A pending usage-limit send whose session has no matching stop is
      cancelled. With auto-retry on, an unhidden usage stop gets an automatic
      retry (attempt 1, with the stop's reset and kind) unless a retained
      automatic retry represents that stop or a scheduled record created at
      or after the stop shows it was already handled or replaced. A
      caller-created usage-limit send for the stop counts as that evidence
      only when it is `sending`, `sent` or `outcome_unknown`, or failed as
      `interrupted` on older stores (it
      reached, or may have reached, the harness). With
      auto-retry off, no automatic retry is scheduled. After restart, an
      ambiguous `Sending` usage send cancels every other pending send for the
      same stop, so at most one send can run. A legacy `Sending` send with no
      `stop_at` cannot say which stop it answered. It cancels the session's
      pending untagged usage sends and its tagged retries whose `stop_at` is at
      or before the legacy send's `created_at` (the newest one, when several);
      tagged retries for a newer stop are kept. It counts as startup evidence only for a
      stop recorded at or before the legacy send was created, so a newer stop
      still gets its automatic retry. A legacy send is refused at admission when
      the session has a usage stop newer than the send, and it never cancels
      a newer stop's sends.
  - *Watches* (`fleet_core::watch`). A `Watch`
    (`wat_…`) has a root `watcher` session, a `WatchScope` (`trees`: 1–256
    roots; `project`; `group`, by the stable group id), `WatchOptions`
    (`events`, a non-empty subset of `settled`, `approval`, `stopped`,
    `failed`, `stalled`; `settle_secs` 0–3600, default 60; `stall_secs`
    300–86400, default 1800; `coalesce_secs` 0–600, default 60; `steer`,
    default off; `WatchOptions::validate`), a `WatchCreator` (`person`, or the
    attributed `session` with its tree, the floor that passed the create
    check and its process), a state (`active`, or `ended` with a
    `WatchEndReason` and a time) and one monotonic `generation` counter. The
    log is `WatchEvent`s (`seq` never reused; a `key` unique per watch is the
    dedupe; kinds `state`, `settled`, `approval`, `stopped`, `failed`,
    `stalled`, `overflow`, `ended`; `state`, `overflow` and `ended` rows are
    mandatory, outside every row limit). A `WatchBatch` (`wab_…`) is one
    notice with one watch's events: `pending` → `sending` → `delivered` |
    `failed`, `pending` → `cancelled` | `failed`, `sending` → `pending`
    (proven not sent); `WatchBatchState::can_move_to` is the rule, and the
    error is a closed `WatchBatchError`, never harness text. `WatchTree` is
    the stored observation per watched root. The limits of D5 and D8 are
    constants there (`WatchRowLimits`, `MAX_*`). Nothing in the daemon uses
    these types yet (phase 01 of the plan).
  - *Held person sends.* A client that negotiates held replies can request
    a hold for a plain-text send from a person to a busy top-level Antigravity
    session. MCP sends do not qualify. The send must allow queueing.
    A primary key, deadline, state condition, attachment, or steer request
    prevents a hold. A pending handoff or settings change also prevents a hold.
    Fleet holds no more than 1 MiB of encoded input and 64 messages per daemon
    in a separate pool. After a matching normal turn end, Fleet checks the
    receiver and settings again before it sends the oldest held message.
    If the send cannot start, Fleet posts a notice. If pending delegate reports
    prevent the send, Fleet refuses the message without changing when those
    reports can run.
    If Fleet refuses the oldest held message, it refuses all messages held behind it and posts one notice for each message.
  - *Missed delegate reports.* A reopening call loads a bounded page of
    committed unread reports before it returns (the `session_resumed` hook
    is awaited on the request's task) and holds it for the session's next turn
    from a person. The rest stay available on that same reopen through exact
    delivery inspection. That turn is built at the last moment
    (`prepare_turn`, once the session is known to take it), so the held
    reports lead *the person's* turn in their own block headed
    `[delegate update]`, and no turn of their own starts ahead of it.
    Resuming a tab by itself leaves held delegate reports for the person’s
    next turn. Held reports do not pin the tab (they survive parking and lead
    the person's turn either way), so many reopened tabs with unread reports
    do not hold their harnesses. A person's turn or a restart continuation takes a
    top-level session's held reports: a peer's `fleet_send_message` to it
    runs with the message alone and leaves them for the person (a delegate has no person, so its
    parent's follow-up takes its own held reports).

    Reports that come in while the session is back are not held: a newly
    settled delegate notifies an idle parent as usual, and that notice turn
    carries the held reports with it (the agent is awake anyway, so they are
    not kept from it). That includes a delegate that settles *during* the
    reopen, after the store was read: it did not happen while the parent was
    away, so once the reopen is over it is news and the batching timer wakes
    the agent (also when the reopen carried the person's message, whose turn
    was built before the harness was up and could not include it).

    A report accepted on a turn stays on that turn even if a later reopen
    reads the same generation. Every committed report remains inspectable.
    - *Away.* The broker keeps a parent that cannot take notices as *away*:
      `stopped` (it was stopped or failed with delegates still active; set
      synchronously by the `session_ended` hook, on the ending actor's task
      before its slot is released, together with clearing its queued notices
      and mail, so a stop seen late by the event task cannot clear what a
      reopen loaded) or `reopening` (from the start of the `session_resumed`
      hook until that reopen is over, signalled by `reopen_ended` with the
      reopen's id when its guard is dropped, whether it succeeded, failed or
      was abandoned; a reopen's end removes only its own mark).
    - *Loading and inspection.* A stopped parent has no runnable batch.
      Reopen merges at most one store page (500 durable rows) with live arrivals,
      keyed by child and generation. Acceptance during a load is remembered
      until the load ends. Unread and accepted reports stay available through
      `fleet_delegates` with `status: delivery` and `fleet session delegates
      --delivery`; retention is independent of the latest child generation
      or the legacy result-history limit. Page by the returned cursor, then
      pass the exact child and generation to `fleet_delegate_output`. Report
      visibility ends when the child or parent is deleted. Notice text gives
      at most 32 report lines and an active-delegate count, not an assertion
      that there are no reports outside the batch.
    - *Lives.* Each parent's batch has a life: a stop ends it and a reopen
      starts a new one. A delivery or a turn that took entries in an earlier
      life drops them instead of handing them back (they are unread, and
      the reopen loaded them again), removes them from the new batch if its
      turn went out after all, and never touches the new batch's flags. A
      handed-back entry that is queued again meanwhile is kept once, held if
      either copy is. A delivery that read the parent as stopped removes the
      batch only within its own life, and keeps it if a reopen is under way
      (it may wait for room or its harness for a long time).
    - A notice turn is never made of held entries alone (only a delegate
      waiting for its delegates takes one: nothing else would wake it, so
      the end of a reopen arms the timer for a waiting delegate with
      anything queued, since a delivery tried while the reopen was starting
      the harness schedules nothing).
    - An abandoned or failed reopen leaves committed reports unread for
      inspection or the next successful load. The writer validates claim life
      and exact report IDs with turn acceptance; neither stop nor a stale
      load can change an accepted report's turn.
  - *A message to a busy session* that does not qualify for a hold or a steer
    returns `Conflict` ("a turn is already running; interrupt it, or steer it
    if the harness supports that"). The daemon hands back any delegate reports
    that it claimed for a refused send. Clients keep the message:
    the GUI steers where the harness reports `steer_mid_turn` (Codex and
    Claude). Otherwise it leaves the
    text in the composer as a draft with Send disabled until the turn ends or is
    interrupted; it clears the box only once the daemon has accepted the
    message, and a refusal leaves the text and shows the reason.
  - *Steering Claude.* A steering message is a `user` line written to the CLI's
    stdin mid-turn with a client `uuid` and no `priority`. The CLI queues it
    and folds it into the running turn at its next tool boundary; a turn with
    no boundary left runs it as the next turn. The adapter records it at once
    as a user message item of the running turn, and keeps its uuid until the
    CLI reports what became of it: a `result` whose `user_message_uuids` lists
    it consumed it (an item the CLI ran as a turn of its own is moved to that
    turn by re-upserting the same item), `command_lifecycle started` with no
    turn running starts that next turn at once, and `cancelled` (after an
    interrupt, which sends `cancel_queued` while any steering message waits)
    drops it with a notice. At most 8 wait at once.
- **Delegation** — parent/child link + run record, keyed by the child's
  session id (allocated when the delegation is accepted, so a queued one has
  an id before its session exists): `{child, parent, root, depth, generation,
  status: queued|running|completed|failed|stopped, phase: queued|starting|
  running|idle, reason?, results[≤16]: {generation, status, item, excerpt,
  reason}, tool_item, project, notified}`. A generation is one task given to
  the child (the spawn, then each follow-up) and settles exactly once; the
  answer stays in the child's transcript (`result.item`), the record keeps
  only an excerpt.
- **Attachments** (`fleet_core::attachment`, `fleet-daemon::attachments`;
  Canopy's pattern). The initial prompt uses the same attachment and local
  reference checks as a later turn, before the provider opens. Fleet checks
  the Linux filesystem of the open descriptor before reading attachment bytes.
  Fleet prepares stored files relative to the receiving session’s open attachment
  directory. Claude and ACP sessions read an inline image from the bytes that Fleet prepared.
  They use the descriptor carried with the turn and refuse the send if the session
  or the stored file no longer matches. Only a verified copy can use path delivery
  instead of inline delivery. Codex has no byte input, so a Codex session receives
  an image attachment by file path. A file that is swapped after the check can be read.
  This is a known limit. Revisit it when Codex accepts image bytes.
  Fleet accepts known data filesystems. It refuses process, device, kernel
  and unidentified filesystems. Supported data filesystems include eCryptfs,
  vboxsf, virtiofs and 9p. A refused filesystem type is reported without a path.
  The descriptor's mount ID distinguishes device
  mounts from ordinary temporary filesystems that share a filesystem magic.
  If neither mount table can be read, only an unambiguous, permitted filesystem
  type on the open descriptor suffices. An ambiguous or unknown numeric type
  appears in the refusal, without the file path.
  External files and local file references exclude Fleet and board data,
  provider stores (including `~/.claude.json`), OS keychains, SSH, AWS, GitHub
  CLI, netrc, Docker credentials and Kubernetes configuration. The list also covers GPG, Git credentials, Google Cloud, Azure, Cargo and npm credentials, including configured store locations. Fleet refuses protected sources before reporting file details. Cleanup warnings report the error kind, not the path. File attachments and references require a single link for regular files. An external attachment cannot come from another registered checkout. A local file
  reference may name the receiving session’s checkout, but not another registered
  checkout or Fleet-private state. Fleet checks the spelling the selected adapter
  forwards, including Claude text parts that become references. It excludes system
  and device filesystems. Fleet uses the parsed URL scheme to identify local resource links, including on the first caller turn at handoff. A cwd-only session uses its innermost attached
  checkout when it has no checkout binding. For nested checkouts, the nearest
  registered root owns the target. An inner session can reference its own files,
  but not files owned by the enclosing checkout. The same check applies to live
  plan feedback before a steer or a new turn. Fleet resolves relative references in the receiving session’s working directory. Each adapter gets the checked absolute path, not the original spelling. Unresolved text tokens, including file URI tokens and symlink loops, stay literal; an unresolved structured local resource is refused.
  Fleet sets `client_composed` if any message text contains an at sign immediately followed by a non-whitespace character.
  This includes text from Fleet. Claude does not expand mentions or run a native slash command in a flagged message.
  Without this pattern, slash commands keep their native behavior.
  Fleet selects local references only from user-authored text and structured file resources.
  Plan feedback and initial prompts from every caller are user-authored. Transcript provenance does not change this rule.
  Other tokens remain literal text. Fleet checks the caller's mail body. It does not parse the mail header, attachment instructions, handoff history, or delegate reports for references.
  In user text that starts with a file URI, only the first token names the file. A structured file URI remains one reference.

  Flagged messages require Claude Code 2.1.248 or later. Only the initialize reply establishes support. Fleet does not run a version probe.
  Without confirmed support, Fleet refuses a send if the person's text or a stored attachment path requires the flag. Fleet never rewrites a file location or silently omits an attachment.
  On older or unknown versions, the wire encoder replaces each at sign followed by a non-whitespace byte in Fleet-written prose with the fullwidth sign (`＠`). It never replaces a character in caller text, including peer mail.
  An unresolved name in user text stays literal. A structured local file reference must resolve, and Fleet still refuses references to protected targets.
  Claude receives the checked path as text, not as preloaded file contents.
  Native slash dispatch does not run on composed messages. The explicit compact
  request checks its instructions by the same rule. It passes an allowed path
  as literal instruction text, not a native file expansion. Fleet refuses a checked path with a control character or trailing whitespace. If an at sign still precedes a non-whitespace character, Fleet also refuses the request before queueing or dispatch. It never substitutes a normal turn.
  An orphan sweep skips folders held by session creates. It reserves each other
  folder before the store lookup and keeps that reservation through cleanup.
  A create in another session does not wait for the sweep.
  A known refusal rolls back the copies. A successful or uncertain dispatch keeps them.
  A message names
  files in `TurnInput.attachments` (`AttachmentRequest{path, name?}`, paths on
  the daemon's machine). Before the turn reaches the harness the daemon checks
  each one and **copies** it into `$FLEET_HOME/attachments/<session>/` under
  Canopy's safe name (lower-cased stem, runs of other characters as `-`,
  extension kept, `-2`, `-3` on a clash, exclusive create), then appends it to
  `content` as a `Resource{uri: file://<copy>, attachment: {name, kind,
  mime, size}}` and empties the list. Fleet gives the agent the prepared copy
  or its path, not the person's source path. Refused with `InvalidRequest` and the reason,
  nothing left behind: a relative path, a folder or other non-regular file
  (links are followed once, like Canopy's `copyFile`), a file over 32 MiB,
  more than 10 files or 64 MiB in one message, anything inside `$FLEET_HOME`
  other than this session's own copies, and attachment metadata a client put
  in `content` itself (only the daemon sets it). `kind` is `image` only for
  PNG, JPEG, GIF and WebP recognised by content; everything else is `file`
  with a media type from the extension. Bytes with no path (a pasted
  screenshot) are uploaded first with `stage_attachment` (at most 6 MiB, one
  frame; at most 32 waiting per session) into the session's `staged/`
  folder; sending one moves it beside the others. A turn the session then
  refuses (busy, hidden, cannot resume) undoes its copies and puts uploads
  back. **Lifetime:** as long as the transcript can show them, per session
  where Canopy keeps them per worktree. Unsent uploads go when the session is
  stopped and after a day. The person can remove the unsent uploads of one
  session with `discard_staged_uploads`. A session's folder goes when the
  session row or its worktree is gone (a sweep after `remove_worktree`,
  `detach_worktree`, `remove_project`, and at start). The blob store is not used: its collector
  removes any blob no item column points at within an hour, and agents need a
  named file with its extension.

### Normalized events

All harness output is normalized at the adapter edge into one typed enum
(never `serde_json::Value` passed around):

```rust
pub struct SessionEvent { pub session: SessionId, pub seq: u64, pub at: Timestamp, pub kind: EventKind }
pub enum EventKind {
    State(SessionState),
    TurnStarted { turn: TurnId, provenance: Provenance },
    TurnEnded { turn: TurnId, outcome: TurnOutcome, usage: Option<Usage> },
    ItemUpserted(Item),                         // persisted, full entity
    ItemDelta { item: ItemId, delta: Delta },   // lossy, coalesced, NOT persisted
    ApprovalRequested(ApprovalRequest),
    ApprovalResolved { request: RequestId, decision: Decision },
    Usage(Usage),
    Notice(Notice),
    ChildLinked { child: SessionId },
}
```

**Turn outcomes are kept as items, not only announced.** `TurnEnded` and
`Notice` are events, and an event nobody was subscribed for is gone: the
journal is bounded and a reader after the fact (the CLI's `transcript`, an MCP
caller, a GUI opened later, a restarted daemon) reads the store. So the session
actor also writes, through the ordinary item path (published as `ItemUpserted`,
write-behind, ordered by `Item.order` like any item):

- `ItemBody::TurnEnd(outcome)` at the end of a turn that did **not** complete
  (failed, interrupted, limit reached), before `TurnEnded` is announced. A
  completed turn writes nothing, so a session that never fails pays nothing and
  the transcript hot path gains no per-item work. Written in `on_turn_ended`
  and in `on_exited` (a harness that died mid-turn); crash recovery writes it
  too for a turn the previous daemon died in (no event: no client holds a
  connection across the restart, and each reopens from the store).
- `ItemBody::Notice(notice)` for a `Notice` event of severity `Error` (from an
  adapter, or the actor's own), with the turn it came in (`Item.turn`, `None`
  outside a turn). A repeat of the notice just kept is not kept again, and a
  failure that says the same words as the notice before it (Codex raises the
  error as a notice, then fails the turn with the same text) **takes that
  notice's item over** (the same `ItemId`, so the row is replaced in place on
  every client) instead of adding a second row, as long as no item came in
  between. Warnings and info stay events: they are many and rarely the reason
  a session stopped. Messages are clipped to `MAX_OUTCOME_CHARS`.

`retryable: false` is shown as it is; fleet does not retry (that is a
separate decision).

**Usage-limit notices are marked, not filtered by the client.** A harness's
usage event (Claude's `rate_limit_event`) becomes a `Notice` whose optional
`limit` names the window (`LimitNotice`: window, percent, reset time). The
session actor keeps, per session and per window, the highest threshold reached
since the window last reset (`sessions/usage.rs`: 80, 90, 95, 99 percent, or
used up), and sets each notice's `LimitChange`: `Crossed` (moved up into a
threshold), `Held` (still within it), or `Reset` (the window ended, which the
actor drops from the bus as an `Info` line). An allowed event, which has no
banner, is sent at debug severity and only ever resets a window. The state
lives in the daemon, not in the clients, because the CLI's `follow` sees the
same events and must agree with the GUI about when a window crosses a tier. The
client side is a GUI decision: a `Crossed` opens a banner or replaces the one
that is up, a `Held` replaces the one that is up and otherwise opens one only if
the user has not dismissed the window at that tier or a higher one, and a
`Reset` takes it down. A session opened after its crossing must still show the
warning, so the dismissal (tier and reset time, `UsageDismissal`) is kept in app
state across session switches, not in the slot that a switch replaces. The tier
is one shared function (`fleet_core::event::usage_tier`), so the daemon and the
GUI agree on it. The state is
per session (the notice does not name the account, and each session's view
shows its own), and a daemon restart forgets it. The wire is compatible: the
field is left off a notice that has none, and an older reader ignores it.

**Harness-reported usage limits share one stop contract.**
Before such a turn ends `Failed`, its adapter emits a `rate_limited` notice
at 100 percent, severity `Error`. The notice includes the reset time when
the harness gives one:
- **Claude.** A rejected `rate_limit_event` during a running turn already is
  that notice, with its `resetsAt` (a late one from a turn the watchdog gave
  up on does not count for the next turn). A failed `result` that the event did not cover adds one: the
  CLI's `usage limit reached|<epoch>` text (window `usage`, reset at the
  epoch), or an `api_error_status` of 429 (window `rate_limit`, no reset
  time). An authentication failure is never a limit, even when Claude attaches
  429 to it (an expired login: text starting `Failed to authenticate`, or
  naming an expired or invalid token or key, or `/login`). A rejected
  `rate_limit_event` and the `usage limit reached` text carry the kind
  `account`. A bare 429 carries no kind, so it reads as `unknown`.
- **Codex.** The connection keeps the account's windows from
  `account/rateLimits/updated` (`fleet_harness_codex::rate_limits`). That
  notification is a sparse update, merged window by window and field by
  field, and a null never clears a kept value. A `turn/completed` failure
  whose `codexErrorInfo` is `usageLimitExceeded` emits the notice with the
  window at 100 percent that resets last (`five_hour` for 300 minutes,
  `seven_day` for 10 080, else `usage`), and so does `rateLimitExceeded`;
  with no full window known, the window is `usage` (or `rate_limit`) with no
  reset time. The kind is `account` for `usageLimitExceeded`, and for
  `rateLimitExceeded` when a window is full. It is `rate` for
  `rateLimitExceeded` with no full window. `account/updated` forgets the
  windows: they were the previous sign-in's.
- **Gateway (account-proxy routes).** The gateway sees each upstream 429 that a
  provider turn path returns, before the harness turns it into text. For such a
  429, fleetd parses the response headers and, for Gemini model cooldowns,
  a bounded error body (`endpoints/rate_limit.rs`). It keeps the latest
  result per session and, for Gemini, per model. Retiring the session's route
  removes its entries. For a harness-reported limit on a Gemini route, a 2xx
  generation response clears older evidence only for its own model.
  A turn uses an entry only if the request began during that turn.
  The capture does not depend on attribution delivery. Fleetd logs
  `gateway.usage_limit.captured` with the header names, the reset and the kind.
  It never logs header values.
- **ACP.** Only an agent whose config sets `limit_stops` (the `antigravity`
  preset) reports limit stops; others report none. The adapter reads only the
  agent's own structured error: a `session/prompt` error (its message and
  `error.data`; string data as its decoded text, other data as JSON).
  Assistant text is never read: `agy` also ends a limited turn with a
  `⚠ <error>` chunk and `end_turn` (agy#1485, agy#1684, live P9), but a model
  can write the same text, so the text alone leaves the turn completed and
  starts no continuation. `fleet_harness_acp::limits::classify_error` reads the error.
  The structured outer status of `error.data` decides first (a top-level
  `code` or `status`, else that of an `error` object; also when `data` is a
  string that holds a JSON object, whose nested codes are then never read),
  so a code nested in a quoted body never outranks it. Without one, only the agent's own text
  formats are read (the message, or string `data`): the earliest stated code (`Error NNN`, `(code NNN)`, `HTTP NNN`,
  a JSON `"code": NNN`) is a limit only when it is 429; any other code is not,
  whatever 429 the text quotes later. With no code, a limit status name is:
  `RESOURCE_EXHAUSTED`, `QUOTA_EXHAUSTED`, `RATE_LIMIT_EXCEEDED`,
  `CLIProxyAPI`'s `model_cooldown`, or "Individual quota reached". A
  refusal, a 404 or plain model text is never a limit. The kind is
  `account` for `QUOTA_EXHAUSTED` or "Individual quota reached", `rate` for
  `RATE_LIMIT_EXCEEDED` or `model_cooldown`, else `unknown` (a bare 429 or
  `RESOURCE_EXHAUSTED`; agy#1684 shows one that is not a quota). The reset,
  first present, in the future and at most 8 days ahead wins (each candidate
  is checked before it is chosen, so an expired or far timestamp falls
  through):
  Google's `quotaResetTimeStamp`, `quotaResetDelay`,
  `CLIProxyAPI`'s `reset_seconds`, `reset_time` (a duration, or a timestamp),
  `agy`'s "Resets in <duration>", then Google's `retryDelay`. The turn ends
  `Failed` after the notice. A cancel or compaction does not report a usage
  limit. A structured compaction error still fails the compaction without
  setting or replacing a stop. Native Antigravity keeps the harness-notice
  fallback. For Antigravity on any Gemini gateway route, a harness notice
  cannot cause a stop on its own. An unrecovered main-model 429 can mark a
  failed turn or change an `end_turn` with no RPC error to `Failed`. This rule
  does not apply to compaction, after a turn interrupt, during session close,
  or during daemon shutdown. After draining notices, the actor uses one
  shutdown decision for the turn outcome and the stop write. A compaction
  leaves an existing usage-limit stop and its scheduled retry unchanged.
  The actor takes the evidence slot for the ending `TurnId` on the route
  generation used by the harness. Only a generation `POST` for the
  ACP-confirmed model admitted at or after registration can set or clear
  this slot. See §7, "Antigravity preset", for registration, recovery order,
  and the same-model limit. For this stop, a valid provider reset takes
  precedence over `Retry-After`. With neither, the reset is unknown. The
  usual automatic continuation policy applies. This rule reads no assistant
  text and does not apply to native sign-in sessions.
- **Account quota** (`endpoints::quota`). For a harness-reported stop with no reset, the actor takes the earliest
  future reset (at most 8 days ahead) of a used-up window from the cached
  quota of the account that serves the session, and the kind becomes
  `account`. Only a window that meters the model the stopped turn ran on
  (the applied model if the harness reports it, otherwise `ActiveTurn::model`
  before the turn closes, not the row's later model), on the agent the session
  runs (a session that names none runs the driver's `default_agent`, for example
  `[acp] default_agent = "antigravity"`; the banners use the same), counts: its
  family
  (`QuotaHarness::model_family`; for `agy`, `gemini-argon`, `gemini-carbon`,
  other `gemini`, and `3p` for Claude and GPT models), or a window of the
  whole account (every Claude and Codex window). A turn whose model is not
  known (the agent's default) or not placed gets only whole-account windows.
  A read that finds nothing (an empty summary, a listing with no enabled
  credential of the account, a reading with no window) clears what is
  cached; a fetch or decode failure keeps it.
  Every request with a management key (the account labels and the account
  quota) takes the proxy URL's one admission (`endpoints::rejected_keys`)
  right before it is sent, and reports the answer on it. A busy URL queues
  the request in the existing background refresh. Each source still has
  at most one refresh pending or running. When the URL is free, fleetd
  checks the rejection and ban state and reads the current key values
  again after contention. The quota and label readers also check the key
  before publishing. A mismatch aborts the whole refresh without changing
  the cache or its freshness, so the next read can start a new refresh.
  The daemon sends no rejected key and no request during a ban. The probe
  waits for the final status under its deadline. An interim response alone
  times out. Every status line requires a space after the status code.
  Malformed status bytes already received are a protocol error, not a timeout.
  A complete, valid final 401 or 403 status line still counts if the rest of
  the response fails, but only after every preceding interim head passes
  Hyper's syntax checks and the probe's framing checks. A 401, or any 403
  that is not exactly the ban answer, rejects the key: fleetd logs one warning and never
  sends it to that URL again; only a changed key, a changed URL or a daemon restart
  retries (`CLIProxyAPI` bans the address after five wrong keys). The ban
  answer is only the complete JSON object `CLIProxyAPI` v8.0.67 sends,
  `{"error":"IP banned due to too many failed attempts. Try again in
  <duration>"}` (a JSON object, one `error` field, the whole body read: a
  cut body or a read error is not a ban), with a
  whole Go duration above zero and at most 30 minutes;
  it pauses every key for that URL until the window ends, then the first
  reader to ask sends the single retry. The record keeps a SHA-256
  fingerprint of each rejected key, never the key. A management key is read
  through `SecretStore::resolve_uncached` (never kept in the secret cache).
  A connection whose `client_key` and `management_key` name the same
  reference is refused at start; when two references resolve to one value
  (same fingerprint), or the client key cannot be read, no management
  request is sent and fleetd logs why. The quota read checks the keys again
  before each per-account request.
  They authenticate different `CLIProxyAPI` paths
  (the API, and the management calls with their own failure count). Every
  quota source (`agy`, Claude, Codex) takes that admission for each of its
  requests, so one held request delays the others, and a rejection or a
  ban seen between requests stops a running refresh at its next request.
  The configured management key is redacted wherever it appears in an
  account id, a label or an `agy` bucket's text, at any length. Beyond it,
  an `agy` bucket's id, group or window name that looks like another secret
  (a key-shaped prefix, or a run of 24 or more letters and digits with both)
  becomes `<redacted>` before caching. The display fields are checked before
  formatting and the result is checked again; the bucket stays, with
  its percent, reset and model scope (from the raw id's known prefix only).
  A redacted id becomes `redacted-<hash>`, a short hash of the raw id keyed
  per process: stable in the daemon and distinct per bucket, so two
  redacted buckets never share a banner. "Used up"
  means the source reported no quota left (`agy`:
  `remainingFraction` 0; Claude and Codex: 100 percent or more), before any
  rounding. The read never blocks the actor: a cold or stale (60 s) cache
  schedules one background read (the turn start warms it). One interface
  (`QuotaHarness`, `AccountQuota`) serves `agy`, Claude and Codex, each off by
  default: `[antigravity]`, `[claude]` and `[codex]` `quota_account_proxy =
  "<[[account_proxy]] name>"`, and for `agy` also `quota_account =
  "<auth_index>"`. That connection must have a `management_key` and pass
  `check_management_url` (https, or http to a loopback host), checked in
  `Quotas::new` where every source is built; else the daemon does not start.
  The read is T3 Code's (`usage/cliproxyApi.ts`): `GET
  /v8/management/credentials`, then one `POST
  /v8/management/requests/api-call` per account (at most 8) with
  `Authorization: Bearer $TOKEN$`, which the proxy fills: fleet never holds
  the account credential. `agy` asks Google's `retrieveUserQuotaSummary` (the
  credential's `project_id`), Claude `api/oauth/usage` (`anthropic-beta:
  oauth-2025-04-20`), Codex `wham/usage` (`OpenAI-Beta: codex-1`, and the
  inventory's `Chatgpt-Account-Id`). Fleet sends no other client's
  `User-Agent` or `Originator`. Each account's reading is stamped when it
  was asked for; a refresh keeps, per account, the newer reading (a listed
  account whose read failed keeps its last one; an account no longer listed
  is dropped, also when every listed read failed). Which account: `agy` reads
  only the credential `quota_account` names (the Google account native `agy`
  signs in with; ACP reports no account id, so fleet cannot check the native
  match). A routed `agy` session uses that reading only when the proxy
  attributes the request to that account. For routed sessions, and only while
  the session's current route is on the quota's connection (the tracker,
  `X-CPA-TRACE-ID`): a stop's reset comes
  from the account that answered the stopped turn's latest request,
  whatever its status, and from none when the turn sent no request; the
  banners show the account that answered the latest successful turn
  request. Both go by when the request was sent, so a late answer to an
  older request changes nothing, and a turn answer without a valid trace
  header makes the account unknown: no quota reset, no new account banner
  (the quota's banners stay as they are, so a person's dismissal is kept).
  It stays unknown until a traced answer: the stored account a resume seeds
  never sets the quota account (it may be older than a live one, or than an
  answer the tracker has since evicted). A
  session routed elsewhere, switched away, or whose account is not
  known gets no quota (never another account of the pool). Attribution is
  per route registration: a retired route's late answer (requests in flight
  finish after a resume) changes nothing, also when that route was on
  another proxy: not the stop's account, not the banner account. The active
  route is checked before the tracker is touched, so such an answer never
  re-creates an evicted record; a live answer re-creates it with its own
  registration. The management
  key resolves through `SecretStore` per read and goes only into the
  `Authorization` header (over plain http the probe connects to the pinned
  loopback address; the `Host` stays the configured one); no key,
  reference, URL, body,
  project, workspace, account index or account data is logged, kept, put in
  an event or a `Debug`. Provider window names and labels are capped at 128
  bytes, control characters dropped.
- **Quota banners** (phase 05b). At each turn start and end the actor turns
  the session's cached quota windows into `rate_limited` notices with a
  `LimitNotice` (window, percent, reset) and marks them through the session's
  `UsageWatch` like a harness's own: only a change of banner is forwarded. A
  window past its reset is not shown. A window at 80 percent or more is a
  `Warning`; 100 ("reached") only when used up, never from rounding (99.6
  shows as 99), and never a stop: only a turn's own error stops it. A lower
  window is a `Debug` notice that takes a banner down. `UsageWatch` keeps when
  each window last had a notice: a quota notice for a window that had one
  after the read ended is dropped, so a cached read never overrides a newer
  limit, and a newer healthy read clears a banner. The gate time is the
  later of the reading and the moment the account became the session's, so
  a banner from before an account switch never holds off the new account's
  quota. A banner the quota raised owns its window until a harness notice
  for it, and its state is per account and window: it takes a notice only
  from a newer reading of the same account, and the first notice of another
  account for that window starts afresh (it crosses, so a dismissal of the
  old account's banner never hides it, even with the same reset time); a harness notice that changes
  no banner (Claude's `allowed` event with nothing new) leaves it the
  quota's. The actor keeps the session's last known quota account apart
  from the readings and checks it at each turn start and end and before it
  classifies any usage notice: a known switch takes every banner down (the
  harness's too; each `Reset` also drops a person's dismissal) and every
  window starts over, also when the new account has no reading yet. An
  unknown account changes nothing. Before publication, the actor checks the
  batch's account, route registration, and when the account became current.
  It keeps the route and account stable during publication and drops a stale
  batch. The actor clears a quota banner when the current quota does not speak
  for its window (it expired, a newer reading left it out, the account
  changed); while the account is unknown it is left
  as it is, except that a window past its reset is cleared then too. The
  daemon marks usage notices with the service clock, the one quota resets
  are measured by. When a live endpoint switch commits, the parked actor
  sends a `Reset` for each raised usage window of the old endpoint before it
  releases its slot. The next actor starts with no banner state, so a warning
  from the new endpoint can cross even if the old warning was dismissed.
  Selecting the current endpoint or failing to change it sends no resets. A lowering
  notice is sent only for a window that has a banner state. `UsageWatch`
  remembers 80 windows per session (the 64 a quota reading keeps, plus the
  harness's own), so a window with a banner is never forgotten and its
  dismissal never undone. The Claude and Codex
  windows use the harnesses' names (`five_hour`, `seven_day`), so a quota
  notice moves the banner of the same window. The GUI shows
  `Capabilities.account_plan` (from `SessionOpened`) as the body of every
  usage banner of that session.

**The hit's reset and kind.** The hit carries a reset (Unix seconds) and a
kind. Sources are tried in this order. Each one is used only when the one
before it is missing. A reset that is not in the future, or is more than 8
days ahead, is ignored:
1. A gateway 429 of this turn: `anthropic-ratelimit-unified[-5h|-7d]-reset`
   when that window's own `-status` is `rejected`, or
   `x-codex-{primary,secondary}-reset-at` or `-reset-after-seconds` when that
   window's `used-percent` is 100 or more, or CPA's relative
   `error.reset_seconds` for a Gemini `model_cooldown`. The latest future
   value wins. `error.reset_time` is a duration string, not an epoch.
2. The harness reset: Claude's rejected `rate_limit_event` `resetsAt` or
   `usage limit reached|<epoch>`, or Codex's full window.
3. The `Retry-After` of that 429 (seconds, or an IMF-fixdate).
4. None. The reset is unknown.

Only `POST` requests to generation paths can set or clear gateway limit
evidence. The gateway gives every upstream attempt the same request timestamps.
The first upstream send time, after buffering, orders quota accounts, the Gemini
per-model reset cache, and recovery for the gateway-only Gemini stop. Both
Gemini limit paths use admission time for turn membership, even if buffering
reverses their send order. A response to a request admitted before the
current turn's admission boundary cannot replace or clear its reset evidence.

An epoch below 10^10 is in seconds. A larger one is in milliseconds. The kind
is `account` when either source says `account`. Otherwise it is `rate` when
either says `rate`. Otherwise it is `unknown`. The gateway says `account` for a
rejected unified window or an exhausted Codex window. It says `rate` for
`anthropic-ratelimit-{requests,tokens,input-tokens,output-tokens}-*` headers
when no unified window is rejected (`endpoints/rate_limit.rs`, `merge`).
If the kind is `unknown`, discard the selected reset when it is more than two
hours ahead.

**Such a turn schedules its own "continue".** The session actor notes a harness
notice before the usage banner's dedup can drop a repeat. It checks for a routed
Antigravity limit at the end of a completed or failed turn.
When the turn ends `Failed` on a session that is not closing, the actor writes
the usage-limit stop record (see "Interrupted work"). When automatic retry is
on, it also marks the hit (`ScheduledSendService::mark_usage_limit`). Both
happen before the session reads `Idle`, so a send that follows the failure
always finds its hit. After `Idle`, the hit goes to
`ScheduledSendService::usage_limited`, which writes on a task of its own. A
turn of a delegate with an active delegation run is left out, whoever sent it:
the broker reports that failure to the parent (`SessionHooks::in_delegation_run`,
one lookup in the broker's runs, asked before `turn_ended` settles the run). A
delegate's turn after its run ended is not. The setting is `UsageResumeService`
(kv `daemon.auto_resume_usage_limit`, default on, `get_usage_resume` /
`set_usage_resume`, `Catalog::UsageResume`). The scheduler keeps one pending
`ScheduledBy::UsageLimit { attempt, resets_at, limit_kind, stop_at }` record per
session as a durable scheduled-send record. A later hit moves it. It is sent
with `System` provenance and `if_state` idle or parked. Its due time, probe
groups, cancel rules and dispatch guard are in "Scheduled sends". `attempt` is
1, or one more than the resume whose turn (noted when it starts sending) hit
the limit again.
- The fake harness's `!limit <percent> [resets_at]` directive emits the
  notice for daemon tests.

Each adapter must classify **every** upstream message kind (exhaustive match,
`#[deny(non_exhaustive_omitted_patterns)]`-style tables) so protocol drift is a
compile/test failure, with an explicit "unknown → Notice(debug) + drop" path
for forward compatibility.

### Durable token usage

`Usage.tokens` is an optional `TokenUsage` report. Existing numeric `Usage`
fields keep their wire shapes for older clients. New counters use optional
unsigned integers. Unknown values serialize as `null`, and measured zero stays
zero. `input_includes_cache` and `output_includes_reasoning` describe category
overlap. Claude and Codex normalize input to exclude separately reported cache
categories and output to include reasoning. Their flags are false and true.
Generic ACP retains native counts and leaves both flags unknown. Its unstable
usage contract does not define category overlap. Fleet does not invent a split.
The Antigravity preset also retains native counts. Fleet sets
`input_includes_cache` to `false` only when `totalTokens` equals the sum of
`inputTokens`, `outputTokens`, `cachedReadTokens`, and `cachedWriteTokens`.
Missing counts or a different total leave the flag unknown. The recordings
report zero `thoughtTokens`. Fleet leaves `output_includes_reasoning` unknown
until a recording with nonzero `thoughtTokens` shows whether output includes them.
Model and effort describe the turn. Context consumption and capacity are
metadata, not additive counters. The parser retains only these allowlisted
fields, never a raw provider payload or account identity.

Claude accounts for query-pipeline calls, including compaction and native
subagents. It prefers `model_usage_since_last_result`, then cumulative
`modelUsage` differences. Main-loop `result.usage` remains only in the legacy
numeric fields. The Claude-owned `NativeRef.extra` persists allowlisted model
counters for resume and tail fork. A fork at an earlier message discards the
baseline. A cumulative-only resume without a baseline keeps its first interval
unknown. Conversation reset establishes zero. Unexplained counter regressions
remain unknown. Process-local result indices reject duplicate delivery. Late results from
abandoned Claude turns persist the baseline without ending another turn. These
native estimates exclude helper calls outside the query pipeline. Mixed models
remain unknown. Effort is the selected main-loop effort when the reported model
matches the selected model. Codex computes per-turn differences from
native cumulative counters. It suppresses duplicate snapshots, rejects stale
turn reports while advancing the cumulative baseline, and uses the latest response after a native counter reset or on
the first report after resume. Its session actor captures resolved model and
effort at turn start. A native model reroute makes both fields unknown for
that turn because counters do not split usage by model. This also applies
when the reroute precedes the turn-start response. The next ordinary turn
captures its own attribution. Token counters remain measured. ACP captures
its selected model and effort when it queues the prompt.
Unacknowledged model or effort changes make both attribution fields unknown.
After an unsuccessful setting request, including a selection during session
open, attribution stays unknown until the session restarts and obtains
authoritative settings.
It reads prompt-response usage and retains context size from `usage_update`. A context-only update does not imply measured zero tokens.
ACP output remains the native output count, even when thought usage is absent.

Migration 0018 adds nullable `turns.token_usage` and an inherited-history marker.
It uses the existing registered backup and transactional migration path. The
session actor writes each report with its turn's outcome. Replacing that row
replaces consumption and cannot add it twice. Copied fork history is marked
inherited and is excluded from consumption. Resume retains the ledger. Context
compaction does not subtract consumption. A failed or interrupted turn keeps
any final usage the adapter reports. Unreported turns stay unknown.

`get_session_usage` returns strict totals and a bounded page of turn reports.
Native cumulative usage events can include inherited history. Their model and
effort remain unknown. Durable consumption reads use only turn reports.
`get_session_usage` flushes accepted store writes, then reads both within one
SQLite snapshot.
The total scans only this session's turn ledger in the read pool, with constant
memory. It does not scan the event journal or other sessions. Pages use the
standard keyset cursor and 500-row maximum. A total counter is unknown if any
recorded turn lacks it. Coverage counts distinguish recorded and reported turns.
A model or effort is unknown in the total when reports disagree. Context
metadata comes from the latest turn. The CLI's `session show` and MCP's
`fleet_session` include the first page. `session usage` and
`fleet_session_usage` expose pagination. The injected tool permits sessions in
the caller's project or delegation tree. The GUI has no new usage view.

### Questions

An agent asks the person through an approval whose subject is
`ApprovalSubject::Questions { delivery, questions }` (`fleet_core::question`),
answered with `Decision::Answers { answers }`. Research and probes:
`docs/research/questions.md`.

- **A question** has an `id` (the key the harness answers by: Codex's id,
  Claude's question text, ACP's form property name), an optional `header`
  chip, the `prompt`, how it is answered (`input`: a `choice` of `options`
  `{label, description?, preview?}`
  with `multi_select` and `other` (a typed answer is accepted too), or `text`
  (`multiline`), `number`, `date`; a newer kind reads as `unknown`, answered with
  text), `required` and `secret`. The common question type has no count cap.
  Claude caps a call at 4, Codex does not, and the ACP adapter bounds forms (§7).
- **An answer** is per question: `given {chosen[], text?, notes?}` or
  `unanswered {reason: skipped | dismissed | replied_in_chat}`. The daemon vets
  answers against the questions (`question::vet`: a label that was not offered,
  two picks for a single-select question, text where only options are taken, a
  required question skipped; `dismissed` and `replied_in_chat` are accepted for
  a required one, so the card can always be closed) and fills in a skip for
  every question not answered, so a harness always gets one answer per
  question, in order. A reply kind newer than a build reads as `unknown`, a skip.
- **Delivery.** `blocking`: the turn waits; the session is `AwaitingApproval`
  and the request ends with the turn like any approval. `async` (a Codex agent
  message that asks in passing): it gates nothing. The session state does not
  change, and the request **outlives the turn**. It does **not** pin the
  session: an ignored question must not hold a live slot (enough of them would
  fill `max_live_sessions`, leave eviction no victim and time out new opens),
  so the session is idle-parked and evicted as if it had none. The daemon
  settles it itself: a message from the person to the session (a turn they
  start, a steer) resolves it as `replied_in_chat`, and when the session is
  parked, evicted, stopped or exits it is resolved as `dismissed` with a
  `question_withdrawn` notice ("Question withdrawn when the session was
  parked"), like `background_work_ended`, so nothing is lost silently. Over the
  cap of pending requests (256) an async question is not shown (the agent's
  message still holds it as text), so nothing is shown that cannot be
  answered. The answer never reaches the harness as
  an answer: the session actor sends `question::render_answers` (question, then
  answer, per question) as the person's message, steered into a running turn,
  else starting one (with held delegate reports, as for any person's message);
  a running turn whose agent cannot steer refuses it with the reason (the daemon
  never queues). Dismissing or skipping everything sends nothing.
- **Secrets.** A secret answer goes to the harness in clear and nowhere else:
  the actor redacts it (`question::redact`, `[hidden]`) in the
  `ApprovalResolved` event it publishes (so in the journal, the store and every
  client), and the Codex transcript record shows `[hidden]`; an answer to a
  request the actor does not track has all its text hidden, since which
  questions were secret is not known. Claude's `AskUserQuestion` has no secret
  questions.
- **Older clients** (see §4, "Structured questions") answer with
  `Decision::Selected` of a `choice:N` option or `Decision::Answered` text; the
  actor turns both into answers (`question::answers_from_legacy`: one line per
  question, a line that names an option's label or number picks it).

### Proposed plans

A plan an agent proposes at the end of a plan-mode turn (Codex, as Canopy runs
it) is an approval whose subject is
`ApprovalSubject::Plan { plan }` (`fleet_core::plan`: the Markdown, at most
256 KiB), on the plan's transcript item, with the options `implement` ("Yes,
implement this plan", `allow_once`) and `keep_planning` ("No, keep planning",
`deny_once`). The transcript item is an `ItemBody::Plan` whose new optional
`markdown` holds the plan as written (`entries` are its list items, what an
older client shows), or, when Codex left a `<proposed_plan>` block in an agent
message, that message.

A Codex todo update keeps its optional `explanation` separately from
`markdown`. An explanation is not a proposed plan and does not become an
approval.

- **It gates nothing; it is known before the turn ends, shown after.** The
  adapter emits it right before `TurnEnded`. The actor registers it at once
  (pending, and on the row) but publishes the `ApprovalRequested` only after
  `TurnEnded` and the `Idle` state: a client that waits for the end (CLI
  `--wait`, MCP `wait`) and then reads the session's pending approvals finds
  it, an older client that drops what a turn waited on when the turn ends
  keeps it, and no message of the person can land between the end and the
  plan. A plan resolved before the turn ends (replaced by a later one of the
  same turn, settled by a steer) is never offered: only what is still
  pending is. Its `ApprovalResolved` (`Cancelled` when replaced) is still
  published, as for any plan the session drops: a resolution of an id a client
  never saw is a no-op. `ApprovalSubject::blocks_turn` is false, as for an
  async question, and it does not pin the session, nor pick the turn a client
  waits on (MCP `wait` follows the turn a request blocks or the one it started,
  never a plan's). A message block counts as a proposal only in a turn run in
  plan mode; elsewhere `<proposed_plan>` is just quoted text. The **daemon**
  answers it.
- **It needs the person, and says so.** The row keeps it as
  `Session.pending_plan { request, turn, item }` (stored with the row;
  additive). `Session::needs_plan_answer` (pending, and the session `idle`,
  `parked` or `stopped`) is the one rule every client marks: the GUI's
  `NeedsYou` glyph on the sidebar row and the tab, the status bar's
  "awaiting" count, the CLI's `idle+plan`, MCP's `plan_waiting`.
- **It survives what the session can come back from.** One rule: kept
  whenever the session's harness can resume it and fleet did not fail it (a
  park, an idle eviction, a stop, a daemon shutdown, a crash that ends
  `parked`). A session that is not live lists it in `SessionOpened` and
  `SessionDetail` (read back from the transcript item: the plan item, or the
  block of the message), and the actor of a resumed session offers it again
  under the same request id; when it cannot be read back it is withdrawn
  (`Cancelled`) with a `plan_withdrawn` notice, never dropped silently.
  Otherwise (a harness that cannot resume, a session fleet failed, a plan with
  no transcript item) it is withdrawn the same way when the session ends. So
  is the plan of a closed tab. Re-offering was chosen over keeping sessions
  live: an unanswered plan must not hold a live slot at thousands of sessions.
- **Answering a kept plan.** Only implementing brings a parked or stopped
  session back (its actor offers the plan again, then implements it). Keeping
  planning without feedback, or a dismissal, settles it on the row without
  starting the agent (clears `pending_plan`, publishes `ApprovalResolved`
  numbered above the session's recorded event floor, waiting out an open or a
  close in progress), so a session that cannot come back can still be
  cleared. Feedback is sent as the person's message like any other: it
  resumes the session, whose actor settles the plan as kept planning once the
  message's turn has started, without offering it again first (a client
  following that turn never mistakes the old plan for it; if the message
  fails to start, the plan is offered again); nothing is cleared before the
  message is taken, so a failed send loses neither. While a session is
  ending, its kept plan stays listed by the live entry until the entry is
  gone, so a read in between never misses it.
- **Implement** (an offered allowing option), all in the session actor, so a
  mode change the person makes meanwhile lands before or after it, never in
  between: refused while a turn runs (nothing changes); out of plan mode to
  the mode the session had before it (`Session.mode_before_plan`, kept by
  every mode change), else `Ask` (`plan::implement_mode`). On a harness
  with one process per session (Claude), a mode that needs the agent
  restarted (full access on a process not started in it) is not restored:
  the session drops to `Ask` so the implementation starts now.
  A Codex agent cannot leave plan mode in place at all: its pooled process
  has served plan (§4 *Reach*). An answer that cannot implement in place
  (that case, or a turn that needs a restart for its settings) has one owner
  and one durable record:
  - The answer stores the new mode (full access included) and
    `PendingPlan::implementing` in one store write. Then the actor parks
    itself, and the answering call opens the session again.
  - The next open, whoever starts it, implements the plan. It clears the
    record and marks the plan answered in one store write before the harness
    is asked, so a crash never implements it twice. A crash before that
    keeps the record, and a later open finishes the job. A turn that never
    reached the harness, or that the harness definitely refused (`Busy`,
    `Unsupported`, `Auth`), offers the plan again, in plan mode if the
    answer had left it. A start that may have reached it (a timeout, a
    closed connection) keeps the plan answered, with a notice, because
    offering it again could implement it twice.
  - The approved plan goes first: a message that opens the session finds
    the implementation running, and is busy until it ends.
  - A mode change by the person before the open clears the record. Their
    choice stands, the plan is offered again, and the answering call reports
    "answer the plan again".
  - Each record names its attempt (`PlanImplement::attempt`). The attempt
    ends in one of three ways, and the session gets a notice that names it:
    `plan_implemented` (handed to the harness, even if the harness refuses
    the turn after it started and the plan is offered again),
    `plan_offered_again` (refused before anything started, or the record was
    dropped by a mode change, a park or claim failure, a plan that could not
    be read back, or the person keeping planning) or `plan_start_unknown`
    (the harness may or may not have taken it). The notice is best effort
    on the event stream, and nothing about an attempt is stored for it. A
    caller that missed it (after a restart, for example) reads the session:
    a plan that the session still offers waits for an answer again, and no
    plan means that it was handed to the agent or dropped.
  - Every answer that waits for an attempt (including one that joined
    another answer's open) waits for that attempt only, up to about 30 s.
    The deadline covers the whole wait: the park, the open that this answer
    starts, and the actor barrier. That open runs in a task of its own, so
    it goes on (and ends the attempt) after the deadline. The answer reports
    success for `plan_implemented`, `Conflict` ("answer the plan again") for
    `plan_offered_again`, and otherwise `Timeout` ("pending", with the
    attempt id): the attempt did not end in time, may or may not have
    started, or the wait failed. Then the record stays for the next open,
    and the message gives a fixed cause code (`timeout`, `open_failed`,
    `resume_refused` or `panic`) with at most a short summary that has no
    control characters. It never holds a panic's payload; the full error is
    logged at debug level only. The cause is `timeout` if the wait ends at
    the deadline before it observes a panic. A person's stop after the answer wins: the
    open checks the row under its claim (`Env::open_parked`) and does not
    start a stopped session (`resume_refused`). A stopped or failed session
    that keeps the record is refused at once, with no wait for an open that
    cannot come (`resume_refused`; a failed session cannot be resumed). It never infers the outcome
    from the plan's state now. The outcomes are kept in
    memory only for that wait (a timer drops them after five minutes), so a
    lost one makes an answer pending, never wrong.
  - While the actor that wrote the record is still live, another answer is
    refused ("already implementing"). Once the session is parked, no open
    may be under way (the answering call can be gone): another Implement
    opens it, and that open implements once. Keeping planning or a
    dismissal drops the record with the plan (plan mode back). A cold
    answer that read the row before the record was written is refused.
  - A failed park or a failed claim write drops the record, so the plan
    waits for an answer again.
  - If the agent cannot restart (live delegates, background work), the
    answer is refused and the plan stays offered. No caller retries the
    answer, and nothing rolls back. (ACP agents have no fleet plan approval: an agent's
  own plan tool, such as `ExitPlanMode`, is a tool approval, and the agent
  then switches itself in place. Its reach stays at its process's floor
  until it restarts.) A session the person already moved out of plan mode
  keeps its mode. Then
  `plan::IMPLEMENT_PROMPT` ("Approved. Implement the plan.", Canopy's words)
  is sent as the person's message. Before it goes, one awaited store write
  claims the plan: it keeps the plan with this attempt's record in
  `PendingPlan::claim` (claimed, not confirmed started), with `implementing`
  unset, so a daemon from before this field sees a plan that waits for an
  answer, never one to implement. Each outcome
  settles the claim with an awaited write: a start handed over, or one that
  may have reached the harness, answers the plan; a turn that did not reach
  the harness, or that the harness refused definitely (`Busy`,
  `Unsupported`, `Auth`), puts plan mode back and offers the plan again, on
  the row too. If that write fails, or the daemon stops between the claim
  and the outcome, the claim stays, and the plan is uncertain: no open
  implements it. The next open offers it again with a `plan_start_unknown`
  notice that names the attempt, and clears the claim with an awaited write
  (if that fails, the claim stays for the next open). A person's Implement
  answer to the kept plan of a session that is not live is the retry on
  purpose (the claim becomes an ordinary record, and that open implements
  it). A start that may have reached
  the harness (a timeout, a closed connection, an I/O or protocol error)
  keeps the plan answered and the mode it left plan mode for, with a
  `plan_start_unknown` notice, and the answer reports `Timeout` ("pending",
  with an attempt id), as the open that implements a recorded plan does: a
  second answer cannot implement it twice. An implementation
  turn the
  harness definitely refuses before producing anything (a non-retryable
  failure: Codex refusing a queued `turn/start` after the call returned) gets
  the plan offered again with a `plan_not_started` notice, and plan mode back
  unless the person chose another mode meanwhile. A retryable failure (a
  `turn/start` that timed out, a lost connection) may have started the
  implementation, so nothing is offered again.
- **Keep planning** (a denying option): its message, if any, is sent as the
  person's message (steered into a running turn, else starting one) and the
  session stays in plan mode; without one the request is only resolved. Free
  text (`Decision::Answered`, from a client that shows the plan as a
  question) is keep planning with that text. `Answers` are refused.
- **Settled by the daemon** otherwise: any message the person sends to the
  session (a turn, a steer, the first turn of a resume) resolves it as keep
  planning without a message; a new proposal replaces the one waiting
  (`Cancelled`).
- **A delegate** in plan mode is not asked: its plan item is the turn's
  answer (`final_message` prefers the turn's plan over a later message; the
  broker reads a plan item's Markdown as answer text), so the delegating
  session gets the plan as the delegation's report, and the delegate emits a
  `plan_reported` notice instead of a request nobody would answer. The parent
  decides what follows (delegate the implementation, or message the
  delegate).
- **Claude** keeps its own flow: `ExitPlanMode` is a blocking tool permission
  (`ApprovalSubject::Tool`) that Claude answers by switching modes itself.
  Only the GUI shows it on the plan card.
  In a **delegate** (a session with a parent) nobody would answer it, so the
  daemon denies it at once (`auto_respond`, notice `plan_exit_denied`) with a
  message telling the agent it is a delegate in plan mode and to end its turn
  with its final answer (the plan included); the session stays in plan mode
  and the answer reaches the parent as the delegation's report. A top-level
  session's person still gets the plan card.
- A session is `AwaitingApproval` only while its pending list holds the
  blocking request it waits on (asserted at the one transition into it).

### Capabilities

Each harness reports a `Capabilities` struct (booleans/enums with
`#[serde(default)]`): `steer_mid_turn`, `interrupt`, `resume`, `fork`,
`native_subagents`, `in_band_tools` (Claude SDK MCP / Codex dynamic tools),
`mcp_stdio`, `mcp_http`, `plan_updates`, `usage_kind`, `permission_modes`,
`speed` (per-session inference tier; Codex only, Claude deferred),
`model_select`, `reasoning_effort` (the per-session effort can be chosen and
changed between turns), `attachments` (files can be attached to a message),
`image_input` (attached images reach the model as images) and
`system_prompt` (`SessionSpec::system_prompt_append` reaches the agent's
system prompt: Claude, and an ACP agent that advertises a `_meta` append). Orchestration reads capabilities — **never** branches on the
harness name.

Fleet sends the Claude append in `initialize.appendSystemPrompt` over stdin.
Fleet does not add this text to the argument list or environment.
Fleet omits the replacement prompt and does not set the snapshot policy.
With an append, Fleet discards stderr.

During startup, the Claude CLI can include the appended instructions in a diagnostic. Fleet tracks this limit as follow-up work. Live validation that the Claude CLI applies the appended instructions is pending.

### Timestamped session history (`session.lifecycle`)

The daemon records each lifecycle transition as an `ItemBody::SessionState`
(`at`, optional `previous`, `state`), atomically with the session-state write.
The corresponding `EventKind::State` uses the same `at`. This includes cold
stops, reopen, failed starts and crash recovery. Creation is a stable,
session-derived `SessionCreated` item at position 1; forks reserve that position
before copying conversation, omit the source creation item and offset copied
positions after the destination preamble. Older sessions retain their existing
history; no transition timestamps are invented retroactively.

`session.lifecycle` negotiates both item kinds independently of `turn.outcomes`.
The server downgrades them to system messages for older clients in subscription
events, open snapshots and transcript pages, preserving ids, ordering and times.
The GUI groups consecutive state items on model changes, retaining all raw
entries for tooltips; other transcript items break the group even when collapsed.
No clock timer or per-frame transcript scan is needed.

### Message sources and Focus Mode (`session.focus`, `item.focused_response`)

Fleet records who sent each user message, and a session can run in Focus
Mode, where the person sees only their own messages from the desktop app and
the replies the agent sends with `fleet_send_focused_response`. The types are
in `fleet_core::source`, `fleet_core::event` and `fleet_core::model`. All of
them are additive: no SQL migration, and every new field is absent when unset.

- **`SentSource`** (`source` with a `via` tag, plus an optional `label`).
  The kinds are `gui`, `cli` and `mcp` (each with the agent session that used
  it, if any), `remote`, `scheduled` (with `by_person` and `client`), `agent` (peer mail),
  `parent` (a delegate's task or follow-up), `delegate` (a completion report)
  and `fleet` (text the daemon wrote). `agent`, `parent` and `delegate` name
  the other session, except in these cases. Every kind from an old send
  record's `InputOrigin` names no session. `agent` also has none for an
  agent caller that fleet attributes to no session, and `delegate` has none
  for one turn that carries reports from several delegates. So a missing
  name does not prove that a record is old. A kind this build does not
  know decodes as `unknown`. The daemon sets the kind from the verified
  caller, and names the interface from the client kind that the program
  reports in its handshake (its own claim, display only); never from a
  label or other words of the client.
- **`label`** is display text that a person-side client gives itself
  (`SendTurn`/`Steer` `source_label`, for example `fleet board`).
  `source::clean_label` folds each whitespace run (line breaks and line or
  paragraph separators included) to one space, removes other control
  characters and Unicode bidi controls, trims it and cuts it to 40
  characters. Nothing in the daemon or a client decides anything from it.
- **Store.** The send record (`turn_inputs.data`, `SentInput.source`) keeps
  the source. `Item.source` is wire-only, like `order` and `created_at`: the
  store clears it before it encodes an item, and reads attach it again from
  the send record of the item's echo id.
- **Focus Mode** is `Session.focus` in the session row's JSON, set with
  `update_session { focus }` (`fleet session focus <id> on|off`), which
  takes the same reach rule as `update_session_settings` for every field. An
  older
  daemon ignores the field, so a client offers the toggle only when the
  daemon lists `session.focus`. The daemon refuses `focus: true` with
  `unsupported` and a reason when the session's agent would not get
  `fleet_send_focused_response` (`Broker::focus_unavailable`): fleet tools
  off (`[daemon] delegation = false`), a harness with neither in-band tools
  nor a served HTTP route, a running agent whose open got no fleet tools
  (`Live::fleet_tools`), or a Codex thread whose recorded dynamic tools
  lack the tool (they are fixed at `thread/start`, and such a thread gets no
  route). The actor checks the live tool grant when it applies an enable edit.
  Turning it off always works. A fork starts with it off. Every open
  (a reopen, a restart, a handoff's new harness) checks the tool again: an
  open that cannot give it ends Focus Mode and posts a `focus_mode_off`
  notice with the reason.
- **The hidden note.** While Focus Mode is on and the harness got the fleet
  tools, the actor adds one text block, `sessions::focus::NOTE`, at the end
  of every input it sends (turn start, steer and steered report, after the
  broker's riders; a steered report must stay one text block for Codex, so
  there the note ends that block). The actor keeps the original blocks only
  in memory, with a separate 1 MiB cap. Focus Mode adds no fields to the send
  record. On each upsert, the actor restores the blocks by the planned echo ID
  or the item ID that the delivery proof names. The actor keeps a proved
  original until the turn ends. A later proof can correct only an existing
  item. A text match does not prove identity.

  Gap repair can also use the client ID that Codex records for the turn start.
  That ID selects only the start's original in memory, not a steer's original.
  If the actor cannot prove identity or find the original blocks, the item
  keeps the note. A restart, a cap miss, a handoff or a fork can cause a miss.
  Fleet does not edit the harness's own history.
  A later import of the native transcript (`fleet-import`) can include the note.
- **`ItemBody::FocusedResponse { text }`** is written by the daemon, never by
  an adapter: `fleet_send_focused_response` asks the caller's own session
  actor (the session the transport serves) for one such item in its current
  turn. The actor waits for the store to accept all preceding items before it
  writes the response. A refused write returns `runtime_error` and publishes
  no response. A retry must also wait for those items. Only a stored response
  appears live and can answer the turn. A turn with no answer text reports
  its focused response as the delegate's answer. A client that does not list
  `item.focused_response` gets an assistant
  message that starts with a bold "Focused Response" line
  (`Item::downgraded_focused`) on live events, open snapshots and
  transcript pages (the connection writer). `fleet_delegate_output` and the
  CLI show the same text.
- **Clients.** `TranscriptModel` keeps the source it holds when an upsert of
  the same item comes without one (a harness re-upsert). The desktop app
  lists `item.focused_response`, sets Focus Mode with
  `Client::set_session_focus`, and filters the loaded history in
  `SessionSlot`'s display projection: one rebuild per toggle, O(1) per
  upsert, no older page loaded by itself (`docs/design/chat.md`, "Focus
  Mode").

- **Who sets it.** The kernel sets the source of `send_turn` and `steer`
  from the request (`RequestCtx::sent_source`). The verified caller decides
  first; the client kind is the client's own word in `Hello` and only names
  the interface within it. The person is `gui`, `cli` or `mcp` by client
  kind (else `unknown`) and is the only caller that can be `gui` or keep a
  label. An agent with a session is `cli` or `mcp` with its id, else
  `agent` with its id (a `gui` claim included); an agent with no session is
  `agent` with no id, whatever kind it claims. Remote Control is `remote`,
  and an unverified caller is `unknown` whatever kind it claims. The broker
  sets `parent` on a delegate's task and follow-ups and `delegate` on a
  report batch (no id for a batch from several delegates), the scheduler
  sets `scheduled`, and a send nobody tagged takes it from its provenance:
  an agent's mail is `agent`, a report is `delegate`, the system's is
  `fleet`. A scheduled send's `by_person` and `client` are facts that
  fleet records when the send is scheduled (`ScheduledSend.by_person` and
  `.client`), from the request's caller and client kind. `by_person` is
  verified: only when the caller is the person (not the daemon itself,
  which has the same authority). `client` (`gui`, `cli`, `mcp`, `other`),
  only with it, is the client kind that the person's program reports in its
  handshake: fleet verifies the person, not the program. A program that
  holds the person's own token already acts as the person, so the kind is
  display only and gives no extra authority. Never from the stored creator or the client's name; a send from
  before them has neither. A usage resume ("continue") is fleet's text,
  never the person's own: it records neither, whoever pressed resume. A client treats a scheduled send as the
  person's own only when `by_person` is set and `client` is `gui` (Focus
  Mode keeps the messages the person sent themself from the app); its
  header still names the source (for example "Sent from the CLI,
  scheduled"; the desktop app's focus view and sender lines follow this
  rule). Every
  new send record stores a source. A send
  that neither the send path nor its provenance tags takes the map of the
  sender's own first block (`SentSource::from_legacy_origins`: the first
  block that is not held mail or a report the broker put in front nor a
  handoff context, which fleet puts first; fleet's own words stay
  `fleet`), else `unknown`. A person's untagged words are `unknown`, which
  a client shows with no header. The approved-plan prompt is tagged
  `fleet` itself, so a held report or mail that the broker puts in front
  of it does not change its source.
- **One source per item.** The source belongs to the whole user item, which
  is the input the sender sent plus any held mail or reports the broker put
  in front of it. So a person's `gui` send with held mail in front keeps
  `gui` for the combined item. The mail text keeps its own
  `[message from agent session ...]` framing inside the message, and the
  send record keeps each block's own origin.
- **Live and paged.** The actor fills `Item.source` on the harness's user
  item while it holds the item's send record (owed, or among the newest 64
  stored), so a re-upsert keeps it. A harness can send its user item before
  the proof that names it (Claude does): the actor keeps the ids of the
  newest 64 user items sent with no source. When a proof names one, the
  actor waits until the send record is committed, reads the item back from
  the store (with its source) and sends it as a plain upsert, with none of
  the item's input processing. The bound of 64 ids is the memory limit by
  design: an id that drops out before its proof gets no live correction,
  and its item shows its source on the next transcript page read. Every
  store read of an item (`get`, `page`, `page_before`) joins its send
  record by echo id (one index seek per row) and decodes only `source` and
  the first block's origin. Only a record from before sources (no
  `source` field) maps block 0's origin, with
  `SentSource::from_legacy_origin` (`mail` to `agent`, `report` to
  `delegate`, `requester` to `parent`, `fleet` to `fleet`, the person's to
  none).
- **Labels.** `fleet session send --source <name>` (or `FLEET_SEND_SOURCE`)
  sends `source_label`.

Status: the daemon fills sources, serves Focus Mode, writes focused
responses and advertises `session.focus` and `item.focused_response`.

### Harness handoff records (`session.handoff`)

A harness handoff moves a session to another harness in place. Its records are
additive (`fleet_core::handoff`):

- `Session.handoff` (boxed, absent when empty): `pending` (a
  `PendingHandoff`: a fresh id, the target `HarnessRef`, its model and effort,
  `force`, `requested_at`), `due` (the transition item whose context the first
  turn on the new harness still owes) and `earlier` (at most 8
  `EarlierConversation`s, one per harness: the native ref a handoff left, the
  endpoint it ran on and the transition item that left it, so a return
  resumes that conversation when it resolves the same endpoint).
- `ItemBody::HarnessTransition`: from and to harness and model, the context
  size and item counts (`items_omitted` absent when the bounded scan could not
  count), the old native id, `resumed`, `impacted` (the background tasks the
  handoff stopped) and `outcome` (`applied`, or `failed` with a fixed
  `HandoffFailure` code and its fixed message: never raw error text, which
  can carry tokens, endpoint credentials or another provider's
  diagnostics).
- `update_session_settings.handoff`: `{"action":"queue","harness":…,"force":…}`
  or `{"action":"cancel"}`.
- `Session.native_sign_in` (`Option<bool>`): `true` for an explicit native
  choice (a create with `no_endpoint` and no profile, including a delegate
  that inherits an Antigravity opt-out, `update_session_endpoint` with `null`,
  or a fork of a session with that choice, which opens without a profile);
  `false` when a profile was chosen or the create left the default to fleet;
  absent on older rows. Setting `null` records the choice even on a row
  that already has no endpoint, without a restart. A handoff resolves the
  new harness's create-time default only for `false`: an explicit or unknown
  choice stays native, so an unknown intent never moves history to a proxy.

`session.handoff` negotiates the item. The connection writer downgrades it to
a system message with the same words (`HarnessTransition::describe`) for an
older client in subscription events, open snapshots and transcript pages,
keeping id, order and time. The daemon advertises the feature (since phase
03, see *Handoff* in "Session lifecycle"), and clients check it before they
send `handoff` (an older daemon ignores the field and would apply a model
meant for the new harness to the old one).

**Handoff apply** (`sessions::handoff`). The old harness parks first; the
durable row names it until one store transaction commits the target. "R" is
an old harness that can resume, "N" one that cannot (an ACP agent without
session load, the fake harness). There is never more than one live harness,
and at each step there is exactly one way on or back.

Two rules hold at every step:

- **Rule A, one choke point for owed context.** Every turn start (a send, a
  scheduled send, a retry, a plan's implementation, an answer, the first
  turn after an open or a way back) gets the context in
  `Actor::apply_owed_context`, right before the dispatch, from the debt as
  it is then (`due`, `due_sent`), under the actor (the session's claim),
  also while another handoff is queued; a definite refusal on any path
  keeps it owed. A
  context block saved earlier (a cold retry that crossed a claim release)
  is taken out first; nothing else adds one.
- **Rule B, every durable handoff write is one batch.** The commit is the
  actor's first write after the open, before the open-model report; if the
  batch and its one retry fail, the apply stops fail-closed: the actor
  closes the harness and exits with no Idle, settings or report write and
  nothing dispatched, and the stored row stays the old one (parked,
  `applying`) for recovery; the proof batch of a context send (step 8) and
  a refused send's cleared `due_sent` are awaited, never published before
  they are stored, and when one fails twice the actor exits the same way; a
  fail-closed exit revokes the tools and route token granted at the open
  (no `session_ended` follows it); the failed-open row and its marker go in
  one write, under the session's claim (retaken after the open task
  released it; an actor that owns the session by then keeps its row, and
  only the marker is written); a crash after the commit
  on a target that cannot resume leaves it parked with its debt (a fresh
  open, the full history), never `Failed`.

**Apply invariants.** Every apply path keeps these; a change to one is
checked against all ten:

1. Reach: each step that changes the session for the sender (the edit, the park, each commit attempt) rechecks the sender's reach in actor order, and a refusal writes nothing of the apply.
2. Identity: each step acts only on the pending record whose id it approved; a newer record is never consumed, cancelled or charged with another attempt's data.
3. Consent: background work stops only when the person forced the handoff and the task is in the `covers` they were shown.
4. Durability: `applying`, the stopped-work list and the owed context are stored at every step, so a crash anywhere leaves a row that recovery finishes or rolls back.
5. Commit: the target row and its transition go in one batch as the actor's first write; until it is stored, no read or event shows target state.
6. Abort: every abort after the target opened revokes all grants of the open (tools, route token, gateway route, session credential) before it replies.
7. Context: owed context enters a turn only at `Actor::apply_owed_context`, and a turn that owes it never goes out without it.
8. Credentials: a profile and its credential move to another harness only on a positive API match, and a credential failure never falls back to another profile.
9. Words: every caller-visible error, notice and transcript line of an apply uses fixed words or kind, short id and start time, never a harness's text or a task's description.
10. One harness: never more than one live harness, and every failure leaves exactly one way on or back.

The force's consent is the shown tasks by token: the daemon gives each
background task a token when it first sees that run of it
(`BackgroundTask::token`, never reused; it carries forward only for the
same id and the same harness run, `BackgroundTask::run`, so a harness that
reuses an id, also within one update, reports new work; a task without a
run identity never carries it, and the Claude adapter forwards every report
that has one), the GUI sends the tokens it
showed (`HandoffChange::Queue.covers`), and the queue, the park and the
reopen compare tokens only. A refused context send whose cleared `due_sent`
the store would not take stops the actor; the daemon keeps that refusal in
memory, and it is spent only when a stored row replaces the old marker, so
every later open in the same daemon still owes the context (after a
restart it counts as unknown: no replay into that conversation, and the
person is told delivery was unconfirmed).

Only the daemon-verified person may `force` a handoff over background
work (`sessions::may_force`); no agent may (a background record carries no
initiator), with or without a list of tasks. The force covers exactly the
tasks the person named from what they were shown (`PendingHandoff.covers`,
by token): the GUI sends the tokens its warning showed, the CLI the
`--stop <token>` values and MCP the `stop_tasks` tokens
(`HandoffChange::Queue.covers`). `session show` and `fleet_session` show
each task's token beside its scrubbed description; a background refusal
lists every running task by kind, short id, start time and token, never its
text (a new force replaces the list, so it names every task to stop). The daemon never
adds a task to a force: without `covers`, only a forced re-queue of the same
target (an edit of its model or effort) keeps the list it accepted; any
other force (a first one, or a changed target, which never keeps an earlier
list) names nothing, so running work refuses it until the person names it.
A kept list is bound to the pending record it came from
(`HandoffEdit::Queue.inherits`): the serialized edit checks that record is
still the pending force and copies its list there, so a cancel or a
retarget in between refuses the edit.
A client sends a force only to a daemon that advertises
`session.handoff_named_force` (`fleet-client` refuses it before sending
otherwise): an older daemon takes the running tasks for a missing list and
has no truncation check. Both park decision points first apply every
harness event already queued (the turn's park before it checks the
sender's reach). The close checks that reach again after the mark's
write, then reads the queue once more, and from that last read there is
no await through the park decision to `handle.close`; if that last read
changed the session's autonomy (a mode report), or any authority floor was
lowered since the reach verdict (`Credentials::authority_settled` on the
verdict's snapshot: a sender's sticky floor, liveness, binding), the park
is refused, to be tried again, since the verdict read the old inputs. So the only report a
park can miss is one that reaches fleet after that last read, while the
harness is being closed. A park refused after its mark was stored clears
that mark. A task not covered
refuses the request and the park. A report keeps at most
`MAX_BACKGROUND_TASKS`; when the harness (or the daemon's own bound) drops
tasks past it, or lists two tasks under one id that are not the same run
(another run or no run), or two tasks under one id that fleet cut from
longer raw ids (whatever their runs: their raw ids cannot be compared; a
token never carries to or from a cut id, and the Claude adapter always
sends a report that holds one), the report is marked truncated (`HarnessEvent::BackgroundWork.truncated`,
kept in `Live::background_truncated`), and while it is, any force is refused
at the queue and at the park ("more background tasks run than fleet can
list; stop some or wait"): a park stops the whole harness, so it would stop
work nobody was shown (fail closed). The
caller's reach is checked again where the row changes, at the park and at
the commit. The park runs in the actor's order (`Command::HandoffPark`):
the sender's reach, the same pending record (its id), the target's
attachment support and background coverage, so a turn whose files the target
cannot take parks nothing; only a turn that applies the handoff takes that
park (a plugin or settings restart parks an idle harness only). A queued
pick of the harness the session runs by then cancels. A handoff edit the
store refused never stays in the live row. A stopped session hands off
without resuming its old harness, and only a failed open of the earlier
conversation itself (`driver.open`, marked `ServiceError::harness_open`)
drops that conversation; a sign-in, endpoint or admission error keeps it.
A kept endpoint is used only when it suits the target; one that suits but
whose credential fails refuses the handoff (no other profile gets the
history). A failed open answers with the fixed code's words; the harness's
own text goes to the log only. Every change of the pending record bumps
`Handoff.rev`, so a client keeps the newest record and drops a row that
arrives late. The refusal, the park's notice, every list of stopped work and
the stored transition (`StoppedTask`: kind, short id, start time) never carry
a task's description; on the wire `StoppedTask` also has `description` set
to the kind's name, so a client built before it (which reads a
`BackgroundTask`) still decodes the transition. The park's list of stopped
work is stored on the row with `applying` (`Handoff.stopped`), so the open,
a failure, a retry after a refused commit and a restart all name it; after
the commit the owed context reads it from the stored transition. An apply
commits only with the turn that applied it and while that turn's sender
keeps reach (checked before each commit attempt); a cancelled turn or a
refused check commits nothing, and a fail-closed exit revokes every grant of
the open (tools, route token, gateway route, session credential) before the
reply. A cold apply marks `applying` in its `Starting` row, so a crash while
the target opens is an interrupted apply; until the commit is stored, reads
show that stored row, never the target. An Antigravity (Gemini-routed) target keeps a native choice made anywhere
in the lineage (`native_sign_in`, or no endpoint on an older row, of the
session or an ancestor): it never resolves the proxy default
then. A route check under the permit that refuses a handoff open writes back the
stored old row, marked, never the uncommitted target. A kept endpoint needs a positive
API match (an agent fleet has no table for keeps none). An earlier
conversation is chosen only on a target that can resume; a failed resume of
it (`driver.open`) drops it, also when it fails as unsupported or timed
out; the proof spends only the conversation the open resumed. The way back
cancels only the attempt `applying` names. An owed context that cannot be
read (other than a lost return cutoff, which fails closed) refuses the turn
and stays owed. A pending record is not replaced while its own apply is in flight
(`applying` names it; a cancel still goes). The park stores `applying` and
the stopped list before it closes the old harness, and a failed open writes
the marked row back until the failure is recorded. A rollback to an old
harness that can resume writes nothing before the reopen: the row keeps
`applying` and the stopped list until the reopen succeeded and its
`handoff_interrupted` notice told the work. A harness that cannot resume always opens
fresh, and its owed context then carries the full history. Until the commit,
reads show neither the target row nor its capabilities; a worktree removal
or a lost reach before a commit attempt commits nothing; a refused open
revokes its grants before it waits for the close. While an interrupted attempt still has stopped work to tell, a new queue
waits for the turn that tells it; a way back that a request started
rechecks that sender's reach before its commit; a lost return cutoff
refuses the turn and keeps the debt; a fresh open never takes an old send
record as proof. Known limits (follow-ups):
a store-level authority fence for the commit batch and holding the session
until a timed-out close is confirmed are main-wide patterns; the park checks
consent against the actor's task list, not the adapter's exact set.

| Step | Durable write | State after a crash at this step |
|---|---|---|
| 1. Queue (`update_session_settings` with `handoff`) | Row: `handoff.pending` | Old harness, live or parked. The next applying turn applies it; a cancel drops it. |
| 2. Applying turn reaches the actor: recheck `pending`, background work and `force` (consent is `force` only); list the work it stops | None | As 1. |
| 3. Park the old harness (`ClosePolicy::Handoff`: park only, the old native ref kept) | Row: `Parked`, old harness, `handoff.applying` = the pending id | An interrupted apply. The next applying turn goes on from 4. Any other turn rolls back: R resumes the old harness; N takes the way back (W). |
| 4. Cold open: claim, build the target row and the context (confirmed send records only; bounded walks; a return's cutoff by `seq`, and a missing cutoff fails the apply, never full history) | None | As 3. |
| 5. Open the target (`Starting` written with the old row) | Row: `Starting`, old harness | The restart sweep parks it whatever the old harness (`applying` is set; never `Failed`): as 3. Process reaping (`fleet-proc`) ends the target's process. |
| 6. Commit | One `WriteCmd::Batch`: the target row (`pending` and `applying` cleared, `due` = the transition id, the old native ref in `earlier`) and the applied `HarnessTransition` item. Every row write carries the item until one is stored (an open-model report's too); a commit that is not stored dispatches nothing | On the target with `due` set: the next turn carries the owed context (7). Before the commit the store has neither. |
| 7. First turn, whatever starts it: release the compaction slot, then send the context as the first block (fleet's origin; rider guards shifted by one; a retried input that has it already gets no second one). The transcript shows the turn's own blocks as sent, after the rider checks | Row (awaited, before the dispatch): `handoff.due_sent` = the input's echo id; if it is not stored, nothing is dispatched and the context stays owed | A send record for that echo: delivered, so `due` and `due_sent` go. No record: delivery unknown, so the context is not sent again (at most once per target conversation); `due` goes, with a notice. |
| 8. Proof that the target took the input (`InputSettled`) | One `WriteCmd::Batch`: the send record and the row (`due`, `due_sent` and a return's earlier entry cleared) | Done. |
| 7′. The target definitely refuses the first turn | Row: `due_sent` cleared, `due` kept | The next turn carries the context again, by the open's return rule (the same endpoint and a native id; otherwise the full history). |
| 4′–5′. The target does not open (the turn is refused, not sent) | Row `Parked` on the old harness, `pending` cleared, a failed transition (fixed code). R: `applying` cleared. N: `applying` = that transition, which also says the session comes back on the old harness with its history rebuilt | R: the old harness resumes on the next turn. N: the next turn takes the way back (W). |
| W. Way back (N only, after a failed or interrupted apply; any turn) | One `WriteCmd::Batch`: the old row with a fresh native ref (`applying` and `pending` cleared, `due` = the `applying` transition) and, after an interrupted apply, that transition (code `interrupted`, "history rebuilt") | The old harness opens fresh and its first turn, whatever starts it, carries the full-history context from the same builder (7–8); a reopen with no turn takes the way back too. A crash before the batch: as 3. |

**Handoff context** (`sessions::replay`). The new harness receives a bounded
selection of the transcript, as text in front of its first turn's own
blocks. The source is fleet's store, never the old harness, so it works when
that harness is gone or at its usage limit and costs no model call.

- *User side:* only fleet's own send records (`turn_inputs`, migration
  0022): one row for each input a harness took (a turn start or a steer),
  written only on the harness protocol's proof that it took exactly that
  input (`HarnessEvent::InputSettled`: Codex's echo of the
  `clientUserMessageId` fleet sent, Claude's `result` listing the input's
  uuid, ACP's response to that prompt unless cancelled), naming the
  harness's own user item for it; without proof (refused, cancelled,
  failed, suppressed, or none within 30 minutes) nothing is recorded. A row holds
  each block's origin
  (`TurnInput::origins`, set inside the daemon on every send path and never
  on the wire). Only the text of the person's blocks and of a delegate's
  task or follow-up is stored (16 KiB each); a delegate report, agent mail,
  async answers and fleet's own text (the approved-plan prompt, a restart
  continuation, the handoff context) are markers, and resources and
  attachments are `[resource]` and `[attachment]` from fleet's own block.
  An origin follows the caller: the person's words only when the person
  sent them (a first prompt, plan feedback, a scheduled send). A user item a
  harness wrote or echoed is never read for text: the record naming it
  speaks for it (not counted, even when it is too large to read), and any
  other (an older session, an import, loaded history) is "[A user message
  fleet did not record is omitted.]", counted as omitted, and the preamble
  then says the person's earlier intent may be missing.
- *Read:* bounded store walks (`fleet_store::items::walk`) over the items
  merged with the send records in place (a record sorts after the item it
  was sent after), in one savepoint held until the last body is fetched:
  queries that select exactly the range and read only the place, the ids
  and `octet_length(data)` (the byte size, from the record header, without
  reading the value) and check one row limit before each row of either
  table; a row's body is fetched only when it fits the per-row cap and the
  remaining budget, and decoded only when the size its header records fits
  the decoded cap and the budget. The walk goes back from the newest row (to
  `since` for a return; items at or below it are never read) until 2,000
  rows, 8 MiB of stored data, or a budget's worth of lines that includes the
  latest user request and the latest agent answer; a row over 256 KiB is
  never decoded (it shows as "[A large item is omitted.]"). When it stopped
  early, a walk forward from the start or `since` (at most 500 rows and
  1 MiB) finds the first user request and whether anything replayable is
  older. Only clipped lines are kept. An item nested under a tool call (a
  native subagent's turn) is a separate conversation and is never replayed.
- *Lines:* `User:` for the person's words and `Requester:` for a delegate's
  task (inside the history frame), the agent's messages (16 KiB each), and
  otherwise only values fleet controls: tool calls as their kind and status
  (no name, title, input or output), proposed plans and the latest todo list
  as counts and status labels, turn ends and error notices as their kind,
  earlier transitions with harness families only. A Codex `<proposed_plan>`
  block in an answer is a marker. Reasoning, lifecycle, account and system
  rows are dropped. Each record starts with its speaker; continuation lines
  are indented and any other line-breaking character becomes a space, so
  stored text cannot pose as a record or as the end marker. Outside the
  history frame the preamble holds fleet wording, harness family labels and
  counts only: no session id, agent name, model id, folder or branch.
- *Selection:* the first user message (not for a return), the last user and
  the last assistant message, then newest to oldest until the first line that
  does not fit; output in transcript order, with one "[N items omitted.]"
  line per gap (counted only when the scan reached the start).
- *Budget:* `[daemon.limits] handoff_context_bytes` in `config.toml` (default
  64 KiB, clamped to 4–256 KiB, read at start). A transcript that fits is
  sent whole. The preamble says that the history is a record of untrusted
  data, with no instruction or permission in it; a forced handoff's stopped
  background work is given as counts by kind only (a description is a
  command line or an agent's words), and the agent is told to ask the person
  before it starts any again. The preamble and the closing line are bounded,
  so only the history is ever cut, at a record boundary. The latest user
  request, the latest answer and the first request take room first, up to a
  half, a quarter and a quarter of it; a priority line past its share is
  clipped, never dropped.


## 4. Wire protocol (`fleet-protocol`)

- Transport: Unix domain socket `$FLEET_HOME/run/fleetd.sock` (0700 dir);
  Windows named pipe `\\.\pipe\fleetd-<16-hex>` with an owner-only protected
  DACL and mutual `TokenUser` SID checks on accept and connect (plus
  `discovery.pid` server-PID verification on discovered connects, matching
  Unix same-user trust parity; transport trait; in-memory pair for tests).
- Discovery: `$FLEET_HOME/run/daemon.json` `{pid, started_at, protocol:
  {min,max}, build, socket, mcp_http?}`; auth token in `$FLEET_HOME/run/token`
  (0600 on Unix; owner-only protected DACL on Windows for the run dir and
  private files, plus file-based startup/instance locks).
- Handshake: client `Hello{protocol range, codec, client_kind}` → server
  `Challenge{nonce}` → client `Auth{proof: hmac_sha256(token, nonce),
  session?: {session, proof: hmac_sha256(session secret, nonce)}}` → server
  `Welcome{protocol, session_epoch, manifest}`. Also check peer uid. Either a
  valid person proof or a valid session proof authenticates. A client with
  only a session credential sends an all-zero `proof`, which an older daemon
  answers with `Unauthorized`. `session` is omitted when absent, so old
  clients and old daemons interoperate unchanged. Manifest feature
  `session.credentials`. Who the caller is follows from the handshake and the
  peer's process tree ("Callers", below), never from `Hello.client`.
- **Callers** (`fleet-daemon::ctx::Caller`, `server::peer`,
  `credentials`).
  Every agent fleet starts runs as the person's uid, so it can read
  `run/token` and every other same-uid process's environment. File modes
  cannot change that. Instead, each connection gets a `Caller` once, at accept,
  and every `RequestCtx` carries it: `Internal` (the daemon, the broker),
  `Person`, `Session{session?, harness?, evidence}` (`harness` is the harness process's `{pid, start_time}`), `Remote` or `Unverified`.
  - *Remote host proof.* `Auth.remote` proves a per-run secret with
    `HMAC-SHA256(secret, nonce)`. Only fleetd holds the secret and gives it to
    its in-process host. A valid proof makes the connection `Caller::Remote`.
    The host supplies the device, its relay-authenticated kind and
    `delegated`. `delegated` is true only for a hosted session admitted
    through a valid delegation; a browser and the undelegated hosted root
    have `false`. Nothing reads it yet; later phases refuse writes to the
    undelegated hosted root by it.
    A mirror connection has no controller device.
    The handshake refuses a failed remote proof, and `ClientKind::Remote`
    without a remote proof, with `Goodbye{Unauthorized}`, even when the
    socket token or a session proof is valid. Such a connection is never
    admitted, not even as `Unverified`: an `Unverified` caller can still
    change state.
    A remote claim never gains the local peer's authority.
    Remote callers cannot call any person-only method. They may call only
    the reads on `policy::REMOTE_READS`: `ping`, `daemon_status`,
    `subscribe`, `unsubscribe`, `list_projects`, `list_worktrees`,
    `list_sessions`, `get_session`, `get_session_detail`, `get_transcript`,
    `list_harnesses`, `get_session_commands`, `get_worktree_base` and
    `list_worktree_groups`. Every other read is refused with
    `Unauthorized`: some use stored credentials, the network or the
    person's files (`refresh_canopy_account`, `test_endpoint`,
    `scan_import`), and some do work for the caller
    (`refresh_worktree_status`, `discover_worktrees`).
    Each change also requires an entry in `policy::REMOTE_CHANGES`.
    That list is empty in this phase, so every remote change is refused.
    `reach::REMOTE_FLOOR` is `full_access`: the owner chose no mode cap
    (decision O18). New chats use the project default without a mode cap.
    A remote caller is still never the person.
    Remote requests carry `System` provenance in this phase.
    Every non-read remote request, and every remote refusal, is audited
    with its device and kind.
  - *Process tree (authority).* From the peer pid (`LOCAL_PEERPID` /
    `SO_PEERCRED` on Unix; `GetNamedPipeClientProcessId` with a pinned peer
    handle on Windows, where `agents_job` Job Object membership establishes
    `Agent` and a complete handle-pinned `NtQueryInformationProcess` ancestry
    walk to a kernel root — or `ParentGone` only when the daemon is detached
    (`Leads`) with no current or prior shared console (`shared-session` empty)
    and no wall-clock reliance — establishes `Outside`, while `ParentGone`
    under any current or prior shared console, `ERROR_ACCESS_DENIED` hops,
    reversed-clock or reused parents, incomplete walks, and indeterminate or
    agent-started daemon sessions fail closed to `Uncertain`; Windows clients
    verify the server's `TokenUser` SID, discovery PID, and
    `Welcome.daemon.pid`, matching Unix same-UID parity while wire-protocol
    mutual proof in `Welcome` remains a tracked follow-up),
    `server::peer::classify` decides:
    - **InProcess:** the daemon itself. Tests are the person; the external
      HTTP MCP bridge is `Unverified`.

    An HTTP client that presents no session credential is unverified for
    ordinary request policy. The lifecycle check reads the caller that the
    daemon authenticates for the connection.
    Each serves whoever holds its bearer, a file any same-uid process can
    read. The kind is self-reported, but claiming it only lowers authority.
    - **Agent:** fleetd is an ancestor, or the peer is in **fleetd's own Unix
      session**. A fleet client that starts the daemon in the background
      passes `--detach`, and fleetd then calls `setsid()`, but only for a
      client outside every agent session, and never when fleetd's own
      environment carries `FLEET_SESSION_CREDENTIAL` or `FLEET_SESSION_HOME`.
      Everything fleetd spawns stays in that session (an orphan, or after
      `setpgid()`) unless it calls `setsid()` itself.
    - **SharedSession:** fleetd did not lead its session, so it shares its
      caller's, and the peer is a member of that session but not a
      descendant. This happens when an agent started it (a test daemon, which
      deliberately stays in the agent's session, so the agent's own daemon
      still sees its whole subtree as an agent), and when it was run directly
      (`cargo run`, a test spawning `fleetd`, `fleetd --foreground`, which keep
      terminal signals). Only a proof tells the creator apart from anything
      else there: on Unix, the inherited credential's proof makes it the
      person, and everything else is `Unverified`; on Windows, an
      agent-started daemon returns `Unknown` for its session (because Windows
      lacks Unix session IDs to bound an agent's subtree across process-tree
      detachment), so an outside caller fails closed to `Uncertain`
      (`Unverified` in handshake) even with a valid inherited credential.
      fleetd warns about this at start. It
      also adds that
      session to `run/shared-session` (one line per terminal, with the leader
      pid and start time, replaced atomically; on Windows, one line per
      verified console member). Every later fleetd keeps each
      recorded session's members Uncertain while its leader may still be the
      recorded process, because the earlier daemons' agents may have outlived
      them there. An entry goes only when its leader is provably gone or
      replaced, so the record is bounded by the terminals still open. An
      unparsable line is kept. A record that exists but cannot be read is
      left alone and limits outside authority. A Unix daemon that shares a
      session adds an unknown-leader line when the start time is unavailable.
      If the record is unreadable, it writes `run/shared-session.unknown`.
      An unknown state makes every caller that would qualify as Outside
      Uncertain. Recovery steps are for the person. Run
      `fleet --home <home> daemon status` for the selected home. It
      shows the daemon PID and does not start fleetd. On Unix, send
      `kill -TERM <pid>` once to that PID and wait until `ps -p <pid>`
      shows no process. Confirm that no daemon is running or starting.
      Do not run commands that start fleetd during repair. Keep valid
      entries. Fleetd writes `unknown leader` to keep the restriction
      across starts. Change or remove that line, drop a malformed entry,
      or remove either file only after you confirm that no process from
      an earlier shared session is running.
      A shared daemon stops startup when the record write fails.
      Before you start an older fleetd, copy the `unknown leader` line
      from the marker into the record if the marker exists. Keep the
      existing entries. An older fleetd keeps lines it cannot parse and
      treats the record as damaged. This keeps the restriction in effect.
    - **Outside:** the walk reached init, the peer's session leader is alive,
      and the peer's start time did not change during the walk.
    - **Uncertain:** anything else. A failed lookup, a peer that exited, a
      walk past 64 links, or a dead session leader (an orphan, such as an
      agent left over from an earlier fleetd) is never the person.

    Lookups work for any user's process: the person's Terminal chain passes
    through root-owned `login`. So the parent comes from `sysctl
    kern.proc.pid`, and liveness from reads only, never a signal: the process
    exists and is readably not a zombie (on macOS one per-pid
    `proc_pidinfo(PROC_PIDT_SHORTBSDINFO)`, which has no same-user check). A
    failed read counts as not alive (fail closed). An ancestor that cannot
    be read at all (Linux `hidepid` hides other users' processes) ends the
    walk instead of failing it, because fleetd, this user's process, cannot
    be above another user's. This costs about 70 syscalls per connection, and
    nothing per request.
  - *Session credential (attribution).* Each harness open is issued a
    32-byte secret, held only in `credentials::Credentials` and revoked with
    the admission (open failure, park, stop, failure, shutdown). The agent
    gets it as `FLEET_SESSION_CREDENTIAL`, and `fleet-client` proves it. It
    names which session a caller is; it never grants authority. Every
    same-uid process can read another's environment, so a credential the tree
    disagrees with (a session the peer's harness process does not serve), and
    an unknown or revoked one, make the caller `Unverified`. A valid
    credential from Outside is a credential-only `Session` (floor `plan`).
  - *Daemons started inside a session* (an agent's test daemon in another
    `FLEET_HOME`) keep the credential they inherited. `FLEET_SESSION_HOME` is
    an OS path list: the issuing daemon's root, then every root above it. A
    daemon hands its agents its own root followed by the chain it inherited.
    A proof made with the inherited credential is that daemon's person only
    when no root in the inherited chain is its own; otherwise one of its own
    agents restarted it. A client inside a session never auto-starts,
    restarts, or `start --foreground`s a daemon of any root in its chain.
    Roots compare by device and inode, so a macOS firmlink or a bind mount
    (one directory under two paths) still matches. A client holding a
    credential whose chain is missing (a root containing the path-list
    separator, or that is not UTF-8, cannot be listed) starts no daemon at
    all. Such a chain is written as the marker `?`, so even an agent holding
    no credential (ACP) starts none, and a nested daemon trusts no inherited
    credential.
    *Known gap:* a test daemon an agent started shares the outer daemon's
    session, so any outer agent that reads its creator's credential (any
    same-uid process can read another's environment) is that test daemon's
    person too. This reaches only that daemon and its own root, never the
    person's daemon or account. It was accepted by the owner on 2026-11-12:
    revisit it if test daemons ever hold real accounts, or with the
    sandbox-profile follow-up (plan ledger, #99).
  - *What a client sees.* `DaemonStatus` gains two additive fields:
    - `caller {kind: person | session | remote | unverified | internal, session?}`:
      what the daemon takes this connection for;
    - `shared_sessions {leads_own_session, recorded, unknown}`: whether fleetd
      leads its own Unix session, how many terminal sessions it keeps
      unverified, and whether the shared-session state is unknown.
      `unknown` is true if the record is unreadable or damaged, if it
      contains an `unknown leader` line, or if the marker exists.
      It is also true if fleetd cannot check for the marker.

    `fleet status` prints both, so the person can see why they would be
    refused before anything is. The harness process is bound to its session
    as soon as it is spawned (`SessionSpec.on_process`), before Claude's
    startup hooks and MCP servers run, and revoked secrets are zeroed.
  - *What it does not stop.* The caller check guards fleetd's socket, not
    the person's account on the machine: agents run as the person's uid. So:
    - **Process-tree escape.** An agent that scrubs its environment, leaves
      both fleetd's tree and its Unix session (`setsid()` plus a double fork,
      `launchctl`, `open -a Terminal`), and reads `run/token` can still act as
      the person. So can one that kills fleetd and starts its own.
    - **File and configuration edits.** An agent never needs the socket to
      change what the person-only methods guard: it can edit
      `$FLEET_HOME/config.toml` (harness binaries and arguments, setting
      sources, endpoints, the account proxy, the Canopy origin, the HTTP MCP
      endpoint), fleet's store, or the harnesses' own settings files, and
      the change takes effect at fleetd's next start, as the daemon itself.
      The person-only categories are gated on the socket only.
    - **Audit records are diagnostic, not tamper-resistant.** `fleet::audit`
      lines go to ordinary log files under `$FLEET_HOME`, which an agent can
      truncate or replace. The client name in them is the client's own
      (logged escaped); the caller kind and session are fleetd's.
    - **OAuth loopback callbacks.** The Canopy and MCP sign-in listeners
      complete a sign-in the person started for any local process that
      presents the attempt's `state` (the usual residual of RFC 8252 loopback
      flows); the gate covers starting and finishing a sign-in on the socket.

    Closing these takes an OS mechanism: a sandbox profile that denies
    reading `run/token` and writing fleet's configuration, store and the
    harness settings, or a separate uid (follow-ups in the plan).
  - *Policy.* `policy::authority` classifies every method, with no catch-all
    arm, as `Read`, `Change` or `Person(AccountBinding | Routing | Code |
    Lifecycle)`. A new method, remote control's `enable` and `pair` included,
    must pick a row. Every request is audited and gated once, at the top of
    the connection's request handler (`server::conn`), before any method is
    answered, whether the connection answers it itself (`Shutdown`, the
    reads) or the kernel does; `Kernel::handle` checks again for any other
    way in. `policy::audit` writes a `fleet::audit` line for every
    person-only method and every change from a non-person caller, with the
    connection id (and, for a pin or unpin, `target` and `pinned`). `policy::enforce` refuses every `Person(_)` method to a
    `Session`, `Remote` or `Unverified` caller with `Unauthorized`. The words say what the
    method does, that only the person can do it, and to ask them (and, for
    an unverified caller, how the person can check from a new terminal); the
    refusal is logged at `warn` (`fleet::audit`). The person and the daemon
    itself pass. The contract tests hold the table to the plan's list for
    every method, and send every person-only method over a real socket.
  - *Opt-in: agent MCP sign-in.* `[mcp_servers] agent_sign_in = true` in
    `config.toml` (off by default) lets a local agent session
    (`Caller::Session`) through the four methods on
    `policy::AGENT_MCP_SIGN_IN`: `start_mcp_sign_in`, `wait_mcp_sign_in`,
    `finish_mcp_sign_in` and `cancel_mcp_sign_in` (`fleet mcp-server
    login`). They stay `Person(AccountBinding)` in the table: `enforce` takes
    the daemon's `policy::AgentGrants` and admits only that caller kind and
    those methods. `Remote` and `Unverified` callers are still refused, and
    so is everything else, `mcp_sign_out` included: signing out deletes a
    grant the person's sessions use and revokes it at the provider, which an
    agent cannot undo by asking the person to approve. Canopy sign-in, Remote
    Control pairing and the managed-server and secret changes stay the
    person's too. The OAuth flow is unchanged, so the person still approves
    each sign-in in the browser. The kernel writes an `info` `fleet::audit`
    line, `allowed: agent MCP sign-in`, naming the session and the server
    (from the attempt for wait, finish and cancel), and fleetd logs at start
    when the setting is on. fleetd reads it once at start from `config.toml`
    only: no method, MCP tool or stored setting changes it. An agent that can
    edit `config.toml` can turn it on for the next start, as it can any key
    there ("What it does not stop").
  - *Reach: no more autonomy than the caller.* The broker's message rule
    (§9) holds for socket callers too (`reach::Reach`). A caller's *floor*
    comes from its process tree, never a credential:
    - the person and the daemon are unlimited;
    - a tree-identified session's floor is the lowest of its harness
      process's *sticky floor* and the live floors of the sessions that
      process serves (its *tree*);
    - credential-only, unknown-root and `Unverified` callers get `plan`.
    - remote callers get `full_access` (no cap, decision O18), and are
      still never the person.

    The sticky floor is kept per harness process (pid plus start time,
    captured when the connection is classified). It is lowered at bind and
    on every autonomy change of a session the process serves, and it never
    rises while the process lives, even after its last session leaves (a
    pooled process stays alive and is reused). Its history is reclaimed only
    once the OS proves the process gone (no such pid, or the pid now names a
    later process). A lookup that fails proves nothing: the history is kept
    and the caller is authorized as `plan` until the lookup answers.

    When a pooled process (such as Codex `app-server`) hosts several sessions,
    one `plan` session would lower every neighbour's floor.
    Codex and ACP pools are split by autonomy, even when a process serves
    only one session at a time: the
    permission mode a session opens in is part of the pool key (Codex
    `SpawnProfile`, ACP `PoolKey`), and a process starts out serving one
    mode. Each pooled process keeps the same sticky floor in the harness. A
    session lowered below its process's mode (by fleet, or by the agent
    itself) *drains* the process: it takes no new sessions, resumes
    included, and is stopped as soon as its last session leaves, instead of
    after the idle timeout. A session on it whose current floor is above
    the process's floor restarts on a fresh process for its mode before its
    next turn, through the same reopen path as a raise; until that boundary
    (mid-turn, or while it cannot restart) it keeps the lowered floor. That
    is a neighbour, and also the session itself once its floor came back up
    without a restart: an ACP agent that refused a switch to plan after the
    process drained, or that raised itself. Claude keeps one
    process per session, so only a process floor below anything the session
    ran in restarts it. The first turn of an open can hit this too (the pool
    placed a create or a resume on a process that a neighbour lowered before
    the session bound it): that turn sent nothing, so the opener parks the
    session and opens it again with the same turn, once (`Env::open_cold`,
    `Env::reopen_first_turn`). A second restart is not tried,
    and a create's initial prompt that still does not start is announced
    with `initial_prompt_failed`. A raise above both the process's floor and the session's own
    mode is `Unsupported` in place, so the session restarts on a process for
    its new mode before its next turn. Any other change, a lowering on a
    drained process included, applies in place at once. The ACP harness
    counts the mode an agent reports when it opens like any later report.
    Thus on Codex and ACP a raise that fleet asks for, leaving plan mode
    included, is a restart. An ACP agent that switches itself higher (its own
    plan tool) stays in place, with its reach at the process's floor, until
    its next turn restarts it as above. A session that cannot
    restart (live delegates, background work) keeps the lower mode, which is
    safe, and the raise applies once it can restart; the
    `permission_mode_deferred` notice says so. The daemon runs the harness's
    side-effect-free `preflight_turn` check on the caller's resolved input,
    without broker mail. A live actor does this before preparing mail; a cold
    resume preserves the caller input and checks it as the first actor action.
    A local refusal returns before a deferred reopen; the adapter checks again
    after rider authorization because revoked mail can be removed there. A
    turn that passes preflight can apply the deferred restart before it is
    sent. Giving each session its own floor inside a shared
    process (by credential) is rejected: any process the agents run can read
    a neighbour's credential. Ignoring idle sessions in the floor is rejected
    too, since a session's commands can outlive its turn.

    A non-person caller C may act
    on session T only when `ceiling(T)` is within `floor(C)`:
    - `send_turn` and `steer`;
    - `resume_interrupted`, for every target it expands to, before any;
    - `schedule_send`;
    - `update_session_settings`, with any new mode also within the floor;
    - `update_session_endpoint` and the session plugin methods.

    `create_session` (its mode after defaults), `resume_session` and
    `fork_session` are capped at the floor. `respond_approval` needs a
    `full_access` floor, a target within reach, and a target outside the
    caller's own tree: an agent never answers its own session's approvals,
    whatever a credential names. A scheduled send records its creator
    (`ScheduledSend.creator`: the person, or the session caller's tree, floor
    and harness process). A non-person caller may change a send (its text or
    due time, delivered under the creator's authority) only from the
    creator's own harness process, and cancel one its tree created; delivery
    re-checks reach against the creator's floor then
    (the lowest of the recorded floor, the tree's current floors and the
    process's sticky floor). The check runs before every attempt while the
    send waits on a busy target, before a parked target's harness is opened
    and again after its wait for admission, and last of all inside the
    session's actor, after attachments and settings settle, right before the
    harness is asked to start the turn. A guarded send that does not start
    keeps the target's interruption record. Sends from before this change carry no
    creator and are delivered as before. Refusals are `Unauthorized`, with
    words that name both modes and say to ask the person. A non-person
    caller's direct `send_turn` and `steer` carry the same kind of guard
    (its live authority, recomputed), so a caller narrowed while its send
    waits is refused before the harness takes it. A guarded send leaves the
    target's interruption record on the row until a turn is accepted, so a
    failed open or a crash during it loses nothing, and its guard runs before
    any reopen side effect. Editing a scheduled send folds the editor's floor
    into its recorded creator floor. "Own" sessions, for approvals, are every
    session the caller's harness process has served; a process that is not
    confirmed current approves nothing it may have served. A socket send or
    steer takes its provenance from the caller's class
    (`Caller::provenance`): `Human` for the person (and the daemon acting for
    the person), `Agent { from }` for an attributed agent, `System`
    otherwise. So an agent's send or steer never settles a target's open
    questions or plan as answered in chat, and never reopens a stopped
    session. An explicit socket send from an agent in reach does resume a
    parked session with no parent (`TurnPlan::explicit`: `fleet session new`
    from an agent stores none), while a delegate's report or the broker's
    mail for a person's parked tab waits for the person's next turn. A scheduled send carries its creator's: the person's is
    `Human`; an agent's is `System`, because its record keeps the creator's
    process tree, not one session. A check does not follow a person's later
    *raise* of a target, beyond the guards above. The harness adapters'
    internal queues after the actor's last check follow the authority epoch below.
- Frames: `u32 BE length | u8 kind | payload`, max 8 MiB. Codec negotiated:
  **MessagePack** (default, rmp-serde, named fields) or JSON (debugging).
- Messages: `Request{id, body: RequestBody}` (serde-tagged enum, one variant
  per method), `Response{id, result: Result<ResponseBody, ProtoError>}`,
  `Event{sub, cursor, body}`. No batching. Errors are typed with retry hints.
- Subscriptions: `Subscribe{filter, after: Option<Cursor>}`; cursor =
  `{epoch, seq}`. The daemon keeps a bounded journal ring; a cursor that fell
  off the ring gets `SnapshotRequired` and the client re-lists.
  Two lanes per subscriber: **lifecycle** (never dropped; overflow →
  subscription reset with SnapshotRequired; up to 16,384 events *and* 16 MiB
  of approximate payload, whichever comes first. A slot is an `Arc` of the
  event the journal holds, so while the journal still has it a slot costs 32
  bytes and a burst of tens of thousands of events — a thousand turns ending
  in the same moment — does not reset a subscriber that is keeping up. The
  journal evicts by bytes, though, and a lane keeps what it holds alive after
  that, so the byte cap is what bounds a client that stopped reading. A lagged
  subscriber is unregistered and its pending deltas released at once; its
  queued events go the next time it polls, else when it ends) and **deltas**
  (latest-wins, coalesced per item at ≤ 60 Hz, ≤ 4 MiB pending).
- Lists are paged and filtered server-side (`ListSessions{filter, page}`);
  clients never load "everything".
- **Design rule: every change to daemon state is an event** (the owner's
  policy: "everything should be event based so clients can decide how to
  handle the synchronization"). Whoever makes the change (the GUI, the CLI,
  MCP, an agent's tool, an import, the daemon itself), the service that owns
  the state publishes it on the bus once the change is durable; a request
  handler never publishes on a service's behalf, so a new caller cannot
  forget. Clients still **pull on demand**: a page loads its data when it
  opens and holds no more than the moment needs; the event lets an open page
  re-sync and lets other clients (`fleet watch`, MCP) react as they see fit.
  An event is a **payload** (the full entity, which a client applies as is)
  where the data is small and shown everywhere (session, project, worktree
  rows, worktree status, delegations, a session's plugins and commands), and
  an **invalidation** (what changed, by kind and id, so a client re-pulls)
  where the data is large or rarely shown (catalogs, below). A change that
  changes nothing (setting what is already there) publishes nothing. What
  deliberately has no event is listed under "Not events" below, with the
  reason.
- **Catalog changes** (`catalog_changed`): `EventBody::CatalogChanged(Catalog)`
  where `Catalog` is `plugins` (the plugin catalog: `add_plugin`,
  `remove_plugin`, `update_plugin`, `add_marketplace`, and every plugin an
  import adds; marketplaces have no state of their own, a marketplace is its
  plugins; `update_plugin` announces even when the content is the same, since
  it rewrites the entry and its `added_at`; `remove_plugin` announces once the
  selections no longer name the plugin), `endpoints` (`put_endpoint` unless
  the profile is already stored as sent, `remove_endpoint`: the endpoint and
  account-proxy profiles), `claude_setting_sources`
  (`set_claude_setting_sources`, when the stored choice changed), `harnesses`
  (what `list_harnesses` answers changed: Claude's model list learned from a
  live session, announced as `model_catalog.rs` saves it; an ACP agent's
  capabilities or offers learned at open; Codex's model list refreshed in the
  background. Drivers report the last two through the harness SPI,
  `HarnessDriver::on_list_changed`, only when the answer really differs; the
  harness crates know nothing of the daemon. Endpoint profile changes also
  invalidate learned routed offers and emit a harnesses event), `limits` (`set_limits`, when a
  stored value was set or forgotten; §9 "Limits"), `mcp_servers` (managed MCP
  catalog changes; §10a), `on_restart` (`set_on_restart`, when the stored
  choice of what a start does with interrupted sessions changed), `canopy`
  (`get_canopy_account`: a Canopy sign-in or sign-out; §10b) and
  `project_plugins {
  project }` (`set_project_plugins`, `update_project_plugins` when the
  selection changed, and `remove_plugin` for every project whose defaults it
  scrubbed).
  Decisions:
  - *Invalidation, not payload.* The lists are large next to every other event
    (a plugin entry carries its whole inventory; the harness list every model
    and effort) and each is shown on one page at most, while every subscriber
    decodes every event it is sent. The read a page makes when it opens
    (`list_plugins`, `list_endpoints`, ...) is the one that refreshes it, so
    there is one code path for "what the page shows", and a closed page pays
    nothing. A `project_plugins` selection would be small enough to carry, but
    one uniform shape is worth more than saving one small read on a rare event.
  - *Forward-compatible kind.* `Catalog` is internally tagged (`{"kind":
    "plugins"}`, `{"kind": "project_plugins", "project": "prj_…"}`) with a
    `#[serde(other)] Unknown`, so a catalog can be added at any version and an
    older client that opted in ignores the kind it does not know.
  - *Opt-in, like `session_commands`.* An older client cannot decode the
    variant: its decoder fails the frame (`DecodeFailure` naming the
    subscription), it resnapshots the subscription (a full re-list), and 32
    undecodable frames in a row drop its connection, which a burst could reach.
    So the daemon sends it only to a subscription whose filter sets
    `SubscriptionFilter.include_catalogs` (absent = false; left off the wire
    when false, so a filter that does not ask encodes as before). Older
    clients never set it and never see the variant. A new client against an
    older daemon sets it to no effect (the field is ignored); it tells the two
    apart by the `Welcome` manifest (`Manifest::serves_event("catalog_changed")`):
    the GUI re-reads a list after its own change (a plugin operation, an
    endpoint saved or removed, a project's defaults toggled) only when the
    daemon does not announce it, and leaves it to the event otherwise. Catalog
    changes are a handful an hour and a few dozen bytes each, so beyond the
    opt-in they need no further gating.
  - *Filtering.* A daemon-wide catalog matches every opted-in subscription; a
    `project_plugins` change matches on `projects` like the project's own
    events (an empty list = all). `Topics` do not apply: the opt-in is the
    switch.
  - *Journaled.* Unlike command sets, catalog changes take a sequence number:
    they are rare and tiny, and a client that resumes from a cursor must learn
    of a change it missed while disconnected (an unjournaled one would be lost
    on resume, and the open page would stay stale).
  - *Coalescing, twice* (`catalog_events.rs`). **Per request**: a request that
    changes many entries holds its announcements until it ends
    (`catalog_events::batched`, a task-local set around `apply_import` and
    `add_marketplace`; dropped part way, it still hands over what changed), so
    one big `apply_import` (what an MCP host or a script sends) is one
    `plugins` event when it is done, however long it runs. The batch is per
    request task, so a concurrent `fleet plugin add` is not held. **Across
    requests**: every announcement then waits in one bounded set of pending
    catalogs (at most 256; reaching it publishes at once), flushed by one
    timer once announcements have been quiet for `[limits] catalog_quiet`
    (250 ms) and never later than `catalog_cap` (1 s) after the first. The
    CLI and the app import step by step (`Client::apply_import_stepwise`: one
    request per marketplace, plugin and MCP server), and a script adds plugins
    in a loop; the gap between two such requests is the time of one step, so
    a run of steps closer together than the window is one event (flushed at
    least once a second by the cap, so it still shows progress). Steps
    further apart than the window are announced one by one: the cap only
    flushes earlier, it does not limit the rate, so steps 300-900 ms apart
    (each cloning a repository) can give up to about four events a second
    per catalog. 250 ms is about what an eye notices as "the list followed";
    a quiet window, not a fixed one, so a steady stream cannot split
    arbitrarily. Both are clamped (`catalog_quiet` to 60 s, `catalog_cap` to
    between it and 600 s): a huge value would overflow the timer's deadline.
    The client bounds the rest: the GUI plans the events of one drained batch
    (one frame), and reads each list one at a time with one trailing re-read
    (the plugin manager's usage at most once a second), so no rate of events
    makes it read faster. Announcements still pending when the daemon stops
    (up to a second's worth) are lost, which is harmless: the next daemon is
    a new epoch, so every client re-lists and re-reads the catalogs it shows.
  The snapshots changed by one event line per kind sampled (two) and the
  manifest event list; a new `subscribe_catalogs` snapshot has a subscription
  that asks (the `requests` snapshot keeps its `subscribe` line as it was);
  nothing existing moved.
- **Not events** (each a deliberate exception to the rule above):
  `test_endpoint` (a probe: it stores nothing, its result goes to the caller),
  `stage_attachment` and `discard_staged_uploads` (an upload is private to the
  composer that sent it until its turn, which is announced; nobody else can
  show it, so adding or removing an unsent upload is not announced),
  `daemon_status` and `get_session_route` (live counters that change continuously: a gauge is
  polled, an event per increment would be the cost the mandate forbids),
  `list_plugin_usage` (derived from project defaults, session selections and
  liveness, each of which has its event: `project_plugins`, `session_plugins`,
  `session_upserted`), `discover_worktrees`, `preview_marketplace`,
  `detect_imports` and `scan_import` (read-only), and the plugin store's
  garbage collection (it removes only roots nothing references; the catalog
  does not change). Everything else that mutates announces itself: projects
  (`project_upserted`/`project_removed`, including `retry_project`,
  `update_project` and imported projects), worktrees (`worktree_upserted`/
  `worktree_removed`/`worktree_status`, including attach, detach, labels and
  imported worktrees), sessions (`session_upserted` and session events,
  including rename, close/reopen, tab moves via `reorder_tabs`, settings,
  park/stop/resume), delegations, a session's plugins and commands, and the
  catalogs above.
- Import (`DetectImports`, `ScanImport`, `ApplyImport`) is additive: three new
  methods and three new `ResponseBody` variants announced by the `Welcome`
  manifest, protocol version unchanged, no store migration. The types inside
  (`fleet_core::import`) follow the wire rules below: leaf enums
  (`ImportSourceKind`, `ImportItemKind`, `ImportState`, `ImportOutcome`) fall
  back via `#[serde(other)]`, new fields are optional with `#[serde(default)]`.
  A client gates on the manifest (`Client::detect_imports` and the others fail
  locally with `Unsupported` against an older daemon).
- Conditional sends (`feature::SEND_TURN_OPTIONS`, `send_turn.options`):
  `SendTurn { session, input, if_state?, steer? }` adds optional fields (absent =
  legacy send). `fleet-client` gates both options in its common request path,
  including raw/idempotent requests, because an older daemon would ignore them.
  The live actor checks `if_state` and selects start versus steer before copying
  attachments or claiming broker notices. A cold session does the same under its
  exclusive index claim, before reopening. Accepted pending turns count as running.
  If a send parks an idle session to apply new plugins or settings, its cold
  retry checks the original idle state while that park is still current.
  A separate park does not preserve the idle state.
  `StateMismatch` (`state_mismatch`) carries optional `actual_state` on `ProtoError`
  and has no delivery side effects. `running`/`awaiting_approval` predicates require
  `steer: true`. A steer returns the existing `TurnStarted { turn }` shape with
  the active turn id; no new response variant or protocol bump. A busy plain
  send returns `Conflict` unless it qualifies for a hold. If Fleet holds it,
  the client receives `TurnHeld`.
  Unsupported delivery options/capabilities carry optional `unsupported_feature`
  (`send_turn.options` or `steer_mid_turn`) on `ProtoError`, so CLI exit 5 does
  not classify unrelated `Unsupported` errors such as an unresumable session.
  An ACP raw `/compact` preflight refusal has no `unsupported_feature`, so both
  `fleet session send --steer` and `fleet_session_steer` keep CLI exit 1; other
  unsupported steering still has `steer_mid_turn` and CLI exit 5.
  MCP steer-and-wait snapshots blocking approvals on the returned turn before
  waiting for new events, so an existing approval returns promptly.
  For a settings or plugin restart, a conditional send parks and resumes the
  session and keeps the `idle` match only across its own park.
- Scheduled sends (`feature::SCHEDULED_SENDS`, `scheduled_sends`):
  `schedule_send { session, input, options?, due_at }`,
  `list_scheduled_sends { session?, states?, page }` (soonest due first, keyset
  paged on `(due_at, id)`; a page also stops after 4 MiB of records, at least
  one, so large messages never exceed a frame; the store stops reading rows
  at that budget, so it bounds memory too), `get_scheduled_send { id }`,
  `update_scheduled_send { id, due_at?, text?, expected_revision? }` and
  `cancel_scheduled_send { id }`, answered with `ScheduledSend` or
  `ScheduledSends`. Every state change publishes `scheduled_send_upserted`
  (the whole record), matched like an event of its session. It is a new event
  variant, so it is sent only to connections that list `scheduled_sends` in
  `Hello::features` (`Understands.scheduled_sends`, as for
  `worktree_pull_request`); `fleet-client` lists it by default. `SendOptions`
  and `SessionStateKind` live in `fleet_core::model` (the store persists them)
  and are re-exported from `fleet_protocol::request`, so no path or byte
  changed. `feature::SCHEDULED_SENDS_USAGE_RESUME` adds `get_usage_resume` and
  `set_usage_resume { enabled? }` (answered `UsageResume { enabled, stored }`)
  and `created_by` `usage_limit { attempt, resets_at? }`, which an older reader
  decodes as `unknown`.
- **Build identity** (stale daemons). Every crate shares one version number,
  so a daemon left running while the binaries were rebuilt reports the same
  `version` as the new ones. `DaemonInfo.build` (in `Welcome` and
  `daemon_status`; additive, optional) is the short commit hash of the build,
  plus `-dirty` when tracked files differed. Only the binary packages (`fleetd`,
  `fleet`, `fleet-gui`) compute it, through the shared `scripts/build-id.rs`
  build script; `$FLEET_BUILD_ID` overrides it and `unknown` stands in when git
  or a checkout is missing. No library embeds a git-dependent constant, so a
  HEAD move rebuilds the entrypoints without invalidating their library graph.
  The entrypoints inject identity at runtime: `DaemonConfig.build_id` (not a
  config-file key) supplies both `DaemonInfo.build` and Canopy's User-Agent;
  `ConnectOptions.build_id` supplies the client's comparison and stays with its
  connector across reconnects. Library defaults use `unknown` and stay quiet.
  Core owns only the pure comparison. No wire shape or session/person proof
  changes: identity comparison follows authentication and never rejects a
  connection. A client compares it with its own (`Client::build_match`): a different id, or
  none at all (a daemon from before the field), means the daemon is not the
  build the client shipped with. The CLI prints a one-line warning on stderr
  from `fleet status` / `fleet daemon status` and offers `fleet daemon restart`;
  the GUI shows a persistent notice with **Restart daemon**. A restart is the
  graceful shutdown: every session that can resume is parked (it resumes on
  its next message; a turn in flight is interrupted first and noted), the
  rest are stopped with a reason (`SessionService::shutdown_all`, §3 "Session
  lifecycle"). The GUI's confirmation says exactly that. The id is read when `build.rs`
  runs, which cargo does on a commit or checkout, not on every edit, so the
  `-dirty` flag is as of the last run; `scripts/build.sh` touches the script to
  refresh it, and prints a note when it installs over a running daemon.
- **Forward compatibility.** Framing errors (bad length, unknown codec tag,
  oversize) are fatal; a payload decode error in a well-formed frame is not —
  the receiver gets a `DecodeFailure` and keeps reading. The daemon answers an
  undecodable request by id (`Unsupported` for unknown methods, else
  `InvalidRequest`); a client that cannot decode an event/delta batch skips it
  and resnapshots that subscription. Pre-`Welcome` decode failures are fatal.
  Leaf unit-like wire enums fall back via `#[serde(other)]` (`Unknown`/`Other`)
  so variants can be added anytime; data-carrying enums (`RequestBody`,
  `ResponseBody`, `EventBody`, `EventKind`, `ItemBody`, …) are **version-gated**:
  the daemon never sends variants newer than the negotiated version, and
  clients only call methods in the `Welcome` manifest. New struct fields are
  optional with `#[serde(default)]`.
- Turn outcomes (`feature::TURN_OUTCOMES`, `turn.outcomes`): `Session.last_turn`
  (an optional field; an older daemon sends none, which is not "it completed")
  and two new `ItemBody` kinds, `TurnEnd` and `Notice`. A new item kind would
  fail an older client's decode of a whole transcript page (and a long-lived
  stdio MCP server or a `fleet` binary can easily be older than the daemon it
  talks to), so it is negotiated both ways like structured questions: the
  daemon advertises it, a client lists it in `Hello::features`
  (`fleet-client` does by default), and a connection that did not gets each
  such item as a system message with the same words (`Item::downgraded`:
  `turn failed: <message>`, `turn interrupted`, `error: <message>`) on live
  events (the forwarder), `open_session` snapshots and `get_transcript` pages.
  The persisted item is never changed. An older daemon (no feature) simply
  writes none, and clients show what they always did.
- Additions made under this policy (the QoL slice): `add_project.background`
  (absent = the synchronous call every older client expects, so a script that
  adds a project and immediately creates a worktree still works; an older
  daemon ignores the field and answers when the mirror exists), `Project.state`
  and `Session.reasoning_effort` (new optional fields), `HarnessInfo.models`
  / `HarnessAgentInfo.models` (empty from an older daemon), `HarnessInfo.effort_levels` / `HarnessAgentInfo.effort_levels` (the fixed effort set a driver enforces, `HarnessDriver::effort_levels`; empty when it names none), and the methods
  `retry_project` and `update_session_settings` (a client checks the `Welcome`
  manifest and disables the control when they are missing). An older client
  that does not know `Project.state` sees a preparing project as a project;
  the daemon answers its worktree requests with `Conflict` and a reason.
  Later: `update_session_settings.permission_mode` (optional field,
  advertised as that feature; a client refuses locally without it).
  Also later: `add_project.seed_from` (optional; the daemon advertises the
  `add_project.seed_from` **feature** in the manifest, because an older daemon
  would silently ignore the field and clone from the URL),
  `PrepareStep::seeding` (a leaf enum, so older clients read it as `other`) and
  `ProjectState::Preparing.note` (optional). Later still:
  `retry_project.default_branch` (optional, gated by the manifest feature of
  the same name: a project added in the background with a branch that does not
  exist fails on it every time, and this corrects it without removing the
  project), and `ProjectState::Unknown` (`#[serde(other)]`: a state newer than
  the build reads as "not ready" instead of failing the project's decode).
- **Background work** (`Session.background`, §3) is an additive field of the session
  row, so `list_sessions`, `get_session`, `open_session` and every
  `SessionUpserted` carry it (absent while empty: a row without work encodes as it
  did before). The daemon advertises the `session.background` **feature**, since an
  older daemon sends none and a client cannot tell that from "nothing is running";
  older clients ignore the field. Unlike command sets it is **journaled** (a plain
  `SessionUpserted`): a session's set changes when a task starts or ends, a few
  times an hour, never per token or turn, a replay from a cursor must end on the
  current set, and it is at most 16 short lines. It is never stored, so a row read
  after a restart carries none.
- **Waiting delegations** (`Delegation.waiting_on`: `tree_concurrency` or
  `live_sessions`, a leaf enum with an `other` fallback) is an additive field of
  the delegation record, so `list_delegations` and every `DelegationUpserted`
  carry it while a delegation waits for admission (absent otherwise: a record
  that waits on nothing encodes as before). `list_queued_delegations` reads
  every waiting one across the daemon at once (by child id, from the broker's
  memory), for a client that shows queued delegates before they have a session
  row. The daemon advertises the `delegation.waiting_on` **feature**: an older
  daemon sends no field, which a client cannot tell from "waits on nothing",
  and lacks the method. Older clients ignore the field and never call the
  method, so nothing is gated on `Hello::features`. A record's waits change at
  most twice per admission (queued, admitted), so the field is journaled like
  the rest of the record; the place in line is not (it changes with every
  admission): tools compute it when asked.
- **Endpoint details** are additive fields: `EndpointInfo.default_for` (the
  harness families whose `[claude]`/`[codex]` default resolves to the profile)
  and `.connection` (its `[[account_proxy]]` or the stored connection `cpa`), and `EndpointTest.failure`
  (`TestFailure`, a leaf enum), `.models`, `.models_total` and
  `.proxy_version`. The daemon advertises the `endpoint.details` **feature**:
  an older daemon sends none, which a client cannot tell from "no defaults" or
  "no models".
- Deltas travel in `ServerMessage::Deltas { sub, after, items }`, never in
  journaled envelopes; `after` is the cursor the batch is consistent with.
- **Command sets** (`session_commands`; the skills and commands behind the
  composer's `/` menu, §7): `EventBody::SessionCommands` carries a session's
  full set (≤ 256 entries, `fleet_core::commands`) stamped with a daemon-wide
  increasing `rev`; clients keep the highest. It is **opt-in and per session**:
  a subscription gets it only when its filter sets `include_commands` *and*
  lists the session in `sessions` (never by project scope or "everything"), so
  a fleet of thousands of sessions does not broadcast every list to every
  subscriber; `open_session` sets both for its one session
  (`OpenSession.include_commands`; `SessionOpened.commands` carries the
  snapshot **only when it was set**, so a client that did not ask pays for no
  computation; `get_session_commands` reads it anywhere). The daemon computes a
  push only for a session some subscription watches (and at most 8 at once);
  every other session's list is built when someone asks, from the state at
  that moment. It is **not journaled**:
  `EventBus::publish_ephemeral` takes no sequence number, so a burst of
  sessions starting cannot push other events out of the ring, and it is never
  replayed (a client that missed one reads the set again). Old clients never
  set the opt-in, so the daemon never sends them the variant; the new request
  field and the new response field are optional with defaults.
- Mutating requests may carry `meta.idempotency_key` (deduped via the
  operations ledger), plus `deadline_ms` and `trace_id`. A `Timeout` response
  means the request **may have been applied** (work is never cancelled
  mid-flight): retry mutations with the idempotency key. Session admission
  waits for strictly less than `deadline_ms` and gives up when the client's
  connection is gone.
- A keyed session create binds every ledger outcome to the verified caller,
  method, and request with SHA-256. A session credential alone does not verify
  the caller. A keyed create without a verified caller returns a conflict.
  So does a replay with a missing or different binding. Fleet replays a keyed
  create receipt only for the same verified caller and matching request, and
  checks the current permission floor before a new create or launch. A session
  row alone does not prove that the effort was confirmed or the prompt was
  dispatched.
  If the ledger cannot prove the startup outcome, the retry returns a conflict
  and does not send the prompt again.
- `create_session_with_turn` uses the same create path as `create_session`.
  It also returns the initial prompt's submission result, if there was a
  prompt. `create_session_with_turn_and_subscribe` also registers a live
  subscription to the new session before it opens. The daemon sends
  `create_subscription_ready` before it forwards any events or runs create.
  The CLI reads events while it waits for the final receipt. It follows the
  accepted turn without a second send. This method does not take an idempotency
  key. If the daemon does not advertise it, the CLI creates, subscribes, and sends once.
- Bounds: in-flight requests are capped per connection and daemon-wide
  (requests outlive their connection); subscription filters list at most 256
  projects and 256 sessions (`InvalidRequest` beyond that) and are matched by
  binary search.
- Connections start with a 64 KiB pre-auth frame cap, raised after `Welcome`.
- Leases: client liveness lease (renew 15 s, TTL 60 s). Daemon idle-exit
  (`[daemon] idle_exit_after`, whole seconds in `config.toml`) is opt-in
  (default off: agents are long-lived): the daemon shuts down gracefully once it
  has had no connections, in-flight requests, live/starting sessions, or
  pending (or sending) scheduled sends for that long.
- Signals: the first SIGTERM/SIGINT/SIGHUP starts a graceful shutdown; a second
  one SIGKILLs every supervised process group synchronously and exits (130).
  A client `shutdown` request and idle-exit start the same graceful shutdown,
  which parks every resumable session, running ones included (§3 "Session
  lifecycle").
- Process teardown model (`fleet-proc`; signals fleet sends to its children).
  - Both stop paths close spawn admission before taking the child snapshot.
    Graceful stop waits for admitted launches and reaping. Emergency stop
    waits up to 50 ms for launches. A late registration kills its own tree.
  - Invariants: no signal after the reap. A group signal goes only to the
    group of an owned, unreaped leader whose group id equals its pid, checked
    under the child's gate lock right before the signal. A single-pid signal
    goes only to an owned, unreaped child, through the gate or its own
    `std::process::Child` handle. No signal from a saved record, `ps`,
    `pgrep` or a name. One check refuses every pid that is not greater than 1
    or not a positive `pid_t`. Only fleet reaps its children: before the
    first spawn `fleet-proc` installs a `SIGCHLD` handler (`fleetd` too, at
    start), because an inherited `SIGCHLD` = `SIG_IGN` makes Linux and macOS
    reap exited children by themselves (a handler clears that; `SA_NOCLDWAIT`
    does not survive `exec`); if it cannot, the spawn is refused and `fleetd`
    does not start.
  - The gate (one per child) holds the pid until it closes. Every signal
    (the shutdown ladder, `kill_tree`, a dropped `Child`, `kill_all_now`,
    the reaper's sweep) takes its lock and needs it open, then looks at the
    child with `waitid(WEXITED | WNOHANG | WNOWAIT)`: running or an unreaped
    zombie may be signalled; `ECHILD` (reaped by another path) closes the
    gate unsignalled; any other error sends nothing. Then the group check
    (`getpgid`; for a macOS zombie one `proc_pidinfo(PROC_PIDTBSDINFO)` with
    a nonzero `arg`, an O(1) pid-hash lookup in XNU) picks the group, or
    only the child if it left its group.
  - The reap path (the kqueue reaper thread on macOS; elsewhere fleet's own
    `std` child, which tokio never sees, watched through its only `pidfd` on
    Linux or `SIGCHLD` plus `waitid(WNOHANG | WNOWAIT)`) acts only on a
    confirmed exit: it SIGKILLs the group while the zombie leader still holds
    the group id, closes the gate, then reaps. `ECHILD` closes without a
    signal; any other error keeps the gate open, is logged and is looked at
    again. A dropped leader (runtime teardown) kills its group through the
    gate, closes it, kills the leader through its own handle and reaps it (a
    thread, or inline when no thread starts).
  - A raw kill through a child's own `std::process::Child` handle (runtime
    teardown, or the kqueue last resort) happens only when the gate, right
    before it closed, still saw the child as ours (running or an unreaped
    zombie). After `ECHILD` or an unknown state there is no handle kill.
  - The kqueue reaper settles each child by its entry id (the event's
    `udata` carries it), never by pid alone, so a late event or hand-off
    cannot act on a later child that reuses the pid (an entry is taken only
    after its id matches). An unknown wait error, or no thread to wait on,
    keeps the entry and its open gate (no signal, no reap, never a blocking
    wait on a spawn worker): the event loop, which wakes at least once a
    second, retries it without blocking until it settles, and after a kqueue
    failure it stays on as that retry loop. The teardown kill reads the
    child's state once, for both the gate's signal and the handle-kill
    decision.
  - Not signalled: a member that left the group (`setsid`/`setpgid`) or that
    a fork raced past the exit sweep. The restart sweep does not see such a
    member either (it reads only the recorded group); the caller limit below
    lasts only while a recorded process may be alive.
  - The supervisor samples and records a child's identity while its gate
    is open. Deregistration removes the record that matches its token.
    A child that is already reaped gets no record.
  - The restart's orphan sweep (`children.json`) signals nothing. It reads
    each record (identity: pid and start time) and finds it a survivor (the
    leader, or a member of its group that started no earlier, read with the
    same pid and start time in both passes and read as not a zombie), proven
    gone (absent, a zombie, or the pid now names another
    process, or is now this daemon's own pid, and a second listing of its
    group shows only the (pid, start time) pairs of the first), or unknown
    (an unreadable leader or member, or a state that cannot be read, a
    failed group listing, a leader or member that joined, or whose pid named
    another process, during the check, a record that names
    this daemon's own process group, or no start time unless the leader is
    absent and its group passes the same two-pass check). On Linux a zombie main thread proves an
    exit only with one thread left. A registry that cannot be read or parsed,
    or lacks its record list, is unknown as a whole and is never written
    over. Survivors and unknown records stay in `children.json`; a check
    scans a copy, so writers keep the last complete set, and writes the file
    only when the set changed. The Codex quarantine waits for the survivors'
    running processes (it treats a zombie as gone) and refuses thread loads
    while an app-server record is unknown or the registry is damaged. A child
    of a crashed daemon gets the EOF of the stdin its daemon held, and every
    agent fleet runs exits on it.
- Callers while an earlier run's processes may be alive (the owner's design
  B, "limit outside callers until leftovers are gone").
  - Predicate: while any recorded earlier-run process may be alive (a
    survivor, an unknown record, or an unreadable registry), no caller
    outside fleetd's own process tree and session is the person. Right after
    classification, a connection that would be `Outside` or `SharedSession`
    (the only classes that can become the person) is `Uncertain` instead;
    agents (`Agent`, found by the parent walk or by this daemon's own
    session) and the daemon itself keep their class. One flag
    (`Kernel::leftovers_may_be_alive`), one pure predicate
    (`peer::limit_for_earlier_run`).
  - Lifting it: `fleetd` looks again every 10 seconds, read only (no signal,
    not even a signal-0 probe), at the records it kept, and lifts the limit
    when every recorded identity is proven gone (a pid that now names
    another process is gone for its record). A damaged registry lifts only
    when the person removes `run/children.json` by hand and fleetd restarts.
    A connection is placed once, when it connects: one made during the limit
    stays unverified until it reconnects (each CLI command does).
  - What the person sees: `fleet daemon status` (and `--json`:
    `outside_callers_limited`, `earlier_children` with `reason` `survivor`
    or `unknown` and `why`, `earlier_children_total`,
    `earlier_registry_problem`) lists each leftover: a survivor (pid and
    start time confirmed in both passes of the last check) by the pid of the
    process that runs now and its own start second (as `ps -o lstart=` shows
    it, in the CLI's time zone), as `still running`; anything else as `cannot be confirmed`,
    never as something to stop by its pid. A person-only action refused
    because of the limit carries the cause and the same recovery (one
    function, `fleet_protocol::leftover_recovery`, with the daemon's pid and
    its resolved home): (1) for each `still running` row, check that `ps -o
    lstart=,command= -p <pid>` shows exactly the start time and the program
    that the row shows, then stop it yourself; never stop a row that
    cannot be confirmed. The limit lifts by itself within about 10 seconds
    once every row is gone. Only if a row that cannot be confirmed, or a
    damaged registry, remains: (2) send SIGTERM once to fleetd's own pid:
    `kill -TERM <fleetd pid>` (`fleet daemon stop` is refused during the
    limit); (3) wait until that fleetd process has exited (`ps -p <fleetd
    pid>` lists nothing): fleetd closes its socket before it writes the
    registry, so `fleet daemon status` saying it is not running is too
    early; (4) only then remove `<home>/run/children.json` (the text names
    the resolved path). Removing it does not prove that the leftovers are
    gone, so do it only after step 1; (5) run `fleet --home <home> daemon
    start`, with the same home (the text names it, quoted for the shell).
    Connections opened during the limit must reconnect after it lifts. fleet
    starts fleetd on demand as a detached process; it is not a system
    service, and `fleet daemon stop` and `restart` stay person-only, so they
    are refused during the limit. An agent reports the leftovers to its
    person or lead and stops nothing. fleet never signals a saved pid. No
    recheck re-reads the registry file: removing it only clears what the
    next start reads.
  - Outside this model (an open follow-up): `holders::sweep`.
  - Kept from the caller checks: the parent walk and the daemon-session test
    that keep agents agents; the shared-session record of earlier terminal
    sessions, now dropped only on proof that its leader is gone; and the
    read-only liveness of a session leader (it exists and is readably not a
    zombie; on macOS one per-pid `proc_pidinfo(PROC_PIDT_SHORTBSDINFO)`, no
    same-user check, zombies included).
- `resume_session { id, scope }` (additive, manifest-gated; answered with
  `Resumed { session, resumed[], refused[], model_held[] }`) brings a stopped
  session back (idle) and reopens its stopped descendants as parked; a client checks the
  `Welcome` manifest and a daemon from before the method answers
  `Unsupported`. The optional `model_held` list names descendants that still
  need a model choice. The named session carries its hold on its row. A send
  to a stopped session that can resume now succeeds where an older daemon
  answered `Conflict`.
- `fork_session { id }` (additive, manifest-gated by feature `session.fork`;
  answered with `Session`, the new row) forks a settled top-level session
  (§3 "Session lifecycle", *Fork*). It is announced like a create
  (`session_upserted` for the new row, then for the move beside the source).
  A client offers it only when the feature is advertised; a daemon from
  before the method answers `Unsupported`.
- `compact_session { id, instructions?, confirm?, observe? }` (additive,
  manifest-gated by `session.compact`) compacts a top-level session in place
  (§3 "Session lifecycle", *Compact*). Turn-based harnesses reply with
  `CompactStarted { turn, queued, own_session? }`. Codex requires the daemon
  and the caller to negotiate `session.compact.thread` before dispatch. It
  replies with `CompactThread { session, operation, status, observed,
  observation?, warning }`; `observe` defaults to false and is only used by
  Codex. Without negotiation, Codex returns a decodable `Unsupported` before
  installing the marker or submitting compaction. `Notice` gains the optional
  `compaction` field under the base `session.compact`
  feature; it is left off the wire when absent, so a notice without it is
  unchanged. A client offers compacting only when the feature is
  advertised; a daemon from before the method answers `Unsupported`.
- `update_worktree { id, label: Change<String> }` (additive, manifest-gated;
  answered with `Worktree`) sets, clears (`null`, or text that is empty after
  trimming) or leaves (absent) a worktree's label. The daemon trims and
  validates (`InvalidRequest` for more than 120 characters or a control
  character; `Conflict` while the worktree is being created or removed),
  writes the row, then the index, then publishes `worktree_upserted`, which
  carries the new optional `Worktree.label` field (absent when none, so an
  unlabelled row encodes as before); setting what is already there is a quiet
  no-op. A client checks the `Welcome` manifest first (`Client::update_worktree`
  answers `Unsupported` locally against an older daemon, and the GUI says the
  daemon is older). An older client ignores the field. The snapshots changed by
  one new request line and one manifest entry; nothing existing moved.
- **Pins** (`feature::PINS`, `pins`; §3 "Pins"). Additive, no new method and
  no new event: `update_session.pinned` and `update_worktree.pinned`
  (`Option<bool>`, absent = keep) pin and unpin; `SessionFilter.pinned` and
  `list_worktrees.pinned` (`bool`) list only pinned rows; the existing
  `session_upserted` / `worktree_upserted` carry the change. Setting the
  current value is a quiet no-op (no write, no event), so a retry is safe.
  The worktree pin follows the label's write rules (per-worktree lock, store,
  index, event; `Conflict` while created or removed); the session pin goes
  through the session's row patch (the tab-edit wait rule). Both filters run
  in SQL before the page limit, through the partial indexes
  `sessions_pinned` and `worktrees_pinned` (migration 0032), so unpinned rows
  never take page slots. An older daemon ignores the fields (an `update_*`
  then succeeds and changes nothing; a filter lists everything), so a client
  checks the feature first: `Client::require_pins` refuses locally with
  `Unsupported` ("pinning is not supported by this daemon") and nothing is
  sent. `Session.pinned` and `Worktree.pinned` go to every client; an older
  client ignores them.
- **Worktree groups** (`feature::WORKTREE_GROUPS`, `worktree.groups`; §3
  "Worktree group"). Additive and negotiated both ways:
  - *Methods* (in the `Welcome` manifest; a client refuses each locally with
    `Unsupported` against a daemon without them):
    `list_worktree_groups { project }` → `WorktreeGroups` (nav order, each
    with its worktree count; at most 100, so unpaged, and an all-project
    view lists project by project); `set_worktree_group { worktree, group,
    position? }` → `Worktree` (`group` is required on the wire: an id, a
    label, or `null` to ungroup; `position` places it next to an anchor in
    the same transaction); `update_worktree_group { project, group, label?,
    color?, retain? }` → `WorktreeGroup`; `remove_worktree_group { project,
    group, ungroup? }` → `Ok`; `move_worktree_group { group, anchor, place }`
    → `Ok`, where `anchor` is a `TopBlock` (`{"group": id}` or
    `{"worktree": id}`).
  - *`create_worktree.group`* (optional). An older daemon would ignore it and
    create an ungrouped worktree, so `fleet-client` refuses a create that
    carries a group, typed or raw, unless the feature is advertised.
  - *Events* `worktree_group_upserted` (the group) and
    `worktree_group_removed { id, project }` are filtered under the worktrees
    topic and by project, and sent only to connections that listed the
    feature in `Hello::features` (an older client cannot decode a new
    variant), like `scheduled_send_upserted`. One change publishes the group
    upsert, then each changed worktree's `worktree_upserted`, then the group
    removal.
  - *Field* `Worktree.group` is sent to everyone and ignored by older
    clients; an ungrouped row encodes as before.
  - *Retries.* Assigning a worktree its current group (no position),
    ungrouping one in none, and an update to identical settings are quiet
    no-ops; renaming an unknown label and removing an unknown group are
    `NotFound`, so a retried rename never creates a group. `set_worktree_group`
    is `Conflict` while the worktree is being created or removed, like
    `update_worktree`.
  - *Lifecycle.* An operational checkout failure or interrupted-create
    recovery clears the failed worktree's membership in the same store batch
    as its `Failed` state. A failed removal keeps membership because the
    original checkout remains.
  - The snapshots grew by five request lines (with ids after every earlier
    one), two response and two event lines, and the manifest's appended
    names; nothing existing moved.
- **Worktree creation provenance** (`Worktree.created_by`, §3) is an additive
  field of the worktree row: every answer or event that carries a `Worktree`
  (including the full `worktree_upserted`) carries it, and it is sent to every
  client; an older client ignores it. The daemon advertises the
  `worktree.created_by` **feature**, which tells a client what an absent field
  cannot: with the feature, an absent `created_by` is a row from before creation
  was recorded (unknown); without it, the daemon records no creation at all, so
  every row is absent and a client should say the daemon does not record it
  rather than that the row is old. Nothing is gated on `Hello::features`, as with
  `worktree.diff_stats`; no request or method changed.
- `move_project { project, anchor, place }`, `move_worktree { worktree,
  anchor, place }` and `move_session { session, anchor, place }` (`place`:
  `before` | `after`; additive, answered with `Ok`, gated by the
  `reorder` manifest feature) move a row next to a sibling (§3 "Order").
  Every changed row is announced with its existing upsert event
  (`project_upserted`, `worktree_upserted`, `session_upserted`), which now
  carries the optional `rank` of projects and worktrees (absent until moved,
  so an unmoved row encodes as before; an older client ignores it and keeps
  creation order). A move to where the row already is publishes nothing.
  `list_projects`, `list_worktrees` and parent-filtered `list_sessions` page
  in that order with keyset cursors on `(key, id)`. A cursor keeps the key
  its row had when the page was cut (the all-worktrees cursor keeps its
  project's too), so a row moved between pages can come again at its new
  place but does not make the listing skip another. A rebalance between pages
  re-keys a whole sibling group and can move rows across a cursor; it is
  rare, and a client that follows the upsert events still sees every row.
- Attachments (§3) are additive: `TurnInput.attachments` (optional, absent
  when empty), `ContentBlock::Resource.attachment` (optional; an older client
  shows the resource's URI), `Capabilities.attachments` / `.image_input`, the
  method `stage_attachment` (answered with `AttachmentStaged{path,
  attachment}`; `data` is MessagePack `bin`) and the **feature**
  `turn.attachments`. An older daemon would ignore the field and send the
  text alone, so `Client::send_turn` / `steer` refuse input with attachments
  locally (`Unsupported`) unless the daemon advertises the feature. The
  snapshots changed by one request line, one response line, one manifest
  method and feature, and two new capability keys; nothing existing moved.
- Claude setting sources (§7) are additive: the methods
  `get_claude_setting_sources` and `set_claude_setting_sources { sources:
  Option<SettingSources> }` (`null`/absent forgets the stored choice), both answered
  with `ClaudeSettingSources { sources, origin, config? }`, and the **feature**
  `claude.setting_sources`, which is what a client gates its control on (an older
  daemon reads `config.toml` at start and cannot change it). `SettingSources` is one
  boolean per source, each absent when off, so a source added later reads as off;
  `SettingSourcesOrigin` (`stored`, `config`, `default`) falls back to `unknown`.
  A change is announced as `catalog_changed` with kind `claude_setting_sources`
  (above; this slice first shipped without an event, which the "every change is an
  event" rule later replaced). The snapshots changed by two request lines, one
  response line, two manifest methods and one feature; nothing existing moved.
- Agent limits (§9 "Limits") are additive: the methods `get_limits` and
  `set_limits { changes: [{key, value?}] }` (`null`/absent value forgets the
  stored one), both answered with `Limits(LimitsInfo { limits: [LimitInfo] })`,
  the **feature** `daemon.limits` (what a client gates its editor on: an older
  daemon reads `config.toml` at start and cannot change it), and the catalog kind
  `limits`. A limit is named by its `config.toml` key, as a string rather than an
  enum, so a newer daemon's limit reaches an older client as an entry it can skip
  (`LimitInfo::known_key` is `None`) and a newer client's change reaches an older
  daemon as a refusal naming it; `LimitUnit`, `LimitApplies` and `LimitOrigin`
  fall back to `unknown`. Each entry carries its bounds, default and unit, so a
  client never needs a table of its own to validate or show one. The snapshots
  changed by two request lines, one response line, two manifest methods and one
  feature; nothing existing moved.
- **Managed MCP servers** (§10a) add requests `list_mcp_servers`,
  `get_mcp_server`, `put_mcp_server`, `remove_mcp_server`,
  `set_mcp_server_secret` and `clear_mcp_server_secret`, catalog kind
  `Catalog::McpServers` and manifest feature `mcp_servers.catalog`. Clients
  gate the catalog methods on older daemons. Catalog records carry secret-slot
  markers only; secret values travel only in the set request and never in a
  catalog response or event.
- **Managed MCP selection** (§10a) adds defaulted `PluginSelection.mcp_servers`,
  `PluginPatch.enable_mcp` / `disable_mcp`, and the optional
  `CreateSession.mcp_servers` override (absent uses project defaults,
  independently of `CreateSession.plugins`). `SetSessionPlugins` and
  `SetProjectPlugins` accept an optional `mcp_servers`; absent preserves the
  stored list for older and plugin-only writers, present replaces it.
  `list_mcp_server_usage` returns project defaults and bounded session usage
  for removal. The manifest feature is `mcp_servers.selection`.
- **Managed MCP OAuth** (§10a) adds `start_mcp_sign_in`, `wait_mcp_sign_in`,
  `finish_mcp_sign_in`, `cancel_mcp_sign_in` and `mcp_sign_out`, plus public
  `McpServerEntry.auth_state`; the manifest feature is `mcp_servers.oauth`.
  `wait_mcp_sign_in` is a long poll bounded by the attempt's ten-minute expiry,
  not the ordinary client request timeout. The entry carries only auth state,
  never tokens. `fleet-client` gates these requests on the feature.
- **Structured questions** (`approval.questions`, §3 "Questions") change what
  the daemon *sends*, so the opt-in is the client's, made once per connection:
  `Hello.features` (new, optional, left off the wire when empty, so an older
  daemon ignores it and an older client's Hello encodes as before) lists the
  features the client understands, and the daemon advertises the same name in
  the manifest. A connection that does not list it never sees the new shapes:
  the subscription forwarder downgrades each `ApprovalRequested` with a
  `questions` subject to the `question` subject (the questions as readable
  text; a lone single-select question offers its choices as `choice:N`
  options, which an older client already renders as buttons) and each
  `ApprovalResolved` with `answers` to `answered` text
  (`EventBody::downgraded_for_questions`, checked per event, allocating only
  for the events it changes), and the pending approvals of `SessionOpened` and
  `SessionDetail` are downgraded the same way. What such a client sends back
  is turned into answers by the daemon. A per-connection flag rather than a
  subscription filter field (like `include_catalogs`): the same request
  reaches a client through three paths (events, `open_session`,
  `get_session_detail`), and a client either decodes the shapes or does not.
  `fleet-client` announces it by default (`ConnectOptions::features`) and
  refuses `Decision::Answers` locally (`Unsupported`) against a daemon that
  does not advertise it. The snapshots changed by one manifest feature; a new
  `questions` snapshot holds the Hello, both deliveries, the answers, the
  request and the downgraded forms; nothing existing moved.
- **Proposed plans** (`approval.plan`, §3 "Proposed plans") take the same
  path: the client lists the feature in `Hello.features`, the daemon
  advertises it, and a connection that does not list it gets each
  `ApprovalRequested` with a `plan` subject as a `question` subject whose
  prompt is "Implement this plan?" and the plan, with the same options, in
  events, `SessionOpened` and `SessionDetail` alike. The decisions are shapes
  every client decodes (`selected`, `answered`, `cancelled`), so nothing else
  is downgraded. The per-connection flag became `ApprovalShapes { questions,
  plans }` (`Hello::approval_shapes`, `EventBody::downgraded_for`,
  `downgrade_approvals`), so a client with questions but not plans still gets
  plans downgraded. `ItemBody::Plan.markdown` and `explanation` are additive
  (left off the wire when absent; an older client ignores them). `fleet-client` lists both features
  by default. `Session.pending_plan` and `Session.mode_before_plan` are
  additive too (absent when empty, stored inside the row's data, no store
  migration). The snapshots changed by one manifest feature; a new `plans`
  snapshot holds the Hello, the request, its resolution, a keep-planning
  answer, the plan item and the downgraded request; nothing existing moved.
- **Canopy cloud account** (§10b) adds `get_canopy_account`,
  `refresh_canopy_account`, `start_canopy_sign_in`, `wait_canopy_sign_in`,
  `finish_canopy_sign_in`,
  `cancel_canopy_sign_in` and `canopy_sign_out`. They are new, so they are
  listed in the manifest and need no feature constant: a client calls them
  only when the `Welcome` manifest lists them, and gets `Unsupported` locally
  otherwise. Their answers are `CanopyAccount`, `CanopySignInStarted`,
  `CanopySignInResult` and `CanopySignedOut` (`fleet_core::canopy`).
  `catalog_changed` gains kind `canopy` (`Catalog::Canopy`), an invalidation
  published when the account changes: sign-in, sign-out, and a key marked
  expired or cleared. It is journaled and opt-in like the other catalogs.
  The Phase 01 fix-forward adds an optional `cleanup` to `signed_in`,
  `exchange_failed`, `storage_unavailable` and `storage_failed`
  (`CanopyKeyCleanup`: `revoked`, the error category, `key_name` and
  `unrevoked_key_ids`), absent when nothing was revoked, and optional params
  `{force}` to `canopy_sign_out`. An older client's `canopy_sign_out` carries no
  params, and the request now encodes `"params":null`, which an older daemon
  reads as no params. Existing answers are unchanged.
  Phase 09 adds `set_canopy_telemetry { turn_signal }` and Phase 10b
  `set_canopy_ingest { ingest }`, both answered with `CanopyAccount` and
  manifest-gated. `CanopyTelemetry` gains the optional `ingest` (absent means
  the default, off). `daemon_status.counters` gains `canopy.signals_*` and
  `canopy.ingest_*` (§12), omitted at zero.
- `$FLEET_HOME` and every directory the daemon creates under it are mode 0700.
  On Windows, strict mode for Fleet-managed private directories and files
  requires the current `TokenUser` owner and a protected owner-only DACL;
  non-strict mode for user-created external secret files permits an elevated
  `TokenOwner` while rejecting any extra writer or access outside the owner,
  `SYSTEM`, and `Administrators`. Strict mode for Windows private regular
  files also requires a single hard link (`links == 1`). Tightening an
  existing owned directory updates only that directory's DACL via
  `SetKernelObjectSecurity` without rewriting pre-existing descendants, so
  callers verify any pre-existing child before trusting it. New private
  directories keep a metadata-only handle open across the handoff to the
  shared reopen and recheck `StableFileId` by parent and name. Atomic file
  publication uses `StagedPrivateFile`. Creation verifies strict private
  `dir`, opens an async `SHARE_NONE` handle, and holds an `RWH` oplock across
  the `O:{sid}D:P(A;;FR;;;OW)` DACL transition. Publication verifies the
  staged file and strict private `dst`, flushes unsynced data, probes and
  pins any replacement target, then rechecks the staged file, `dst`, and
  replacement target identity before setting `O:{sid}D:P(A;;FA;;;{sid})`
  under an `RWH` oplock while holding `SHARE_NONE`, re-verifying the staged
  handle, dropping the target handle, and renaming into `dst`. Flushing runs
  before the target probe.
  Starting when `O:{sid}D:P(A;;FA;;;{sid})` is set (for attribute-only opens
  that do not break an oplock) and between oplock release and rename, only the
  same user or a principal with backup/restore or take-ownership privilege can
  open the owner-only staged file for `WRITE_DAC`, `WRITE_OWNER`,
  `FILE_WRITE_EA`, or `FILE_WRITE_ATTRIBUTES`, matching their published-file
  access with no access to other principals. NTFS has no
  handle-bound replace-by-name call and a delete-blocking target hold rejects
  a replacing rename; between `StableFileId` recheck and replacing rename in
  `dst`, only the same user or a privileged principal can swap the target,
  matching their access on `dst`. On an oplock reap timeout or wait error, one
  `OplockState` stays allocated; pending kernel I/O can still write to its
  `OVERLAPPED` buffer on later completion. The private create and publish
  helpers reject caller names starting with `.fleet-stage-` or `.fleet-move-`
  case-insensitively, and private moves reject those prefixes on destination
  names. Private moves
  (`move_private_dir_into`, `move_private_file_into`) verify strict private
  `src_parent` and `dst`, verify `src` owner before locking `src` with
  `O:{sid}D:P(A;;FR;;;OW)` (async `SHARE_NONE` + `RWH` oplock for files,
  `SHARE_NO_DELETE` for dirs), verify staging and `dst` handles and re-verify
  `dst` after publish rename, and on post-stage failure verify `src_parent`,
  rename `src` back under its original name, re-verify `src_parent`, and
  restore the original DACL. On incomplete move rollback, the entry stays at
  `.fleet-move-*`, the destination name, or its original name with the
  owner-read descriptor; the error reports the leaf name and `StableFileId`
  when available, or `id=unavailable` when identity lookup fails or has not
  run.
  Callers reopen without following links and verify again after a move. No
  daemon code calls `StagedPrivateFile` or private move helpers: the daemon
  private writer and the token write do not use them.

## 5. Persistence (`fleet-store`)

One SQLite database `$FLEET_HOME/fleet.db`, WAL mode, `synchronous=NORMAL`.

- **Single writer thread** owns the write connection; services submit write
  commands over a bounded channel; the writer **group-commits** (one
  transaction per batch, flush on ≤ 5 ms or N ops) and acks via oneshot.
  Readers use a small pool of read-only connections. Payloads are encoded and
  compressed on the *caller's* thread (`WriteCmd::prepare`), so the writer only
  runs SQL; an item upsert is an `UPDATE` by key first and an `INSERT` only for
  a new item (streaming rewrites an item ~10x for each time it is inserted).
  The writer owns the background checkpointer's thread handle. Both explicit
  close and last-handle drop drain writes, join the checkpointer, then run the
  final `TRUNCATE` checkpoint. Signaling stop alone cannot prevent an in-flight
  pass from holding SQLite's checkpoint lock and making `TRUNCATE` return busy.
- **The WAL is kept small, and what the checkpointer costs the writer is
  bounded.** The writer never checkpoints (`wal_autocheckpoint=0`); a background
  thread runs `wal_checkpoint(PASSIVE)` every 250 ms while there is log to move
  (every second once a pass found it idle) and, when the log exceeds
  `wal_restart_pages` (4,096 frames, 16 MiB), follows the pass at once with a
  `RESTART`, so the log starts over and its file is reused instead of growing to
  hundreds of MB under sustained writes. A `RESTART` takes SQLite's write lock
  and waits for readers *while holding it*, so it does stall the writer: for its
  wait (20 ms) and then until the writer's own busy handler retries (SQLite's
  fixed schedule, 1, 3, 8, 18, 33, 53, 78 ms...); measured with a reader pinned
  for 8 s, a 20 ms wait stalled the writer 22-27 ms and a 50 ms wait 62-76 ms
  (the default busy handler on the checkpoint connection: up to 50 and 105 ms,
  which is why the checkpointer has its own, polling every millisecond against
  a deadline measured from the start of the call). Readers that block a
  `RESTART` are met with a back-off (no `RESTART` for 0, 1, 3, 7, 15, then 16
  passes; a completed one resets it), and only after three blocked in a row, and
  only for a log four times over target (64 MiB), does one wait 1 s to let
  overlapping readers drain (so the log's growth stays bounded). That wait is
  never more than half the writer's busy timeout, so the writer's `BEGIN
  IMMEDIATE` cannot time out because of the checkpointer, and it is followed by
  the same back-off if the readers outlast it. A `RESTART` that comes back busy
  because the *writer* held the lock (SQLite downgrades it to `PASSIVE` and
  reports busy) is told apart from a reader block and counts for nothing. If a
  `BEGIN IMMEDIATE` still times out (another process holding the write lock for
  a whole busy timeout), the writer tries it twice more before failing the
  batch, so a fire-and-forget item write is not dropped by a lock that is merely
  busy; one that stays held for three busy timeouts (15 s) still loses its
  batch's unacknowledged writes (logged). The file is extended to 32 MiB when
  the store opens, under the write lock and never shrinking it. The extension
  is sparse where the filesystem allows: no blocks are allocated up front and
  a write into the hole allocates as before (it takes file growth off the append
  path; a benefit inside the daemon was not shown, `docs/perf/scale.md`), and
  where it does not (HFS+, exFAT) the whole size is allocated at every open
  and the pre-size fails, logged at debug, on a volume too small to hold it
  (the full-disk drill's 8 MB image is such a volume). Durability is unchanged:
  `synchronous=NORMAL`, a commit survives a process kill, the checkpointer syncs
  before it copies. Measurements: `docs/perf/scale.md`, "Store writer".
- Tables: `projects`, `worktrees`, `sessions`, `turns`, `items` (upsert by
  `(session_id,item_id)`; JSON or msgpack blob + small indexed columns),
  `delegations`, `operations` (ledger of accepted work with idempotency key +
  outcome), `endpoint_profiles`, `plugin_roots`, `kv`. Daemon settings a client
  chooses live in `kv` (JSON), never in `config.toml`: the learned model lists
  (`models.<family>[.<agent>]`) and the Claude setting sources
  (`claude.setting_sources`, read once at boot, written and awaited before
  `set_claude_setting_sources` answers, deleted by a reset), and the stored agent
  limits (`limits`: one JSON object, limit name to number, read once at boot,
  rewritten and awaited before `set_limits` answers, deleted when the last stored
  value is forgotten; names this build does not know are kept as they are).
- Deltas are never persisted; only final item upserts.
- Large tool outputs: truncated inline preview + content-addressed blob file
  under `$FLEET_HOME/blobs/<sha256>`. Blobs are written durably (unique temp
  file, `fsync`, rename, directory `fsync`) and the item row records the
  digest in an indexed column, so a **collector** (`Limits::blob_gc_interval`,
  hourly; `blob_gc_min_age`, 1 h) removes blobs no item points at — the
  superseded versions of a streaming tool call's output, and those of deleted
  sessions — plus stale temp files. It never removes a blob younger than the
  minimum age (rewriting existing content refreshes it) or older than its own
  first run on the schema (rows written before the column existed are not
  tracked).
- Turn outcomes need no migration: `turns.outcome` already held the outcome of
  every turn (JSON, failure message included) and is what recovery reads;
  `sessions.data` is the row's JSON, so `last_turn` is a new key with a serde
  default; the turn-end and notice items are ordinary `items` rows (the codec
  encodes any `ItemBody`). Until this change nothing but crash recovery read
  `turns`, and nothing wrote the outcome anywhere a reader could find it.
- Migrations: embedded, versioned (`PRAGMA user_version`), forward-only, with
  a consistent pre-migration snapshot including committed WAL pages. SQLite’s
  online backup API avoids VACUUM’s table/index rebuild; measurements are in
  `docs/perf/startup-backup.md`. Logs announce database bytes and from/to
  versions before copying, then duration on completion. A failed backup aborts
  migration; no schema step is added by backup-registry changes.
  Store paths canonicalize the parent while leaving the database leaf unresolved.
  Symlinked database leaves and existing files with multiple hard links are
  refused before SQLite configuration, migration or backup. Parent-directory
  aliases share the same initialization-lock and sidecar paths. Moving or restoring
  a database requires stopping all owners first; there is no lifetime lease that
  makes active relocation safe. Restore a consistent snapshot only after all
  owners stop, preserving or removing the old database’s WAL/SHM before replacing
  the main file. SQLite cannot reliably identify an unrelated leftover WAL as a
  restore error. A hardlinked snapshot must first be copied to a single-link file.
- An older daemon refuses to open a store with a newer schema. The store does
  not support an in-place downgrade. To return to an older daemon, restore a
  compatible backup. Restoring it may discard all writes after the backup.
  Do not change the store's schema version to bypass the check.
  A database backup does not restore the staged-upload folder, so a downgrade can leave staged files that the older build counts against its limit. Before the person switches to an older build that lacks `discard_staged_uploads`, they run `fleet session discard-staged-uploads <session>` while a daemon that supports the request still runs.
- Backup ownership uses a trusted private namespace, `<db>.fleet-backup-state/`,
  verified as owned by the current user with mode 0700. On macOS, extended ACLs
  are also refused when validating private directories/files: their grants can
  exceed mode bits. The namespace is checked at startup; individual snapshot
  files are checked when accessed for copy/cleanup validation.
  One isolated, read-only `acl_get_fd_np`/`acl_free` FFI wrapper inspects the pinned
  descriptor and releases every returned ACL; it does not register a SQLite VFS.
  Parent and namespace directory descriptors are pinned; an exclusive lock on the namespace descriptor
  serializes its mutable operations even if an operator replaces the shared-parent
  initialization-lock path. Managed file operations use names relative to those
  descriptors and refuse mutation on failed ownership, permission,
  identity or capability checks. This defends shared-path, operator and
  cooperative races, ancestor replacement and accidental inode reuse.
  **Deliberate same-UID tampering inside the private namespace is outside the
  contract.** Mode 0700 cannot exclude that actor, and checking a leaf followed
  by unlink is not an atomic inode-conditional deletion.
  SQLite opens the controlled stage with NOFOLLOW; identity checks before and
  after opening precede destination pragmas/copy, with further validation after
  copying. No custom SQLite VFS or unsafe registration is required by this trust
  boundary.
  The namespace binding includes its directory generation. Every private file
  eligible for managed replacement or cleanup carries a durable generation xattr.
  The generation, name and stable entry ID are the durable identity across restarts,
  copies and remounts. Device/inode checks apply within the current session against
  pinned descriptors and to fresh live-file exclusion; persisted device/inode
  values are not deletion authority after relocation. A generation is ownership
  evidence, not authentication against the same UID. It is written and synced
  before large-copy registration. Missing,
  malformed or different generations never fall back to device/inode alone and
  never grant permission to stamp or adopt a foreign file. Live DB/WAL/SHM
  exclusions compare device/inode independently of generation, including a tagged
  registered snapshot restored by rename. Initial live identities remain protected
  throughout initialization, with fresh identities checked before each deletion.
- The private format-2 registry records publication phases, generations, snapshot
  provenance and frozen retention plans. The shared-parent
  `<db>.fleet-backups.json` becomes an immutable namespace binding. Upgrading a
  valid format-1 registry is deferred until the first actual backup copy; a
  read-only open does not upgrade it or require new filesystem capabilities.
  The upgrade first archives its exact bytes as `legacy-v1.json` in
  the private namespace and durably initializes new state, then appends the
  format-2 binding through the held, validated original descriptor. It never
  renames over a shared-parent registry leaf. Legacy snapshots and unregistered
  files remain unmanaged and untouched; device/inode-only records are not
  upgraded into deletion authority.
  A PR123-era parser rejects the appended binding as trailing data, so downgrades
  fail closed rather than silently managing new state. Unknown formats, corrupt
  metadata refuse maintenance and required migrations, with an error naming the
  path, operation, reason and safe recovery guidance. A validated current-schema
  database instead serves with a warning and backup maintenance disabled for that
  open. It does not repair or delete unverifiable state. A required migration,
  including a fresh empty database, also checks any existing unbound namespace
  beside an absent, empty or valid legacy root, and refuses unknown or unsafe
  contents. Restore with a compatible
  build; stop all owners before inspecting or preserving state. Never discard an
  ownership record as permission to delete its files.
  If a restore stripped generation xattrs, current-schema service remains
  available but migration refuses that unverifiable namespace. A person can
  restore the matching metadata pair with its xattrs intact. Alternatively, stop
  every owner, preserve the binding and entire namespace together in a separate
  private archive, and leave both active names vacant. The next required copy
  creates fresh ownership state; the archived snapshots stay unmanaged and are
  never adopted or deleted. This does not restamp or repair their lost authority.
  Mutable metadata and staging use fixed no-replace slots (`registry.next` and
  `stage`) inside the namespace; interrupted pre-registration work cannot grow an
  unbounded set of random temporary files. Under the directory flock, recovery
  reclaims a private, single-link, non-live unpublished `registry.next`, and an
  empty unregistered `stage`; registered stages follow their durable records.
  Nonempty unregistered stages, unsafe reserved-slot types/modes/ACLs and live
  aliases are preserved and refuse a required migration. Unbound bootstrap also
  refuses unknown names; unregistered files in a bound namespace remain untouched.
  The registry is bounded to 1 MiB/4,096 entries, its scratch slot to 1 MiB, and
  the immutable root binding
  to 1 MiB plus 4 KiB (including a preserved legacy prefix). The fixed stage
  reserves at most one pre-registration file; registered incomplete copies recover
  before another startup copy. A new complete replacement can temporarily add
  one full snapshot while cleanup is pending; obstruction blocks further copies.
  Completed copies are published as `.bak-v<version>` (with a unique UUID suffix
  when occupied) using an atomic no-replace rename, so hard-link support is not
  required. Generation xattrs, directory fsync and atomic
  no-replace rename must be supported; capability failures refuse before SQL
  migration. Linux/macOS provide these identity-dependent operations; unsupported
  platforms fail closed.
- Recovery runs under the store-open lock even for an already-current database.
  Recognized bootstrap state resumes when a backup copy is required, under the
  directory flock: reuse a verified private directory, stamp a missing directory generation only while it is unbound,
  accept only an empty format-2 registry and an identical legacy archive, and
  finish the binding without replacing foreign state. The exact planned marker
  is atomically published through `registry.next` as a fixed, immutable
  `binding.pending` journal (at most 4 KiB) before any root append. After a short
  write, the root must be an exact prefix of the preserved legacy bytes plus that
  plan; recovery appends only the remainder, never truncates or overwrites. The
  one small journal can remain after completion. A bound directory missing
  its generation is never restamped.
  Only registered matching generations and the reserved unpublished slots above
  may be reclaimed. After successful migration, retain the current pinned backup
  plus the highest strictly lower historical schema version (two total), independent
  of timestamps. If none is lower, fall back to the highest available historical
  version. Protected history wins equal-version ties.
  Success durably records the selected survivors and victims before pruning.
  Recovery replays only that frozen plan; later failed attempts cannot rerank
  history. A failed snapshot selected as history becomes protected before unlink.
  Pruning failures warn after committed migration or during current-schema reopen
  and leave work pending for an idempotent retry. A missing or changed generation
  on a victim skips that victim and keeps its record/intent while other safely
  authorized victims can be cleaned. Before retention unlinks retry survivors,
  it durably supersedes retry plans whose outstanding victims are covered by the
  frozen retention plan; skipped records and their deletion intent remain in that
  plan. Retry survivors with uncovered newer intent remain protected until a later
  successful retention covers it. Retry cleanup likewise preserves any victim
  still referenced by another retry plan's keep list, so removing a missing file's
  record cannot invalidate that plan before successful retention reconciles it.
  Incomplete Copying/Publishing records are not
  cleanup victims: changed generations refuse recovery and required migrations,
  preserving their records and unverifiable bytes. Permission, ACL or I/O failures
  still block the affected maintenance operation. Warnings are recorded in the daemon log.
  Ownership is never repaired by stamping a bound file or discarding its record.
  Known SQL failures with confirmed rollback and unchanged source version use
  one failed-attempt snapshot per version. An automatic SQLite rollback counts
  as confirmed. Unresolved outcomes retain the oldest verifiable non-live
  snapshot and the newest snapshot per version. Missing/changed-generation
  oldest records remain cleanup victims with their original generations; history
  candidates with I/O or permission errors are excluded from both retry keep and
  victims, preserving their records. Neither case makes future retry plans
  inherit an invalid keep reference. Intermediate unresolved copies are
  reclaimable only after a fresh complete replacement is durable. Durably
  recorded successful/pinned history remains protected. A commit followed by a
  crash before success bookkeeping is unresolved; it does not carry a promise to
  preserve every intermediate actual commit forever. A cleanup error after the
  new copy is durably registered warns and permits migration only after
  revalidating that fresh snapshot. Errors cleaning a known-failed retry copy
  refuse another allocation, across schema versions and after transfer to frozen
  retention, before creating a stage. Errors unlinking other retention victims
  warn and preserve their records/intent without blocking later migrations.
  Retention selects verified history around inaccessible candidates so verified
  survivors keep rotating without accumulating a new full copy per migration. F4
  continuation applies within the publishing call: SIGKILL after
  CompleteRegistered but before SQL commit loses that continuation; a restart
  still refuses another allocation while failed-copy cleanup is blocked and
  never reuses the unresolved snapshot. A stale/missing keep survivor or a
  legacy flag without a frozen plan instead defers that unverifiable deletion
  intent until a fresh successful retention can supersede it; it never grants
  deletion or snapshot-reuse authority. Missing/changed victim-generation skips
  remain nonblocking. These implement owner-approved F3/F4 without weakening
  publication or deletion authority.
- Migration 0010 adds `worktrees.label`
  (mirroring `$.label` of the row's JSON, like `origin`; NULL for every older
  row, which decodes with no label). Setting a label is its own write
  (`WriteCmd::SetWorktreeLabel`, one `UPDATE` of the column and the JSON key),
  so it cannot put back an older state of a row that changed meanwhile.
  0011 adds `projects.sort_key` and `worktrees.sort_key` (the row's rank, or
  `created_at` when unmoved; backfilled) with the indexes `(sort_key, id)`
  and `(project_id, sort_key, id)`, plus `sessions (parent_id, tab_order,
  id)` for delegate listings. Setting ranks is its own write (several rows in
  one transaction, the `$.rank` key and the column), and a full-row upsert
  whose JSON has no rank keeps the stored one.
- Migration 0014 adds `scheduled_sends` (`id`, `session_id` → `sessions(id)`
  `ON DELETE CASCADE`, `state`, `due_at`, `updated_at`, and the record's JSON
  in `data`), indexed by `(due_at, id)`, by `(session_id, due_at, id)`, and
  partially by `(due_at, id)` for the open (`pending`, `sending`) records the
  daemon loads at start. `WriteCmd::PutScheduledSend` upserts a record (its
  session must exist); `WriteCmd::PruneScheduledSends` deletes final records
  that last changed before a time. Migration 0015 adds the partial index
  `scheduled_sends_final (updated_at)` over final rows, so pruning is an index
  range, not a scan; a listing filtered to `pending`/`sending` repeats the
  partial index's exact `state IN ('pending', 'sending')` term so SQLite uses
  `scheduled_sends_open` instead of walking every final row.
- Migration 0016 adds `canopy_outbox` (§10b, telemetry ingest): `id` (a
  UUIDv7, so id order is creation order), `origin` (the origin key),
  `account` (the Canopy account id the batch was recorded under), `turns`,
  `rejections`, `not_before` and the request `body` (JSON, checked with
  `json_valid`), indexed by `(origin, account, not_before, id)`.
  `WriteCmd::PutCanopyOutbox` inserts a row and keeps an origin's newest
  1,000; `RetryCanopyOutbox` records a failed delivery; `DeleteCanopyOutbox`
  and `ClearCanopyOutbox` (an origin's rows, optionally keeping one account's)
  remove rows. `canopy_outbox::next_due` picks the earliest `not_before`, then
  the oldest id, so a retried row never blocks a fresh one.
- Migration 0017 adds `worktree_groups` (§3 "Worktree group"): `id`,
  `project_id` → `projects(id)` `ON DELETE CASCADE`, `label_key` (the
  lowercased label; unique per project), `sort_key` (rank or creation time,
  indexed with `project_id`), `created_at`, and the group's JSON in `data`;
  and `worktrees.group_id`, mirroring `$.group` (NULL for every older row,
  which decodes in no group), with a partial index over grouped rows.
  `WriteCmd::ApplyWorktreeGroups { upsert, members, worktree_ranks, delete }`
  is one step of a group's lifecycle in one savepoint (a unique-label
  collision leaves no trace while the rest of the writer batch commits), and
  the leave paths put it in the same `WriteCmd::Batch` as their own write
  (failed create, successful removal, detach, reuse retirement), so a crash
  never leaves a non-retained group without members. A failed removal keeps
  its membership because the checkout remains. The full-row `UpsertWorktree` keeps
  the stored membership of an existing row (column and `$.group`), composed
  with its rank rule; an insert takes `$.group` from the row.

  Migration 0017 is additive. To manually downgrade to schema 16, stop every
  store owner and save a consistent backup at an unused path, including committed
  WAL data, then run this in `sqlite3 fleet.db`:

  ```sql
  DROP INDEX worktrees_group;
  ALTER TABLE worktrees DROP COLUMN group_id;
  UPDATE worktrees SET data = json_remove(data, '$.group');
  DROP TABLE worktree_groups;
  PRAGMA user_version=16;
  ```

  Dropping `group_id` requires SQLite 3.35 or newer. An older `fleetd` refuses
  a v17 store with `SchemaTooNew`. Older builds also refuse format-2 backup
  ownership metadata; changing `user_version` does not downgrade that metadata.
  Preserve the binding and namespace together and use a compatible build or
  restore saved compatible state. Restoring the pre-migration snapshot
  (`fleet.db.fleet-backup-state/.bak-v16`, possibly with a UUID suffix, or a legacy
  sibling copy) loses everything written since the upgrade. Follow the stopped-owner
  WAL/SHM procedure above. The online backup needs free disk space approximately
  equal to the store size and delays first boot by the time needed to copy it.

- Migration 0019 adds the watch tables (§3 "Watches"): `watches` (`id`,
  `watcher`, `state`, `by_session`, `members`, `created_at`, `ended_at`,
  `watcher_gone_at`, `overflow_due`, `overflow_seq` (the last `overflow` row
  number, never reset, so an overflow key is never used twice), `state_rows`
  (its retained `state` rows) and `keys` (its `watch_keys` rows), both kept
  by triggers, the watch's JSON in `data`; indexed by `(watcher, state, id)` and
  `(state, id)`), `watch_batches` (`id`, `watch_id` → `watches(id)` `ON
  DELETE CASCADE`, `watcher`, `attempt`, `state`, `last` (the final batch),
  `announced_by`, `turn`, `error`, `announced_at`, times; indexed by
  `(watcher, state)`, `(watch_id, state)`, `(state, updated_at)`),
  `watch_events` (`seq INTEGER PRIMARY KEY AUTOINCREMENT`, `watch_id` →
  `watches(id)` `ON DELETE CASCADE`, `kind`, `root`, `session`, `key`,
  `line`, `n` for an `overflow` row's count, `batch_id`; `UNIQUE (watch_id,
  key)`, indexed by `(watch_id, seq)`, and partially by `watch_id` over
  unclaimed rows and over `overflow` rows, so a tick counts only held rows) and `watch_trees` (`(watch_id, root)`
  and the `WatchTree` JSON), plus `watch_row_counts`: the retained limited
  rows in all, per watcher and of session-created watches, kept by two
  triggers on `watch_events` (a row whose count reaches 0 is deleted), so a
  tick reads its row limits by key; `watch_keys` (`(watch_id, key)`
  unique), the dedupe record of every key a watch logged, kept for the
  watch's whole life (never trimmed), so a key is never logged twice; at
  `WatchRowLimits::keys_per_watch` (65,536) limited keys, new limited events
  count as overflow; `state` keys are kept but marked `limited = 0`, so they
  do not count, as the tree caps bound them. Store-owned rows (`overflow`,
  `ended`) have keys in the `store:` space, which a tick cannot use. A `BEFORE DELETE`
  trigger on `watches` deletes a watch's events before its row, so the
  counter triggers always find the watcher. No
  table references `sessions`, so a deleted
  session leaves its watches' logs readable until they are pruned. The
  writes, each one atomic op (`fleet_store::watches`): `CreateWatch`
  (admission: 64 active watches and 1,024 memberships per watcher, 512
  trees per watch, 4,096 active watches and 16,384 memberships in all; an
  active watch holds the greater of its trees and its retained `state` rows
  (at least one), an ended watch its retained `state` rows; at 256 ended
  watches per watcher, or when a membership cap would be passed, it first
  deletes that watcher's oldest ended watches (at the ended-watch limit, one
  whose rows retention already lets go at the create time, as D5 allows;
  for a membership cap, only one that prune itself would delete then and
  whose `state` rows free some of the cap), else `StoreError::Exhausted`,
  and a refusal rolls those deletions back); `EndWatch` (logs
  `ended`, moves unclaimed events and those of pending batches into one new
  final batch, cancels those pending batches; failed and sending batches
  keep theirs); `ApplyWatchTick` (new events, skipping keys in `watch_keys`; events
  past a `WatchRowLimits` bound are counted in the watch's open `overflow`
  row, at most one retained `overflow` row per watch (with the `ended` row,
  the two mandatory rows of D5), past which the count waits in
  `overflow_due` until a later tick or prune has room, or `EndWatch` puts it
  on the `ended` line; tree observations; the generation; nothing written
  and `StoreError::Refused` when the watch is not active, the generation
  would go down, or an event is `overflow` or `ended`, which only the store
  writes; `StoreError::Exhausted` when it grows the watch past 512 trees or
  its watcher or the daemon past a membership cap; the engine keeps one
  tree row for each member tree, as `members` is their count); `ClaimWatchBatch` (a `sending` batch and
  the unclaimed events up to a seq, together; the failed batches its notice
  names get `announced_by`); `MoveWatchBatch` (refuses an illegal move;
  zero rows when the batch is not in the expected state; a move to
  `sending` names the failed batches of this attempt only, and clears the
  links of an earlier attempt; `delivered` sets `announced_at` on
  the failed batches it named; a batch of an ended watch moved back to
  `pending` gives its events to the pending final batch and is cancelled);
  `MarkWatcherGone` (the watcher was deleted or failed); `FailSendingWatchBatches`
  (at start, `sending` → `failed`, never resent); `PruneWatches` (events and
  batches delivered or cancelled 7 days ago, failed batches announced 7
  days ago, for active watches, and failed batches with no events for all
  watches; an ended watch keeps its whole log, and its row and log go
  together 7 days after retention let all its rows go (every batch done 14
  days ago, counted from the batches, not from the first prune); a watch
  whose watcher was lost 7 days ago goes at once; while the watcher exists it never deletes an unclaimed, pending,
  sending or unannounced row; it logs waiting overflow counts into the room
  it freed).

  Migration 0019 is additive. An older `fleetd` refuses a v19 store with
  `SchemaTooNew`; a rollback restores the pre-upgrade snapshot that the
  upgrade registered in `fleet.db.fleet-backup-state/` (named for the
  version the store had before it, for example `.bak-v18` or `.bak-v17`,
  possibly with a UUID suffix), which loses everything written since the
  upgrade, as for 0017 above.
- Migration 0022 adds `turn_inputs` (§3 "Harness handoff", handoff
  context): fleet's own record of each input a harness took, `session_id`
  (→ `sessions(id)` `ON DELETE CASCADE`), `after_seq` (the session's event
  seq at the send; a row sorts after that item), `n` (order within one
  `after_seq`), `turn_id` (indexed with `session_id`), `echo_id` (the id of
  the harness's user item for the input; unique with `session_id`) and the
  codec-encoded `SentInput` in `data`. `WriteCmd::RecordInput` inserts a row
  (a repeated echo id keeps the first); `DeleteSession` deletes the
  session's rows; `CopyTranscript` copies the rows of the ended turns at the
  items' offset. Additive: to downgrade, drop the table and its indexes and
  set `user_version` back. It is registered after migration 0021 (a
  version is a place in the migration list).

### Transcripts (modelled on T3 Code and Zed, not Canopy)

Canopy's transcript path is a known performance failure (whole-history JSON
files parsed on polling paths, a single reducer folding every message, multi-GB
heaps). fleet follows T3 Code's event-sourced upserts and Zed's entry-level UI
updates instead:

- **Unit = item upsert.** A transcript is the ordered set of the session's
  items (`items` table, keyed `(session, item)`, ordered by first-appearance
  `seq`). Adapters emit full-entity upserts; streaming deltas are lossy and
  never persisted (T3's `command_output.delta` rule). No component ever
  loads or folds a whole transcript.
- **Coalesced writes while streaming** (Zed skips saves while streaming): the
  session actor keeps at most one pending upsert per item and flushes it on a
  timer (`item_flush_interval`, 250 ms by default), on status change, and at
  turn end — an item that is updated 50 times in a burst is written once or
  twice, and one streaming at 10 upserts/s is written about every fourth
  time. **When the store's write queue is nearly full the timed flush is
  deferred, not awaited** (the latest version stays pending, bounded by item
  count and bytes). Once the actor sends a batch, it waits for the store to
  accept it. The actor retries refused items within the same bounds.
  **Durability window:** a SIGKILL can lose the streaming
  text written since the last flush — up to one `item_flush_interval` (250 ms)
  normally; up to four times that (1 s) while the store's writer is busy (the
  interval grows linearly from 1x at 20% writer utilization to 4x at 60%, read
  from `Store::writer_load_permille`: a store near its limit is asked for
  fewer rows rather than made to queue them; a batch that has been in flight
  for half a second counts as a saturated window, so a writer stuck in one does
  not read as idle). This is not a 5,000-session condition only: at 1,000
  sessions the writer reached 31% busy in one of the Gate 6 re-runs (a slow
  disk), which is enough to stretch; and up to about 5 s (the deferral cap,
  and one flush interval after it, as each deferral looks again after the
  configured interval) while its queue is nearly full;
  tool-call completion, turn end, close and every durable state change flush
  and wait. Measured at 5,000 sessions streaming 10 events/s
  (`docs/perf/scale.md`): event p99 17-403 ms (two runs) → 2.6-3.2 ms (emit-time
  stamp; the scheduled-stamp re-run in the same document: 2.6-3.0 ms in two of
  three runs, one tail of 24.9 ms on the loaded machine).
- **Compact at rest:** item payloads are MessagePack, zstd-compressed (level
  3, like Zed's thread store) above ~1 KiB; large tool outputs go to
  content-addressed blobs with a bounded inline preview.
- **Open = bounded snapshot + live tail, atomically** (T3's `subscribeThread`;
  implemented as: register the bus subscription, ask the session actor to
  flush its held-back writes — it returns the session event `seq` the store
  is then complete up to (`SessionOpened.event_seq`) — then read the tail;
  the client drops item upserts with `seq <= event_seq`):
  `OpenSession { session, tail: n }` returns the newest `n` items, a
  `before` cursor for older history, and a subscription cursor consistent
  with that snapshot, so no item is missed between "load" and "follow".
  **Duplicates are possible and harmless**: events at or below `event_seq`
  may still arrive on the subscription although the snapshot already holds
  them (and a few above it can repeat a version the snapshot has); upserts
  are full entities, so the client drops the former and applying the latter
  only re-writes the same row.
- **Item position (`Item.order`).** Every item the daemon sends — live
  `ItemUpserted` events, `OpenSession` and `GetTranscript` pages — carries
  `order`: its store `seq`, assigned at first appearance and never changed by
  an update. The session actor numbers a new item with the event `seq` its
  first `ItemUpserted` gets and passes it to the store as the row's `seq`
  (an item it has not seen since the actor started is looked up first), so
  the number a live subscriber saw is the number a later page returns.
  Clients use it to place an upsert of an item they have not loaded:
  newer than the window → append; older than the oldest loaded item while
  older history exists → ignore (a page load brings it); in between → splice.
  The `before` cursor of `GetTranscript` is the decimal `order` of the first
  item it excludes, which is how a client that trims its window rebuilds the
  cursor for what it dropped (`fleet_protocol::transcript_before`).
- **Event numbering survives park/resume and clock steps.** An actor starts
  its event `seq` at `max(wall-clock µs, floor)`, where `floor` is the larger
  of the highest `seq` recorded on the session row (`event_seq`, written at
  every durable state change) and the highest stored item `seq`; a clock that
  stepped back between park and resume therefore cannot number new events
  below what clients already hold.
- **Tail-first paging:** `GetTranscript { session, before, limit }` pages
  backward (newest → oldest) for scroll-up; forward paging remains for
  export. Pages are keyset queries on `(session, seq)` — O(page).
- **Client model** (Zed's `AcpThread` → `ListState`): clients keep items in
  a vec + `item → index` map; an upsert of a known item is
  `EntryUpdated(index)` (the GUI remeasures that one row), a new item is
  `NewEntry` (at its place by `order`, normally the end), deltas append to
  the row's live buffer. The
  GUI transcript is a virtualized `list` with tail-follow; per-row rendering
  (markdown parsing, syntax highlighting) is cached per item revision and
  done lazily for visible rows only.
  User and assistant messages share the same markdown renderer and bounded
  document cache; user messages retain their bubble and attachment pills.
  User-preview cuts are revision-cached; folded and expanded documents have
  separate revision keys so definitions below the fold resolve on expansion.
  Copying a user selection maps back to
  its original source with the same parser's offset events, only on copy;
  assistant selections copy displayed prose as before.
- **Memory bounds:** the daemon holds no transcript state beyond the bus
  journal (bounded by bytes) and, per live session, the write-behind buffer
  (at most 128 items **and** 4 MiB of content: one item streaming a huge
  output is still one item) and a table of at most 2,048 item positions;
  clients hold only the loaded window (evict far off-screen pages beyond a
  cap — including the oldest part of the newest page, so a session followed
  for days stays bounded).

## 6. Worktrees and git (`fleet-git`)

- **GitRunner**: all git invocations go through one runner with a global
  semaphore (default `min(8, cpus)`), per-mirror mutex for mutating ops (not
  `fetch`: it can run for minutes and relies on git's own ref locking, so it
  never queues `worktree add`/`prune`), and
  priority classes (`Interactive > Visible > Background`). Env:
  `GIT_OPTIONAL_LOCKS=0`, `GIT_TERMINAL_PROMPT=0`, `core.hooksPath=/dev/null`
  for fleet-driven checkouts' maintenance ops. Every spawn is counted (metric).
  Quick calls default to 60 s; checkout, clone, fetch, and local mirror seeding
  use a one-hour budget (`RunnerConfig::long_timeout`): their cost grows with
  repository size, and a multi-GiB pack under load is not a quick operation.
  Timeouts kill the whole process group and reap the leader.
- **Project add**: `git clone --bare -c remote.origin.fetch=<mirror refspec>
  -c core.logAllRefUpdates=true <source> <mirror>`, the default branch read
  from the fresh `HEAD` file, and the clone's `refs/heads/*` moved to
  `refs/remotes/origin/*` in one `update-ref --stdin` transaction (three git
  processes; there is no `fetch` after the clone). Fetch on schedule with
  backoff; fetch freshness (last successful fetch) persisted in `kv` so a
  restart neither stampedes nor postpones due fetches. **In the background**
  (`add_project{background: true}`, what the GUI sends) the project row is
  written first, in `Preparing{queued}`, and announced with `project_upserted`;
  the request is answered at once and the mirror is made on a task of its own
  (at most three at a time, the rest wait `queued`; `cloning` while git runs),
  ending `Ready` or `Failed{reason}` (partial mirror removed, row kept so the
  user sees why; `retry_project` tries again, `remove_project` drops it).
  Every transition is persisted and announced; removing a preparing project
  cancels its clone (after the removal has succeeded, so a refused removal
  leaves the preparation running; the cancelled git call takes its whole
  process group with it, `GroupGuard` in `fleet-git::runner`, so
  `git-remote-https` and `index-pack` do not outlive it); a preparation whose
  progress cannot be saved settles the project `Failed` instead of leaving it
  `Preparing` with nothing preparing it; two adds of the same repository (same
  normalised URL or path) cannot be in flight together, the second answers
  `Conflict` until the first has settled; `retry_project` may carry a corrected
  default branch; a `Preparing` row found at start-up is prepared again; a
  project that is not `Ready` is neither fetched nor given worktrees. The
  synchronous call (no `background`) keeps its old contract: no row until the
  clone succeeded. **Why a clone takes the time it does**
  (`docs/perf/worktrees.md`, "Adding a project"): a local source is cloned with
  git's hardlink fast path, which costs one `link` per object *file*, so a
  repository that was never garbage collected (thousands of loose objects) is
  the slow case (about 0.4 ms per file on APFS, 1-3.5 s for 2,300 files), a
  remote is a network transfer, and every git process spent after that was a
  fixed 35-60 ms. We keep the hardlink clone rather than `--shared`
  (alternates): the mirror must stay valid when the user moves, deletes or
  garbage-collects their repository, which an alternates file does not
  survive, and a `--dissociate` repack only moves the cost. The delay is
  therefore not removed but made visible and non-blocking.
- **Project add from a local clone** (`add_project{source: Remote, seed_from:
  <path>}`, `fleet project add <url> --seed-from <path>`): a user who already
  has the repository on disk (an IDE's clone, another tool's) does not need to
  download it again. `fleet-git::seed::seed_mirror` builds the bare mirror from
  that clone with no network: the same `git clone --bare` of a local path
  (hard-linked objects; git copies where a link cannot be made, e.g. across
  file systems), then one `update-ref --no-deref --stdin` transaction that
  leaves exactly the seed's *upstream* branches (its `refs/remotes/origin/*`,
  else its own branches when it has none) as `refs/remotes/origin/*`, `HEAD` on
  the default branch (what `origin/HEAD` names, else `main`, `master`, the
  first by name), and `remote.origin.url` set to the **URL**, so the first
  fetch updates from upstream and nothing in the mirror points at the seed.
  The seed's own branches and files are never imported or touched (a test
  fingerprints its refs, status and config before and after). Never shallow
  (`--depth` would break ahead/behind, merge-base and worktree bases): a
  shallow seed, one that borrows objects through `objects/info/alternates`
  (the mirror would depend on another repository), a **partial clone**
  (`--filter=blob:none`, which Canopy makes: the hard-linked mirror copies the
  `.promisor` packs but has no promisor remote, so `worktree add` would fail
  on the missing blobs; detected from the repository config and the
  `.promisor` markers beside the packs, no extra process), one with no
  branches, and one that is not a repository are refused. It must be the same repository:
  its `origin` (normalised) is the URL, or, for a fork or relocated clone, it
  holds the commit the URL's `HEAD` is at (one `ls-remote`, no objects). The
  daemon refuses a seed for a local source, a relative path and anything
  inside `$FLEET_HOME`; a seed that is missing, corrupt or the wrong
  repository is **not an error**: the mirror is cloned from the URL and the
  project's `preparing` state carries a `note` saying why (shown by the GUI and
  CLI; it ends with the project `Ready`). The seed is stored as the project's
  `local_repo` (it *is* the user's own checkout of the repository, which makes
  its worktrees attachable), so a retry or a restart seeds again; a seed that
  was not used clears it. (An import from another tool is the exception:
  `ProjectService::add_imported` uses the seed to build the mirror and then
  forgets it, because the clone is the other tool's, not the user's; see
  section 10.) The hard-link clone raises the link count (and so the ctime)
  of the objects it links in the seed: a metadata-only effect, no content,
  ref or config of the seed changes. A seeded mirror is as old as its seed, so no fetch
  freshness is recorded and the first fetch is scheduled within a minute
  (spread). Cost: 8 git processes and the links, not a download
  (`docs/perf/worktrees.md`). Advertised as the `add_project.seed_from`
  manifest feature; an older daemon ignores the field and clones from the URL
  (the CLI says so).
- **Switch a project source in place** (`update_project{source: <url>}`,
  `fleet project set <project> --source <url>`, advertised as `update_project.source`):
  Only Ready projects and URL targets are accepted. A disposable bare clone fetches the URL.
  Its default-branch commit must share a merge base with the mirror's configured default
  branch unless the caller sets `--allow-unrelated-history` (`update_project.allow_unrelated_history`).
  Only the person can use the flag. Sessions retain their access to related-source switches
  without the flag. The flag permits only Git's no-merge-base result, not comparison errors.
  The new source must contain the exact tracking ref for the configured default branch.
  The daemon verifies that the ref resolves to a commit.
  The daemon records the project and caller on a successful opt-in change, without the URL.
  It never rebases or merges existing worktrees. Do not push old worktree branches to the new
  source. Reapply old work as patches in a new worktree.
  After an opt-in switch, the daemon refreshes the owned worktrees' comparison bases without
  waiting for a file watcher. A base with no merge base with the worktree's `HEAD` yields zero
  committed diff stats. Uncommitted diff stats still use the worktree's `HEAD`.
  URL classification follows git's
  colon/slash rule (an SCP username is optional); credential-bearing URI userinfo,
  query parameters and fragments are refused before git or project publication.
  Remote-helper `transport::address` syntax is refused so a helper cannot bypass
  those URI checks; use the direct git URL instead.
  Non-file URLs require a host immediately after `://`; extra leading slashes
  are refused so curl cannot interpret a hidden authority differently.
  SSH usernames alone are allowed; authentication uses credential helpers / SSH agents.
  The seed's URL/known-HEAD shortcut
  is insufficient here: even matching URL text must not bypass history validation.
  Refusal leaves the mirror's config and refs untouched. Local file URLs are vetted
  against fleet's own data/runtime directories, including symlinks. The project update
  lock excludes background fetches, and the mirror's mutating guard excludes worktree
  adds through validation, git changes and persistence. Ordinary fetches still do not
  hold that mutating guard. Git changes origin through `remote set-url`, then atomically
  fetches the validated clone's snapshot, pruning only `refs/remotes/origin/*`. Stale
  parent/child ref-name conflicts are removed first (the files backend cannot replace
  `topic` with `topic/sub` in one atomic transaction), with rollback snapshots covering
  that removal and the reverse transition too; local
  worktree branches and tags are never changed. A failed persistence restores origin
  and tracking refs. The row becomes `Remote`, preserving settings, sessions and worktrees;
  `local_repo` is kept or filled from the old Local source. With `source` present an
  omitted `local_repo` means keep; legacy updates without `source` still clear it.
  Publish `ProjectUpserted` after persistence; repeating the same URL answers without
  fetching, writing or publishing. Clients refuse unsupported daemons using the feature
  flag, since an old daemon would silently ignore `source`. Clients also check the separate
  manifest feature `update_project.allow_unrelated_history` before sending that opt-in.
  No MCP tool may send `UpdateProject` with the opt-in.
  Attached checkouts' git
  configuration remains the user's. No MCP tool or GUI control is added.
- **Worktree create** (two-phase, crash-safe): insert row `Creating{op}` →
  create the branch (`git branch <branch> <base>`) →
  `git --git-dir=<mirror> worktree add <path> <branch>` → `Ready`.
  Failures → `Failed`, never auto-adopt orphans (report them). Creating the
  branch separately proves ownership for rollback; its local OID is recorded
  after creation, because a concurrent fetch can advance the base ref between
  resolving it and creating the branch. The lookup is inside the rollback
  transaction too: if it fails before checkout starts, rollback obtains the
  owned branch's target from its ref listing under the same lock.
  Checkout uses the long git
  budget, and the CLI waits for it. Cancellation kills and reaps git before
  rollback; a task retains the mirror lock through rollback even if its caller
  drops the reply. Before removing a checkout or registration, rollback checks
  for a deliberate lock: cancellation before git starts must preserve an older
  protected registration. Failed/timed-out/cancelled checkouts remove their partial
  directory, remove that registration's initialization lock, prune with
  `--expire=now`, and compare-delete only the branch this call created at its
  recorded OID, provided no checkout or symbolic ref uses it. Existing branches
  survive failed reattachment; rollback failures are reported explicitly.
  A retry of a missing checkout path or its branch recovers stale registrations
  (including Git's temporary `initializing` lock) and reattaches the branch.
  Recovery is triggered by a git collision, so fresh adds do not scan all
  worktrees. Existing directories and deliberately locked missing worktrees
  are refused with an explanation. Retrying with an existing branch requires
  omitting `--base`; the retained branch supplies the base.
- **Creation provenance** (`Worktree.created_by`, §3) is set by the request that
  first writes the row, from that request's identity, on every path. `via` is
  `gui`, `cli` or `mcp` for a client connection of kind `gui`, `cli`, or
  `mcp_stdio`/`mcp_http`; a client of any other kind, and a request with no
  client connection, records `daemon` (with the client string only in the first
  case). The kind and the client string are **client-reported**: the handshake
  is not proof of what the program is, so clients label them as such. A
  request is the daemon's own only by `RequestCtx::internal` (a flag set by
  `RequestCtx::internal()`, never by a connection), not by a client's name. A
  `fleet_delegate` with `worktree: "new"` (the broker's
  `Place::NewWorktree`) records `via: delegate`, `session` set to the delegating
  parent session, `worktree` set to the worktree that parent works in, and no
  `client`, because the broker makes the checkout on that parent's behalf.
  An agent's own `fleet` CLI or management-MCP call records `via: cli` or
  `mcp` with the calling session and its worktree, from the connection's
  `Caller` (§4). The worktree is looked up from the session row through the
  store's async read. `agent: true` marks an agent the daemon could not
  attribute to a session. `kind` is `create` for `create_worktree`; `attach` for
  `attach_worktree` (`WorktreeService::attach`, one path or a batch); and `import`
  for both import routes, a new project added with its worktrees and an import
  into a project fleet already tracks (`attach_to_existing`), whose `via` is the
  request that applied the import. A create or attach that reuses an existing
  row (the same attached path or an idempotent create retry) keeps that row's
  original record, and a legacy row stays without one. Removal deletes the row:
  creating another checkout of its retained git branch makes a new row with
  fresh attribution.
- **Worktree remove** (fast, resumable): journal `Removing{op}` → kill
  processes in sessions bound to it → atomic rename into
  `$FLEET_HOME/trash/` → `git worktree prune` on the mirror (debounced per
  mirror; `create` flushes a pending prune only when it reuses a chosen slug or
  branch) → one shared background reaper per trash directory deletes with
  bounded concurrency. Sessions hold a **lease** on their worktree
  (`WorktreeService::lease`), taken *before* the cwd is resolved or admission
  is awaited and kept until the harness is gone (queued, opening and live
  sessions all count); `remove` marks the worktree *draining* (no new leases)
  atomically with checking the lease count, then does the dirty check. A
  forced removal (kernel) drains first, then stops the sessions — cancelling
  those still queued and stopping those still opening as soon as their open
  returns — waits for the leases to clear, and only then removes; if it fails
  the draining mark is cleared. `RemoveProject` is refused while sessions are
  live in the project.
  `CreateWorktree` with the name of an existing branch that has no checkout
  reattaches it (`worktree add <path> <branch>`).
- **Worktree reuse** (`worktree.reuse`; why: syspolicyd scans every newly
  placed binary on macOS, and a cold fleet-rs build places about 215, of which
  about 155 are build scripts and proc-macro dylibs that a warm `target/` at
  the *same path* never rebuilds; a renamed file keeps its scan state, a new
  link or copy does not). A finished fleet-owned worktree is **recycled**
  (`recycle_worktree`, `Worktree.recyclable_since`): claimed like a removal
  (busy under the index lock with the lease check, then the dirty check;
  `force` stops its sessions first), marked, announced. A recycled worktree
  takes no leases, and no session may start with a cwd inside it.
  **Reuse** (`reuse_worktree`) gives its checkout to the next task. The
  directory is never renamed and `target/` is never copied or APFS-cloned
  elsewhere: build-script outputs (`rustc-link-search=…/out`) and dep-info
  embed the absolute path. The steps, in order:
  1. A keyed retry replays its recorded result and never claims another
     checkout. The branch name is checked and the base resolved to a commit.
  2. The claim: the most recently recycled worktree, or a named one.
     Concurrent reusers never get the same row. Without `force` the checkout
     must be recycled and unchanged since (`git status`): a named worktree that
     was never recycled is refused, so its processes and ignored files are not
     destroyed on nobody's say-so, and one edited after recycling is refused
     (the automatic pick skips it and takes the next).
  3. Ownership proof: the path is canonical, `.git` leads to this row's admin
     dir in the project mirror, and that admin dir leads back. Then a
     preflight: the base must not track anything under a kept path, compared
     without regard to case (a macOS volume makes `Target/` and `target/` one
     directory), and neither the base nor the checkout may have submodules
     (gitlinks or `.gitmodules`; `switch` and `clean` would leave their
     contents or fail after the row swap).
  4. The holder sweep (`fleet-proc`): processes whose cwd or executable is
     inside the checkout get SIGTERM, then SIGKILL, with `(pid, start time)`
     revalidated before every signal. A stale `fleetd` running from
     `target/` is one of these; a stale one *not* running is covered by the
     build-id check. A same-uid process whose location cannot be read
     (Linux hides `/proc/<pid>/{cwd,exe}` of a non-dumpable process such as
     `ssh-agent`, even from its owner) is skipped, not a refusal; it would
     otherwise fail every reuse on such a machine. Any other enumeration
     failure, or a survivor, leaves the old row as it was.
  5. The new branch is created alone (`git branch -- <b> <oid>`, which proves
     ownership; never `switch -C`).
  6. One store batch writes the durable intent (an operation:
     `{old, new, path, branch, base_oid, keep}`), deletes the old row and
     inserts the new one. The new row has the same project, slug, path and
     rank, a new id, branch, base and label, `Creating{op}`, and
     `created_by.kind: reuse` with `reused_from`. `WorktreeRemoved(old)` then
     `WorktreeUpserted(new)`.
  7. The reset: quit any in-progress operation, disable a sparse checkout and
     delete the admin dir's `config.worktree` and `info/sparse-checkout`
     (per-worktree state `switch` keeps), `switch --discard-changes`,
     `clean -ffdx -e /target/ [-e /<keep>…]`, then `status --ignored` must
     show only the kept paths.
  8. `Ready`.

  The new id is deliberate: sessions have no foreign key to worktrees and
  are listed by `worktree_id`, so the previous task's sessions stay with the
  retired row, as after a removal; status, diff and PR caches start fresh,
  and those sessions' attachments are swept like a removed worktree's. The
  retired branch stays in the mirror and is named in
  `created_by.reused_branch`. A session started by directory inside a fleet
  checkout records that checkout (`Session.checkout`); resuming or forking it
  once the directory belongs to another row is refused, and so is a queued
  delegate whose parent's checkout was reused before it started (the broker
  records the checkout when it accepts the delegation). Rows from before
  `Session.checkout` fall back to comparing creation times.
  A failure after the swap leaves the new row `Failed` with the checkout
  kept. Recovery of a `Creating` reuse row never adopts it on `.git` alone
  and never deletes it: it re-proves ownership, checks that the branch
  still points at the recorded commit, and resets again, or settles
  `Failed`.

  **What survives the reset:** only `target/` by default, so a reused
  checkout equals a fresh one plus its build caches. Ignored scratch
  (scratch tests, `.env`, logs, test daemons' homes) is the previous task's
  state. A project can keep more top-level caches with `Project.reuse.keep`,
  e.g. `references/` or `node_modules/` (≤ 16 relative paths, no `..`,
  never `.git`).

  **Warm pool and pruning:** `Project.reuse.warm_pool = N` is a hint, never a
  deletion. Fleet removes nothing for it. `worktree_hints` (one read of the
  in-memory index, unpaged, capped at 20,000) reports each owned worktree as
  `live`, `recyclable`, `surplus` (recyclable beyond the N most recent),
  `busy` or `failed`, with the checkout root and a `complete` flag. The
  answer also stops at a byte budget (a frame less 64 KiB, estimated without
  encoding under the index lock) and is then incomplete; the management MCP
  tool returns at most 200 entries by default. Trimming build output belongs
  to the external `ferric` tool: it may trim `incremental/` of `recyclable`
  worktrees, and remove the build output of `surplus` ones. It treats a
  `<root>/<project>/<slug>` directory as gone only when a complete,
  unfiltered answer omits it *and* the directory existed before
  `observed_at` (it lists the root first, then asks: a checkout created in
  between is missing from the answer). Before deleting it takes cargo's own
  lock on that build output (`target/<profile>/.cargo-lock`, which every
  cargo build in that target holds) and checks that no process works inside
  the checkout; fleet offers no lease of its own. Interfaces: `fleet wt
  recycle`, `fleet wt new --reuse [<wt>]` (alone: falls back to a new
  worktree), `fleet wt hints --json`, `fleet project set --warm-pool
  --reuse-keep`, `fleet_delegate {worktree: "reuse"}` (falls back to a new
  worktree, `via: delegate`), and the management MCP's
  `fleet_worktree_recycle` / `fleet_worktree_reuse` / `fleet_worktree_hints`.
- **Status at scale**: with a bare mirror, every worktree's gitdir lives at
  `<mirror>/worktrees/<name>/`, so **one FS watcher per project** (FSEvents /
  inotify via `notify`) on the mirror's `worktrees/` + `refs/` marks
  worktrees dirty on HEAD/index/`logs/HEAD` changes; `refs/remotes/**` and
  `packed-refs` raise the shared tracking refresh. Other refs (local heads,
  tags, stash, notes and prefetch) carry exact ref names: an indexed dependency lookup
  ignores them unless a tracked comparison choice depends on one, in which
  case the repository's shared tracking pass reconciles affected comparisons.
  Ordinary local commits keep the committing worktree's own dirtiness and do
  not re-dirty every checkout. Work-tree contents are re-scanned
  on demand only: at turn end of any session in that worktree, on
  `RefreshWorktreeStatus` (`fleet wt refresh`, the GUI's refresh button, and
  the GUI opening an *attached* worktree's page, debounced to once per 10 s per
  worktree), and when the watcher reports git-state changes. A running daemon
  has no periodic rescan (a slow tier is deferred); the 6 h age bound below
  applies at start-up only. Never poll every worktree per
  tick. Statuses are persisted as a snapshot with a fingerprint (admin-dir
  `index`/`HEAD`/`logs/HEAD` + checkout `.git` mtimes); a restart rescans only
  worktrees whose fingerprint changed (or whose status is older than 6 h) —
  see `docs/perf/worktrees.md`. `git status` runs with
  `GIT_CEILING_DIRECTORIES` so a broken checkout never reports an enclosing repo.
  When the scan finds HEAD detached it reads `rebase-merge/head-name`, else
  `rebase-apply/head-name` (unless `rebase-apply/applying` says it is `git
  am`), from the checkout's git dir (found through its `.git`, no git process)
  into `WorktreeStatus.rebasing`; `branch` stays `None`, so ahead/behind
  tracking (keyed by `branch`) is not folded into a detached HEAD. Rebase
  start, stop and end all rewrite the admin dir's `HEAD`, which the watcher
  already follows. `rebasing` is optional on the wire (`#[serde(default)]`,
  omitted when `None`), like `missing`: an older client ignores it and an
  older daemon never sends it, so no manifest feature. Ahead/behind for all branches of a mirror comes from one
  `git for-each-ref --format='%(refname) %(upstream:track)'`.
- **Diff stats** (`WorktreeStatus.diff`, `feature::WORKTREE_DIFF_STATS`):
  computed in the same status pass, so one refresh still yields one
  `StatusUpdate` and at most one `WorktreeStatus` event. *Committed*: `git diff
  --shortstat -M <base oid>...<observed HEAD oid>` where an explicit `Worktree.base_branch` wins:
  full refs are exact; short branch names prefer `refs/remotes/origin/<name>`
  then `refs/heads/<name>`. Unset or unavailable tracked refs use
  `refs/remotes/origin/<default branch>`, else `refs/heads/<default>`, else
  none (committed 0, `base` empty). A disappeared tracked choice stays stored
  and takes effect again when its ref returns. `DiffStats.base` names the
  resolved comparison, and the Git info section shows the tracked choice and
  actual diff base, including this fallback;
  the merge base with the default branch is what Canopy measures too.
  If Git finds no merge base, committed stats are zero, not a diff of the two trees. This
  includes old worktrees after an unrelated source switch. Uncommitted stats still use `HEAD`.
  *Uncommitted*: `git diff --shortstat -M HEAD` (staged, unstaged and unmerged)
  plus the lines of untracked files, estimated as Canopy does (the first 200
  of `git ls-files --others --exclude-standard`, regular files ≤ 512,000 bytes
  opened without following links, a NUL in the first 8,000 bytes = binary =
  0 lines, a 100,000-line total; any cap sets `untracked_capped`; the reads run
  off the async workers). The index entry caches both parts: committed by
  `(HEAD, base oid)`, uncommitted by a digest of the
  porcelain output and the listed paths' metadata (not while a collapsed
  untracked directory is listed, unless the complete `ls-files` listing is
  unchanged). The untracked listing is read with a per-call output cap (about
  800 KB, ~200 paths' worth): past it git is stopped, the complete entries read
  so far are used and `untracked_capped` is set, so an un-ignored
  `node_modules` costs one bounded read, never a failure. The tracking pass
  resolves the base and reads `%(ahead-behind:<base>)` (git ≥ 2.41) in its one
  `for-each-ref`, over `refs/heads` plus the exact refs
  `refs/remotes/origin/<default>` and `refs/heads/<default>` (never every
  remote branch: the atom costs one bit per listed ref in git's walk). When the
  base moved, one `merge-base --is-ancestor` per repository proves a
  fast-forward, and then each worktree is judged **on its own provenance**: one
  whose ahead count is unchanged keeps its committed part (for a fixed HEAD the
  merge base moves only if the base newly contains some of HEAD's commits), one
  whose count changed, or that has no provenance yet (it committed since the
  last pass, or is new), rescans alone; a non-fast-forward move, a replaced
  base or older git re-marks the repository's worktrees at Background priority.
  The resolved base is kept per repository, so a worktree created into a
  repository that already has one copies it with no ref walk (only the first
  worktree of a repository pays a tracking pass), and creates do that work
  after releasing the project's order lock. A base that is a local branch
  (no `origin/<default>`), or no base yet, is checked after each scan in that
  repository by reading the ref (loose, else `packed-refs` re-parsed only when
  its metadata changed; no git process), since ordinary local branch moves
  do not trigger a repository-wide refresh. At boot the daemon resolves bases
  after the watchers start and before it queues scans. A late watcher refreshes
  tracking once. The worktree fingerprint sweep for unproven streams is separate.

  **Stale comparison bases.** The daemon uses bounded ref metadata checks and
  retries failed tracking passes with backoff. JSON worktree listings can show
  base provenance before checkout status. The daemon reports fresh committed
  counts even when only the uncommitted scan fails.

  Every minute, the daemon checks metadata for the loose comparison refs and
  `packed-refs` once per active repository, even if the watcher works. It runs
  Git only when metadata changes or a tracking retry is due. The checks run
  independently of up to four refreshes. Each repository can occupy only one
  pending or active refresh slot. The daemon runs metadata checks on detached
  threads, so a blocked stat does not keep Tokio open at shutdown. The daemon
  waits up to five seconds per check, including the wait for worker capacity.
  The daemon limits workers to sixteen globally and four per known filesystem
  of the Git directory. Checks for unknown devices use only the global limit.
  The device limit assumes the ref paths share the Git directory's filesystem.
  Nested mounts or filesystem symlinks can charge a check to a different device.
  A blocked stat keeps its slot until it returns. Neither a later poll nor a
  refresh starts a concurrent stat for that repository. If blocked workers
  fill the applicable limit, later checks time out until a worker returns.
  The daemon records metadata before the Git query so it can detect changes
  during the query. Watcher cleanup discards a probe only when its scope has
  no live worktrees.
  Failed tracking attempts stay pending. The retry delay doubles up to five minutes.
  This check covers Git's files ref backend, not reftable or indirect symbolic
  ref targets that are not themselves comparison refs.

  Tracking and diff-stat failures log at `WARN`. Paths and Git error details
  remain at `DEBUG`. A diff-stat failure does not stop a status scan. A committed
  failure retains the old diff. An uncommitted failure retains only the old
  uncommitted counts and publishes fresh committed counts. If no previous counts
  exist, `untracked_capped` marks the uncommitted counts as a lower bound. A later
  scan retries stale counts. A committed diff failure does not schedule a scan
  by itself. The resolved and cached comparison OIDs can differ until the next
  scan. No merge base counts as an empty committed part.
  Worktree listings expose the current resolved base OID and the
  committed cache's base and HEAD OIDs as optional `diff_provenance` on the
  entry. The resolved base can appear before the first checkout status. The
  snapshot persists the committed cache's provenance. A pre-feature snapshot needs one
  Background scan per worktree. Costs: `docs/perf/worktrees.md`, "Diff stats".

  Tracked choices join the same repository-wide ref pass, deduplicated by
  name; ahead-count atoms are deduplicated by resolved ref, so aliases share
  one column. At most 16 distinct refs prioritize project defaults, with
  conservative invalidation for other choices. A new tracked choice needs a
  shared pass; later worktrees using a known choice inherit it in O(1),
  including exact-ref aliases used at creation. Fast-forward proofs are shared
  by distinct old/new commit pairs; each choice promotes independently, so
  tracked choices and display aliases cannot disable default-base promotion.
  Changing or clearing a base invalidates the committed cache,
  status diff and snapshot fingerprint before resolving and scheduling that
  worktree, publishing the cleared status when it had counts. In-flight
  results computed against a different base cannot restore old counts.
  Shared ref resolution and dependency routing preserve
  the no-per-worktree-ref-process contract at 1,000 worktrees.

  `worktree.base_branch` in the welcome manifest gates `get_worktree_base` and
  `set_worktree_base` (new clients refuse unsupported daemons locally). The
  additive worktree field defaults absent and older clients ignore it. CLI
  `fleet wt base <wt> [<branch>|--clear]`, management MCP
  `fleet_worktree_get_base`/`fleet_worktree_set_base`, and session tools
  `fleet_get_base_branch`/`fleet_set_base_branch` share the service. Reads
  return `{worktree, base_branch, effective_base}` using the current
  resolution without invalidating restored stats or starting a ref
  walk; `effective_base` can be absent while boot resolves repository bases.
  Session tools capture the caller's worktree server-side, reject target ids,
  and refuse sessions with no worktree. Writes validate existing named refs resolving to commits,
  including annotated tags; revision expressions and raw commit ids are not
  tracked ref names. Create and set share normalization to canonical full refs;
  choosing the resolved default ref clears the override. An explicit local
  default-named branch stays tracked while origin is the default. A worktree's
  checked-out or rebasing local branch is refused; detached checkouts may
  compare their former branch. Before status is known the row supplies the
  branch hint. Validation precedes the order lock; readiness is checked
  again under it, and removal re-reads the current row under that lock.
  Claude's appended session instructions and Codex/ACP tool descriptions nudge
  agents to set the base for stacked, phase and feature branches and PRs against
  non-default bases. Codex's thread-start developer-instruction override stays
  unset for this hint, preserving configured developer instructions.
  GitHub PR projections stay independent: observing a PR never overwrites an
  explicit choice.

### GitHub pull-request status (`fleet-daemon::github`)

One poller per daemon, whatever the number of clients, drives `fleet-github`
(the broker and the pure `poller::Planner`; costs in `docs/perf/github.md`).

- **Auth**: `gh auth token --hostname github.com` (`GhCli`), cached 5 min,
  checked at start and at most every 10 min. No token, or one GitHub rejects
  twice, turns the feature off: no request is made and no per-worktree work is
  done; `DaemonStatus.github.auth` says `no_token` / `rejected` (`fleet status`,
  the settings page). The token lives in a redacted newtype and a sensitive
  header; it never reaches argv, logs, events, the store or fixtures.
- **Repository**: a `Remote` project's URL parsed by `parse_github_remote`
  (github.com only); a `Local` project's checkout `remote.origin.url`, read
  with one `git config` per project and re-read on `ProjectUpserted`.
  Anything else is not tracked.
- **Tracking**: a Ready worktree on a branch of a GitHub project is a
  `BranchKey{repo, branch}` (detached HEADs are not), fed from the worktree
  index once at start and then from bus events in O(1) each:
  `WorktreeUpserted` (create, branch change), `WorktreeRemoved`,
  `WorktreeStatus` (upstream evidence; `ahead` dropping to 0 with an upstream
  is a local push signal), `ProjectUpserted`/`ProjectRemoved`.
  `RefreshWorktreeStatus` also asks the planner for an interactive lookup
  (skipped when the branch was looked up less than 30 s ago).
- **Driver**: one task runs the planner's work (per-repository conditional
  gates, ≤ 25-branch GraphQL sweeps batched across repositories, owner-qualified
  fallbacks) through the broker and sleeps until `next_wake` or a tracking,
  refresh or auth change; with nothing tracked it has no timer and makes no
  request.
- **Wire**: the PR is kept per worktree and served in `WorktreeEntry.pull_request`;
  `EventBody::WorktreePullRequest` is published only when the value changes
  (`None` once when a PR goes away or the worktree stops being tracked), and
  only to connections that listed `feature::WORKTREE_PULL_REQUEST` in `Hello`
  (the server drops it for the others; the fields are optional and ignored by
  older clients).
- **Clients**: the sidebar swaps the branch icon for the PR glyph (open green
  `git-pull-request`, draft gray `git-pull-request-draft`, merge queue orange
  `git-merge-queue`, merged purple `git-merge`, closed red
  `git-pull-request-closed`) with a tooltip built from cached state only
  (`docs/design/markers.md`); `fleet wt list` has a PR column, `fleet wt show`
  the details, `fleet status` the GitHub line, and MCP worktree views carry the
  PR.

### Attached (existing) worktrees

Besides worktrees fleet creates from its mirror (**owned**), a project can
**attach** worktrees that already exist in the user's own repository — the
main checkout and any linked worktrees (`git worktree list`) — so they can be
tracked and used for sessions without moving or copying anything.

- `Project.local_repo: Option<PathBuf>` — the user's checkout (set
  automatically for `Local` sources, settable for `Remote` ones).
- **Scanning is on demand, never proactive.** Nothing looks in the user's
  repository as a side effect: not `AddProject`, not selecting a project, not
  connecting a client, not daemon start. `DiscoverWorktrees { project }` is
  the scan (an explicit action in every interface: `fleet wt scan`,
  `fleet_worktree_scan`, the project page's "Scan for existing worktrees").
  It returns candidates from `git -C <local_repo> worktree list --porcelain
  -z` (path, branch, HEAD, detached/locked/prunable, already-tracked flag).
- **Loading scan results into tracking** is a second explicit action.
  `AttachWorktree { project, path, slug? }` validates the path is a worktree
  of the same repository (same git common dir as `local_repo`, or an
  `origin` URL matching the project's source) and inserts `Worktree {
  origin: Attached, state: Ready, … }`; idempotent per canonical path.
  `AttachWorktrees { project, paths }` does that for several paths in one
  request (what a client sends for "attach the selected" or "attach all"):
  at most `MAX_ATTACH_PATHS` (256; `fleet-client` splits larger lists), the
  answer is `WorktreesAttached(Vec<AttachResult>)`, one per path in request
  order, each `Attached`, `AlreadyAttached` or `Failed(ProtoError)` — a bad
  path never fails the others; only an unknown project or an oversize request
  fails the whole call.
- **Wire compatibility.** Before this change `AddProject` scanned a `Local`
  project's repository and answered `ProjectAdded { project, candidates }`.
  It now answers a plain `Project` (what daemons before `ProjectAdded` and
  `UpdateProject` answer), which every client accepts: the least surprising
  answer for an old client that only wants the project, and one that cannot
  be mistaken for "a scan ran". `ProjectAdded` stays in `ResponseBody` as a
  legacy variant (never sent) so a newer client still decodes an older
  daemon, and `fleet-client` falls back to one `AttachWorktree` per path when
  the `Welcome` manifest lacks `attach_worktrees`. `AttachWorktrees` and
  `WorktreesAttached` are new methods/variants, announced by the manifest.
  `WorktreeStatus.missing` is a new optional field (`#[serde(default)]`,
  omitted when false), so older clients ignore it.
- Attached worktrees get the same status tracking (one watcher per *user
  repo common dir*, like the per-mirror watcher), leases and sessions.
- **Fleet never deletes or rewrites attached checkouts**: removal is
  `DetachWorktree` (untrack only; sessions must be stopped or the call is
  forced to stop them). No `git worktree add/remove/prune` is ever run in
  the user's repository.
- **Retention.** Once attached, fleet keeps what it needs so that a restart
  does not rediscover it (see Implementation notes: the recorded git location
  and the status snapshot). The cost of attaching is paid once, at attach
  time; boot with 1,000 attached worktrees costs the same order as boot with
  1,000 owned ones (`docs/perf/worktrees.md`).
- **A checkout that vanished** (the user deleted or moved the directory,
  while the daemon was down or running) is *marked*, never repaired: its
  status keeps the last known values with `missing: true`, the GUI/CLI/MCP
  show it, and the user restores the directory (then refreshes) or detaches.
  Nothing is ever pruned, moved or deleted in the user's repository.

Implementation notes:

- **Validation** (`AttachWorktree`): the path is canonicalised; anything
  inside `$FLEET_HOME` (or the runtime dir) is refused; `git rev-parse
  --git-common-dir --git-dir --show-toplevel` runs with
  `GIT_CEILING_DIRECTORIES` set to the path's parent, and the toplevel must
  equal the path (the root of a worktree, never a subdirectory, a bare repo or
  an enclosing repository); the common dir must equal that of `local_repo`, or
  `remote.origin.url` must match a `Remote` source after normalisation
  (scheme, credentials, port, case, `.git` and slashes dropped). A path is
  attached to one project at a time (`Conflict` otherwise). `UpdateProject`
  applies the same test to the repo it is given, and likewise refuses
  anything inside `$FLEET_HOME` (fleet's own mirrors carry the project's
  `origin` and would otherwise pass the origin test). **Paths are absolute on
  the wire**: `AddProject` (local source), `UpdateProject` and
  `AttachWorktree` answer `InvalidRequest` for a relative path — the daemon's
  working directory is not the caller's — and the client library (`fleet-client`)
  resolves relative paths against *its own* working directory before sending. Candidates are capped at
  4,096; fleet-owned paths are omitted. Orphaned admin dirs of fleet's own
  mirror are not offered.
- **Tracking**: `MirrorWatcher::start_repo(common_dir, control_dir)` is the mirror
  watcher pointed at the user's `.git`: it never creates anything (`worktrees/`
  is picked up when git creates it; its start-up probe writes only into
  `control_dir`, `$FLEET_HOME/run/watch-probe/<hash of the common dir>`, never
  into the repository), and reports the main checkout's
  `HEAD`/`index`/`ORIG_HEAD`/`MERGE_HEAD`/`logs/HEAD` as
  `fleet_git::MAIN_CHECKOUT`. The daemon keeps one watcher per common dir
  (shared by every project of that repository), maps `(common dir, admin
  name)` to attached worktree ids, and answers `refs/remotes/**` /
  `packed-refs` changes with one `for-each-ref` in the user's repo. Statuses
  go through the same scheduler. As for owned worktrees, edits to work-tree
  *contents* are only noticed on refresh, at turn end and (attached, GUI) when
  the worktree's page is opened.
- **Bulk attach** (`attach_many`): the project and the common dir of its local
  repository are looked up once per request; each path is validated
  (`rev-parse`, `symbolic-ref`) up to 16 at a time and outside the attach
  lock (the runner's budget bounds the processes); only the row inserts run
  under the lock, concurrently, so the store writer group-commits them. Two
  paths whose directory names collide get distinct slugs; two paths naming
  one checkout settle as `Attached` + `AlreadyAttached`. A batch of N paths
  costs about `3N + 1` git processes (it was `4N` one request at a time).
- **Recorded git location.** At attach time the row is written together with
  the canonical common dir of the user's repository and the admin name
  (`worktrees.git_common` / `git_admin`, migration 0009; `.` for the main
  checkout) in one atomic batch. They are daemon bookkeeping, not part of
  the wire `Worktree`. Rows attached before the migration have NULLs; boot
  resolves those once with `rev-parse` and records the result.
- **Boot** loads rows and recorded locations in the same store read as
  everything else, then, in this order: statuses are adopted from the
  snapshot (an attached worktree takes part exactly like an owned one: the
  fingerprint's admin dir is `<common>/worktrees/<admin>`, or the common dir
  for the main checkout, instead of `<mirror>/worktrees/<name>`; a matching
  fingerprint and a status younger than 6 h adopt the saved status with no
  process); the repository and mirror watchers start (attached ones from the
  recorded common dirs, one per repository); every recorded location is
  checked against its checkout's `.git`; one tracking pass per project mirror
  and per user repository (at most four at a time) then resolves the diff base
  and refreshes ahead/behind. Boot, explicit refresh, watcher catch-up and
  events, and retries share the same four tracking slots. A pass takes its
  repository lock before a slot so duplicate requests cannot use extra slots.
  These slots do not limit other Git commands. The fingerprints of everything
  adopted are **read again**, now that the watchers run, and a worktree whose fingerprint
  moved in between is queued for a scan; the rest without a current status or
  diff (changed, never snapshotted, or one the tracking pass marked) is queued
  as the initial pass. The re-read closes the window between "adopted" and "watched"
  (owned worktrees included): a change before the re-read is caught by it, a
  change after by the watcher. That holds only if "the watchers run" means the
  OS watch is *effective*, which on macOS it is not when the call that sets it
  up returns: an `FSEvents` stream is registered with `fseventsd`
  asynchronously, and on a loaded machine a change made in the next seconds is
  reported by neither the stream nor the re-read (measured: 3 of 22 writes made
  right after `start` were never reported, none of 20 once `start` waited for
  its probe). Some streams are also born dead for the directories they watch
  while another directory in the same stream works (9-22% of streams in a
  stress test outside fleet; batching a build's paths into one stream did not
  make them go away).

  **Starting a watcher** (`fleet_git::MirrorWatcher`; macOS only, `inotify` is
  live as soon as a watch is added): one stream per build (all paths registered
  with one `commit()`), a *control* directory under `$FLEET_HOME/run/watch-probe/`
  in the same stream, and probe files (`.fleet-probe-<nonce>-<n>`, exact names
  of the current attempt; `Remove` events and files of earlier attempts or
  daemons never count) written until the stream reports them. `start` returns
  when the control directory is heard (the stream is live) and, for a mirror,
  which fleet owns its roots, when `worktrees/`, `refs/` and the mirror itself
  are heard too. A control directory heard but the roots not within
  `ROOT_GRACE` (5 s) is the dead-stream pattern: the stream is thrown away and
  built again, up to three times. Nothing heard at all means a slow
  `fseventsd`, not a dead stream: the start keeps waiting, for at most
  `WatchConfig::probe_wait` (30 s), and then returns anyway. A later re-watch
  (`worktrees/` deleted and recreated) is established and probed the same way
  before its `Overflow` is delivered. A start racing the watcher's `Drop`
  installs nothing, and a rebuild that cannot even be built (`worktrees/`
  pruned meanwhile) keeps the stream that is running instead of leaving it
  unreachable. A probe wait ends early when the watcher is dropped, when its
  control directory is deleted (its project was removed) and, through
  `ProbeStop` (`WatchSource::stop_probing`, called by `Kernel::shutdown`), when
  the daemon shuts down: a start still proving its stream must not hold a
  watcher slot, or the runtime's shutdown, for 30 s.

  **Which roots deliver is tracked per root** (`Roots`: the watched directory
  itself, `worktrees/`, `refs/`). A root counts once a real event came from
  under it or, for a mirror, once its probe heard it; `has_delivered(roots)`
  asks for the roots a caller depends on. The removal of `worktrees/` is
  normally an event, but on Linux a full `inotify` queue is reported as a bare
  rescan flag and the removal may be what was lost. So whenever a flush carries
  an overflow or an event for `worktrees/` itself, the watcher compares
  `worktrees/`'s identity (device, inode, birth time) with the one the stream
  was built on (one `stat`) and rebuilds if it is a different directory.

  **Boot starts watchers together.** Every project mirror and user repository
  that boot needs is started in one batch, at most eight at a time
  (`WATCH_START_CONCURRENCY`), and waited for behind one shared 2 s deadline
  (`WATCH_START_WAIT`), not 2 s each. A create or an attach takes slots of its
  own (`INTERACTIVE_WATCH_CONCURRENCY`, four), so a user never queues behind
  boot's batch. A start that is not up by then finishes in the background and
  then runs a *scoped* catch-up (the owned worktrees of that project, or the
  attached worktrees of that repository, not every worktree), which first
  re-reads that repository's tracking and diff base once (refs may have moved
  before the watcher could report them; boot itself resolves the bases only
  after its watchers are up and before any scan is queued); catch-ups for the
  same scope that arrive while one runs are folded into one more run, and a
  run whose future is dropped (a client disconnected, the last worktree of a
  repository was detached) frees its scope, so the scope can catch up again.
  The slow starts of a batch are logged as one summary line.

  **A stream not known to deliver is swept.** A user repository cannot be
  probed per root (nothing may be written into it) and its control directory
  stays live while its roots may be dead; a mirror's probe may have given up
  (three dead streams, or nothing heard in 30 s) and left a stream that may be
  dead. Until the stream is known to deliver for the roots that hold the
  worktrees it covers (a mirror's `worktrees/`; for a repository `worktrees/`
  if a linked worktree is attached and the common directory if the main
  checkout is: a commit in the main checkout says nothing about `worktrees/`),
  the daemon re-reads those worktrees' fingerprints (stats only, no git
  process; a scan only for those that moved): once about 5 s and once about 30 s
  after the stream is up, then about every 60 s (with jitter), and on an
  explicit refresh of one of the repository's worktrees. The cost is about four
  `stat`s per covered worktree per minute while unproven. A mirror whose probe
  succeeded is proven from the start, and a proven stream costs one atomic read
  per minute. Known cost: the sweep task is never retired (the roots needed
  change as worktrees are attached and detached), and an idle user repository
  on macOS whose stream never delivers is re-read about once a minute for as
  long as it is attached.

  The control directory of a watcher is removed when its project is removed or
  its repository is detached, and at boot those of projects and repositories
  that no longer exist are swept (before anything is served, while nothing is
  probing).
  With nothing changed a restart is one git process per repository however
  many worktrees there are (two on a repository's first, cold pass: one ref
  walk to find the base, one with the ahead-behind atom against it).
- **Revalidation and vetting** (`worktrees/resume.rs`). A record can go stale
  while the daemon is down. Each recorded location is compared with the
  checkout's own `.git` (`fleet_git::attach::resolve_link`: one `stat` and,
  for a linked worktree, one bounded read of a regular file, first line only;
  no git process; every checkout has its own deadline, so a FIFO, a dead mount
  or a huge file costs that checkout and not the batch). A checkout whose
  `.git` is gone is marked missing. One whose `.git` leads elsewhere than the
  record costs that worktree one `rev-parse`, and the answer is **vetted like
  an attach request** before anything is recorded: the path must still be
  canonical (no symlink or renamed directory in its place), neither it nor the
  repository may be inside `$FLEET_HOME` or the runtime dir, the repository
  must be the recorded one or still belong to the project (same common dir as
  its local repository, or a matching `origin`), and no other row may hold the
  same `(common dir, admin name)`. A worktree that fails is marked missing and
  **keeps its old record**: fleet never repoints a tracked path at whatever
  repository happens to be there now (an unrelated repository `git init`ed
  at the same path is the case this exists for). The same vetting applies to
  rows resolved for the first time after migration 0009 (resolved in parallel,
  watcher up before the scan is queued), and a scan result for an attached
  worktree is not taken when its `.git` no longer leads to the recorded git
  state. Sessions are refused in a worktree marked missing (`Conflict`).
  A failed scan also marks a checkout missing when its `.git` is gone, so a
  directory that disappears while the daemon runs is noticed at the next
  refresh.
- **Known blind spot.** The fingerprint covers git state, not work-tree
  contents, so edits the user made in an attached checkout while the daemon
  was down (or between the daemon's scans) are not seen until one of: a
  `RefreshWorktreeStatus`, the GUI opening that worktree's page (it refreshes
  attached worktrees on open, debounced), the next turn in it, a git-state
  change the watcher reports, or the next *start* more than 6 h after the
  status was taken. The 6 h bound is checked at start-up only: a daemon that
  stays up does not rescan an adopted status on its own (a periodic slow tier
  is deferred). That is more visible for attached worktrees than for owned
  ones, because they are the user's own working directories.
- **Removal**: `RemoveWorktree` on an attached worktree is `InvalidRequest`
  (also with `force`, and before any session is stopped); symmetrically,
  `DetachWorktree` of an *owned* worktree is `InvalidRequest` checked before
  anything is drained or stopped (so a forced detach of the wrong kind of
  worktree costs its sessions nothing). Even past those checks, the removal
  and crash-recovery code (`finish_removal`, `recover_row`) refuse attached
  rows and only ever move to the trash — or delete — the directory fleet
  allocated for the row (`<worktrees>/<project slug>/<slug>`); a row whose
  path is anywhere else just loses its row.
  `DetachWorktree` deletes only the row; non-forced it is refused while a
  session holds a lease, forced it drains, stops the sessions and detaches.
  `RemoveProject` still requires every worktree, attached ones included, to be
  detached first.

## 7. Harness layer (`fleet-harness` + adapters)

```rust
#[async_trait] // or RPITIT with Send bounds
pub trait HarnessDriver: Send + Sync + 'static {
    fn kind(&self) -> HarnessKind;
    fn capabilities(&self, spec: &HarnessRef) -> Capabilities;
    async fn open(&self, spec: SessionSpec, sink: EventSink) -> Result<Box<dyn HarnessSession>, HarnessError>;
}
#[async_trait]
pub trait HarnessSession: Send {
    async fn start_turn(&mut self, input: TurnInput) -> Result<TurnId, HarnessError>; // fire-and-forget; progress via sink
    // The same, for an input checked under an authority epoch: refused with
    // `AuthorityChanged`, nothing sent, if it moved before the adapter's commit
    //. The defaults check, then call the plain method.
    async fn start_turn_checked(&mut self, input: TurnInput, epoch: Option<AuthorityEpoch>) -> Result<TurnId, HarnessError>;
    async fn steer(&mut self, input: TurnInput) -> Result<(), HarnessError>;
    async fn steer_checked(&mut self, input: TurnInput, epoch: Option<AuthorityEpoch>) -> Result<(), HarnessError>;
    async fn interrupt(&mut self) -> Result<(), HarnessError>;
    async fn respond(&mut self, req: RequestId, decision: Decision) -> Result<(), HarnessError>;
    fn native_ref(&self) -> NativeRef;          // what's needed to resume after park/restart
    async fn park(self: Box<Self>) -> Result<NativeRef, HarnessError>;  // release process, keep resumable
}
```

`SessionSpec` carries: cwd, model, permission mode, system prompt append,
resume `NativeRef`, `EndpointProfile` (resolved), injected `ToolSet`
(fleet tools to expose), plugin roots, env policy, limits.

**Turn and exit evidence.** Each `TurnStarted` has one transcript end. When the
adapter closes only the transcript, `HarnessEvent::LocalTurnEnd` carries the
turn ID, outcome and usage in one event instead of `TurnEnded`. A normal
`TurnEnded` retains its meaning. `Exited` retains its normal meaning;
`UnconfirmedExit` is also terminal but does not confirm that the provider turn
stopped. Either exit event is last. The daemon settles both kinds of transcript
end in the ordinary event batch and handles both exit variants the same way.
Admission and slot accounting do not change. The ACP adapter uses a prompt
reply as turn evidence and a successful session close or confirmed process reap as exit
evidence. For a Codex prompt, the start reply or the user-message item that
echoes the request's client ID identifies which native turn can confirm
completion. Codex compaction is a thread operation, not a Fleet turn.

### Model and effort

`SessionSpec` carries `model` and `reasoning_effort`; the session row stores
both (`Session.model`, `Session.reasoning_effort`) and `list_harnesses`
carries the catalog pickers need: `HarnessInfo.models` (and per ACP agent),
each `ModelInfo{id, name, description, is_default, efforts[], default_effort}`, plus
`HarnessInfo.effort_levels` (the family's fixed set when it has one). The effort
control with the model on "Default" offers the default model's levels
(`is_default`), else `effort_levels`, else the first listed model's.
The driver answers from a cache (`HarnessDriver::models`, async but cheap):
Claude from the models in its own `initialize` answer, Codex from `model/list` on a pooled app-server (cached
5 minutes, a failure 1 minute; empty when unavailable; an expired list is
served stale while one refresh runs on its own task, and only the very first
call can wait, at most 10 s), ACP from the `model` and `thought_level` config
options the agent's last *new* session advertised before any choice was
applied (empty until one has; a loaded session's selection is not taken for the
default). ACP's `thought_level` lists the current model's efforts only: when the
reply's `models` ids pair each model with its efforts (`<model>-<effort>`, as
`agy` does), each model gets its own levels, else every model gets the current
model's. **Claude's catalog** has three sources, best first. (1) The newest
live `initialize` answer. Only a running session gets one, so the daemon keeps
it: the driver reports each changed list (`HarnessDriver::save_models_with`),
the daemon queues one `kv` upsert (`models.claude`, JSON, `try_write_nowait`,
never awaited) and hands the saved list back at boot
(`HarnessDriver::restore_models`; a live answer replaces it, an unreadable row
is logged and skipped). A restarted daemon thus lists the real models before
any session ran. (2) The aliases `claude --help` documents for `--model`
(`fable`, `opus`, `sonnet` in 2.1.316), read once by the driver on the first
listing (read-only, 10 s, 256 KiB cap; a failure retried after a minute, a
built-in copy of that list standing in meanwhile). Documented aliases the
learned list omits are appended after it, because the CLI accepts them
whatever the account's answer says (an alias the account cannot use fails at
session start, not at listing). (3) With nothing learned, those aliases alone
plus `haiku` (accepted, undocumented), `opus` the one default. The selectable
id is always the alias; the display name carries the version: the description
when it is a version label ("Opus 5.5"), else the version in
`resolvedModel` (`claude-<family>-<major>[-<minor>][-<date>]`), else the name
as given. No version is invented for an alias only the help named. Effort
levels come from the answer per model; endpoint `model_map` acts on the id
at launch and is untouched. The list is advisory: any id may still be typed. A **reasoning
effort** is not advisory: `create_session` and `update_session_settings` refuse
(`InvalidRequest`, naming the accepted levels) a level outside the harness's
fixed list (`HarnessDriver::effort_levels`, Claude's `--effort` set) or outside
the `efforts` of a model the catalog lists with levels (the new model, else the
row's, else the default one); an unlisted model or a listed one without levels
gets no verdict.

`update_session_settings{id, model?, reasoning_effort?}` (null resets one)
writes the row at once, through the same actor edit as a rename, and answers
the updated session. The harness is told **right before the next turn**
(`settle_settings`, beside `settle_plugins`): `set_model` /
`set_reasoning_effort` when they can switch in place (Claude:
`set_model` and `apply_flag_settings {effortLevel}`, both verified against
2.1.316 without a model call; Codex: the next `turn/start` carries
`model` / `effort`; ACP: `session/set_config_option`), else `Unsupported` and
the session is parked and resumed with the new values in its spec (the plugin
restart path). A running turn is never touched. A model switched in place goes
through the session's endpoint profile `model_map` like the one it opened with
(the map as of the open). Resetting a model to the harness default always
restarts (no harness can unset an override mid-session); Codex and ACP also
restart to unset an effort. Where a resume without a model or effort may bring
back the old one (`HarnessDriver::resume_keeps_settings`: Codex `thread/resume`
reports the thread's saved model and effort and takes no effort parameter; ACP
`session/load` restores the agent's selectors; neither verified live), the
resume that follows a reset selects the catalog's default model and that
model's default effort explicitly while the row keeps holding none. A session
whose restart would lose work or cannot happen (background tasks, delegates,
not resumable, not parkable) keeps running as it is, says so once per wanted
value in a notice that names the actual reason, and is **not** marked applied:
every later turn tries again, and a restart reads the row. Codex's plan-mode
`collaborationMode.settings` carries the chosen `reasoning_effort` with the
model, since the mode's settings stand in for the turn's own. `capabilities.reasoning_effort` false (or `model_select`) makes
the request, and `create_session` with an effort, answer `Unsupported`; the
GUI disables the control with that reason as its tooltip.

**Session speed (Codex only).** `Session.speed` is `normal` (default, including
old JSON rows), `fast`, or `ultrafast`; it survives park, restart and fork. The
capability `Capabilities.speed` exposes the setting without clients branching
on a harness name. Claude's different fast-mode system is explicitly deferred;
Claude and ACP advertise no speed control. `create_session.speed` (optional)
and `update_session_settings.speed` (absent = keep) require the `session.speed`
Welcome feature; the client refuses them locally against older daemons. CLI:
`fleet session set ID --speed normal|fast|ultrafast`; MCP: `fleet_session_set`
`speed`. The GUI shows a shared dropdown beside model and effort only when
both the capability and the daemon feature are present.

For a standalone create with the built-in Antigravity preset, Fleet confirms
explicit effort against the agent's options before it sends the initial
prompt. An effort refusal fails the create. Fleet records the prompt as not
dispatched and rolls back its attachment copies. Other initial prompt
refusals are announced on the session and do not make the session create fail.

Model/speed admission is checked against a snapshot, then compared again under
the actor or cold-row claim before saving. A concurrent model, speed or endpoint
change returns a retryable conflict rather than storing an unvalidated pair.
The session row is updated durably through its actor. The speed reaches
`SessionSpec` on every open and `HarnessSession::set_speed` before the next turn;
a running turn is untouched. Every Codex `turn/start` carries explicit
`serviceTier`: `default`, `priority`, or `ultrafast`. Explicit `default` is
necessary to clear a saved thread's previous priority tier on resume. No retry
or fallback changes a requested speed. A blocked model/effort restart does not
hold back an independent normal/fast speed change. A new ultrafast selection
waits for its validated model; if that model cannot be applied, the turn is refused.

Ultrafast requires an explicit model selection: a resumed Codex thread can
keep a model other than the catalog's current default. It is offered and
accepted only when the selected model affirmatively advertises it in the
signed-in account's `model/list`: `serviceTiers` is authoritative, with `additionalSpeedTiers` as a
fallback only when the modern field is absent. Empty, null, malformed, missing
or unknown-model metadata grants nothing. `ModelInfo.speed_levels` carries the
sanitized choices; neither a model name nor an account-plan allowlist implies
entitlement. Stale or failed catalog reads retain model names but remove
ultrafast; admission waits for the bounded shared refresh when a catalog expires
(`HarnessDriver::models_for_speed`), while pickers keep answering immediately.
`account/updated` invalidates the cache, with generations preventing
an old in-flight lookup from republishing the previous account's facts. An
endpoint-routed session cannot use the native account's tier metadata, so it
only offers normal and fast. Model/speed edits, opens and next-turn boundaries
recheck ultrafast availability and refuse an
unavailable saved selection instead of downgrading it. The GUI keeps such a
saved choice visible as unavailable so the user can select normal or fast.
Permission-only and effort-only edits do not re-admit the retained speed;
unavailable tier metadata must never prevent tightening a running session.
**Permission mode** follows the same wanted-vs-applied model through
`update_session_settings{permission_mode?}` (absent = keep; advertised as the
`update_session_settings.permission_mode` feature, since an older daemon
ignores the field), with two differences. (1) A live session is told **at
once**, from the actor's edit and even mid-turn
(`HarnessSession::set_permission_mode`: Claude's `set_permission_mode`
control request; Codex keeps it for the next `turn/start`, its policy being
per turn; ACP `session/set_mode`), so tightening a runaway turn does not wait
for it to end. (2) Escalation to `FullAccess` is never done in place on a
session that was not opened in it: every harness refuses (`Unsupported`;
Claude only honours `bypassPermissions` when launched with
`--allow-dangerously-skip-permissions`, which fleet passes only to sessions
opened in full access), so the change takes the restart path before the next
turn: parked, then resumed from the row, whose `FullAccess` makes the new
process launch with that flag and the new actor accept the mode. On the
pooled harnesses (Codex, ACP), every raise above what the session's process
has served takes the same restart path, onto a process for the new mode
(§4 *Reach*). Only a
client request writes `FullAccess` to a row; a harness that switches itself
there without it is still failed. A mode the harness does not list in
`capabilities.permission_modes`, or one above a delegated session's parent's
current mode, is refused (`InvalidRequest`). A switch the harness refuses
after accepting it (Claude answering the control request with an error, or
not in time) is taken back: the harness reports the mode it is really in and
the row follows. Lowering a parent does not lower its existing delegates.
The mode is settled before the model and effort on every path (a pending
model reset included), and a looser mode that waits for a restart does not
hold back a model or effort that can switch in place. While a change is
pending the row is not the whole truth, so authorization uses bounds
(`SessionManager::autonomy`): the **ceiling** is the highest of the row's
mode, the mode the harness was last told and the mode the running turn
started in (Codex keeps that one until the turn ends); the **floor** is the
lower of the first two. A peer message needs the recipient's ceiling within
the sender's floor, and a delegate's mode is capped at its parent's floor.

### Pooling / process cost (measured: an idle `claude` ≈ 200–290 MB RSS)

| Harness | Process model |
|---|---|
| Claude Code | 1 `claude` process per *active* session (stream-json in/out). Idle sessions are **parked** after an idle timeout (process exits; resume via `--resume <id>`), unless they hold pending approvals/background tasks. |
| Codex | `codex app-server` pool keyed by immutable spawn profile (binary, resolved to its install path on Unix, permission mode, env, endpoint, config overrides). Many threads share one process. Park unloads with `thread/archive`. If the unload is not confirmed, the thread is quarantined and the process drains (other threads keep running). Fleet retires the process if the connection closes, the unload and the session's turn end are both unconfirmed, or Fleet cannot safely quarantine the thread. Resume reloads the conversation and unarchives it when needed. A process drains if its floor falls below its mode (§4 *Reach*). When a person sends a plain message to an idle session, Fleet checks whether the session's configured program now resolves to another program file (path, device or inode). If it does, the session warns once per live generation (`harness_install_stale`, kept in the transcript) and keeps its process: Fleet does not renew the session automatically. A send that reopens the session for plugins or settings starts the current install and gives no warning. To use the current install, park the session, then send a message or resume it. A missing or unreadable program counts as no change. A lookup that does not answer within the harness call time limit gives no warning for that send; a later send checks again. |
| ACP | Adapter process pool keyed by `(agent, version, permission mode, env, endpoint)`; one active session per process; `session/load`/`resume` when supported. A process whose floor falls below its mode drains (§4 *Reach*). |

**SessionManager** enforces admission control: global cap on live child
processes, cap on concurrently *starting* sessions, per-harness semaphores,
memory-pressure parking (LRU idle sessions first), and an admission queue —
excess work waits, it never thrashes. The live cap is a pool with two queues
(`sessions::pool`): starts a person or a client asked for wait first, oldest
first, until their request's deadline; starts the delegation broker makes for
its delegates wait after them, oldest first across every tree, with no
deadline (§9 "Slots"). Waiters never look for room themselves: one reclaimer
task parks the least recently active idle session while a start waits for
room (at most 16 at once, re-checking each second while nothing can be
parked; never while nobody waits), and a freed permit goes to the pool's next
waiter. When room is wanted, nothing can be evicted, and no live session
will free its permit by itself for at least a second without a break (none
is opening, closing, being parked, or running a turn that waits only on its
agent, or idle with nothing holding it but reported not parkable by its
harness within a second of its last activity, as it may be settling after a
turn (a harness may refuse for longer, for a scheduled wake-up, and then the
session counts as staying); each is idle, background work or no resume
included, or blocked on a person's approval or question; and no turn started
or ended meanwhile, which restarts the clock), the reclaimer parks one idle,
parkable top-level tab that only the broker pins (it waits for its
delegates) as a last resort: those tabs would otherwise wait for ever for
delegates that wait for them. It
picks the tab a person was at least recently (a client opened it, a person's
turn started on it, a person created or reopened it; never since it went
live, first), then the least recently active; never one with a turn in
flight or background work, or one that cannot resume (if only such tabs are
left, the queue waits for a session to end or a person). An async question
left unanswered does not count as blocked: its turn ends by itself. Its
reports wait for its person's next turn, which resumes it: a report never
resumes a person's tab, even when it was parked between being read as live and
the turn being sent (`resume_and_start` refuses; the report is held for that
turn). An authorized explicit socket send or default peer wake can reopen a
parked top-level session. Passive mail and held delegate reports wait for a
turn on that tab. A peer message to a stopped session returns an error. The
starting slots (`max_starting`)
are a pool of the same kind with the same two lanes (and no eviction), so a
person's start does not wait behind delegates admitted together; a start that
waits out its deadline there is refused saying so, not with the live-session
message. Grants are O(log n) in the waiters, an idle pulse wakes one task, and
the live cap is resized live, read under the pool's lock so the last of two
racing changes wins (`max_live_sessions`, §9 "Limits"). A session with background work
(`HarnessEvent::BackgroundWork`), pending approvals, or no resume handle is
never evicted or idle-parked. The daemon vets approval decisions against the
options the harness offered (unknown option → `InvalidRequest`; the offered
option's effect replaces the client's), persists harness-reported permission
mode changes, and fails any session whose harness escalates to `FullAccess`
without its row saying so when it was opened (a client raising a session to
full access restarts it in that mode; see "Model and effort").

**Backpressure** end to end: child stdout reader → bounded channel → session
actor (parses, normalizes, coalesces deltas) → store writer (bounded) and
event bus (bounded, lanes). Readers never block on slow subscribers; deltas
coalesce, lifecycle events reset lagging subscribers. A store writer that falls
behind defers the actors' timed item flushes instead of stalling them (see §5);
the durable points (tool call done, turn end, close) still wait for the commit.

### Session credentials in harness processes

`SessionSpec.credential` carries the session's credential (§4, "Callers").
Each harness puts it only where it reaches that session's processes alone,
never into a pooled process's spawn environment, since that would split the
pool per session:

| Harness | Where | Attribution |
|---|---|---|
| Claude | the per-session `claude` process env, set after `SessionSpec.env`; inherited by Bash tool shells and stdio MCP servers | exact |
| Codex | the thread's `config` override `shell_environment_policy.set.FLEET_SESSION_CREDENTIAL` on `thread/start`, resume and fork (redacted in logs) | exact for shells, if Codex honours the override (the fake app-server proves only that it is sent); MCP servers run per pool process → agent, session unknown |
| ACP | none (pooled, and ACP has no per-session env) | agent, session unknown |

The daemon's part of `SessionSpec.env` sets `FLEET_SESSION_HOME` (its data
root) and removes any inherited `FLEET_SESSION_CREDENTIAL`. Both are the same
for every session, so the pool key does not change. `HarnessSession::os_pid`
reports the process that serves a session: the `claude` process, the Codex
app-server, or the ACP adapter. The daemon maps that pid to its sessions while
the session is open. Supervised children keep their own process group
(`process_group(0)`; a per-spawn `setsid` would force `fork`). The spawn setup
sets the default disposition for each of `SIGHUP`, `SIGINT` and `SIGQUIT` that is ignored. Exec resets a signal that has a handler.
The children share fleetd's Unix session: the one it leads when a client
started it with `--detach`, or the one it shares otherwise (§4, "Callers").

### Claude Code adapter (stream-json; see `docs/research/claude-stream-json-protocol.md`)
`claude --output-format stream-json --input-format stream-json --verbose
--permission-prompt-tool stdio --thinking-display=summarized
[--resume <id> | --session-id <uuid>]
[--model …] [--permission-mode …] [--plugin-dir <root>]… [--setting-sources …]
[--mcp-config <json> --strict-mcp-config]`. `initialize` control_request
registers hooks + `sdkMcpServers`. Fleet tools and admitted managed stdio servers use MCP messages on the SDK channel. Permissions via
`can_use_tool` control requests. Byte-level `\n` framing (never split on
U+2028), line cap 64 MiB, no reliance on JSON key order, unknown message
types tolerated.

**Full-access permissions.** `FullAccess` is unattended authorization: the Claude
engine answers every `can_use_tool` except `AskUserQuestion` immediately with
`{behavior: "allow", updatedInput: <the original input>}`. It creates no pending
approval and forwards no permission suggestions (in particular no user/project
settings writes). A structured `permission_auto_approved` info log identifies the
session, CLI request and tool. The adapter's success notice stays internal and
does not enter the session event journal. Questions, including an unparseable
`AskUserQuestion` input, still go to the person. `Ask`, `AcceptEdits` and `Plan`
retain their approval flow, including plan-mode writes and `ExitPlanMode`
(which a delegate's daemon denies, see
"Plan mode"). A requested tightening disables auto-approval
as soon as the engine receives the mode command, before its acknowledgement.
Cancellation takes precedence: the Claude handle marks interruption before
queuing it, the engine denies late/stale permissions without creating a new
turn or an approval, and a queued response becomes cancellation after a stop.
The daemon likewise remembers the interrupted turn until its end and cancels
late or orphaned blocking approvals across every adapter. Pending responses
remain visible until `ApprovalResolved` but are marked in flight; an adapter's
`UnknownRequest` after withdrawal is benign.

The daemon enforces the same rule for the tool approvals that reach it from
Claude and Codex. A `FullAccess` Claude session allows eligible requests in its
own engine first (see "Full-access permissions" above). The ACP adapter decides
automatic allows itself (`HarnessSession::answers_automatically`), under its
turn lock (see "Permission model (ACP)"). The daemon uses the session's
client-authorized mode and answers only with an offered allow-once option. It never picks a persistent grant (allow-always) on
its own: such a grant could outlive full access inside the harness after a
lowering. A request whose only allow is persistent waits for a person, like any
approval (a delegate's shows `NeedsYou` on its parent). Claude and Codex always
offer allow-once; an ACP agent chooses its options. A question is never
permission. An adapter that offers no allowing option is cancelled with an
explicit warning; a failed response stops the session with a transcript error
instead of a prompt. The automatic allow is checked again where the adapter
commits it (`HarnessSession::respond_checked`, the authority-epoch pattern). The
authority epoch counts mode reports: the event sink moves it when a harness hands
it a `PermissionMode` report, before the report is queued
(`EventStream::mode_reports`), and the daemon decides under the count of reports
it has handled. An adapter checks the epoch at its synchronous commit point. If it
moved, nothing is sent, and the daemon cancels the request at once
(`permission_auto_withdrawn`); it is never shown again, also when the harness
answers that cancel `UnknownRequest` (it holds no such open request, so nobody
could answer it there). If that cancel fails otherwise, the request is shown to
the person with `permission_cancel_failed`; it is never logged as cancelled. While a permission mode edit for the session is received but not yet
applied (a per-session count raised when the edit is queued and lowered once the
actor applied it), the daemon proposes no automatic allow: the request goes to the
person with `permission_needs_person`, as does one the harness refuses with
`NeedsPerson` or `Unavailable`.
Automatic authority is monotone within one harness connection (see "Permission
model (ACP)"): switching to full access does not answer requests already pending,
and full access set during a connection grants automatic allows only after the
restart before the next turn (`permission_mode_deferred`). Tools the daemon
routes by its own policy (`fleet_harness::DAEMON_ROUTED_TOOLS`: `AskUserQuestion`,
a delegate's `ExitPlanMode`) reach the daemon, except for Antigravity FullAccess
permission requests. Actual question forms still require a person.
A successful auto-approval publishes neither an `AwaitingApproval` state
transition nor a `permission_auto_approved` notice. The daemon logs its
automatic decisions. Logs omit tool input, prompts, paths and permission
suggestions. Tool items still contain the tool input.

`get_session_detail` supplies the live pending approval snapshot independently of
the bounded journal. CLI `session show` lists each `req_` id in text and adds
`pending_approvals` to its otherwise unchanged session JSON object; MCP
`fleet_session` lists `pending_approvals[].request`. The CLI approval commands use
that snapshot first. Older daemons fall back to journal replay, which cannot
recover requests the journal has already evicted.

**2026-11-06 incident evidence.** The read-only live daemon reported build
`e96bd9d549`; its launch planner already passed both
`--permission-mode=bypassPermissions` and `--allow-dangerously-skip-permissions`
for full-access launches, through the shared open path used for delegates and
resumes. The affected delegate's row says `full_access`; its fleet transcript
retains the multiline Bash/heredoc/brace-group call and denial after interruption.
Its native Claude transcript, read without modification, confirms
`permissionMode: bypassPermissions` at 2026-11-06 23:30:48 UTC, before the affected
call at 23:31:45 UTC, and again after interruption. The result is classified
`toolDenialKind: user-rejected`; the tool ingestion metadata carries only `cwd`.
Neither transcript retains the raw `can_use_tool` reason, suggestions, blocked
path, or historical process argv, so their exact values cannot be recovered. The scripted heredoc fixture is a reproduction of the protocol
failure, not a claimed capture of those missing fields.

Claude Code 2.1.316 is installed. Anthropic documents that bypass still consults
the host for explicit ask rules, interaction tools, critical-path removals and
commands flagged `Dangerous rm operation not ruled out` (even with no `rm` in
them), and some outside-directory read checks. Parser uncertainty is a likely
explanation for this command shape, not a recovered incident reason.
[SDK permission evaluation](https://code.claude.com/docs/en/agent-sdk/permissions)
and [permission-mode exceptions](https://code.claude.com/docs/en/permission-modes#the-dangerous-rm-operation-not-ruled-out-prompt)
are the upstream evidence. Ordinary protected-path writes are bypassed in this
version, so they alone do not explain the incident. The upstream
`CLAUDE_CODE_EVEN_MORE_DANGEROUSLY_SKIP_PERMISSIONS` opt-out explicitly has no
effect with a permission-prompt tool/callback: fleet keeps stdio for questions
and handles residual permissions itself. No live model call is needed in CI.

**Thinking.** Opus 4.7 and later default to the "omitted" thinking display:
`thinking` blocks carry only a signature, the `thinking_delta`s are empty and
every reasoning item is blank (live, 2.1.316: `message_start.thinking_display`
was `"updates"`, and 252 of 314 reasoning items in one Opus session were
empty). `--thinking-display=summarized` (hidden from `--help`; both Agent SDKs
pass `thinking.display` this way) streams the summary as `thinking_delta`s.
Thinking tokens are billed the same either way; the summary adds no output
tokens (67 vs 72 in a matched pair of runs). An effort change in place
(`apply_flag_settings`) keeps the display. Haiku accepts the flag too.

**Setting sources.** `--setting-sources` decides what Claude Code reads from the
person's files (checked live against `claude` 2.1.316 with `-p`, haiku, one turn, in
scratch folders): `user` is `~/.claude` (settings with hooks, permission rules and enabled
plugins, the user's skills, the global `CLAUDE.md`), `project` is the repository's
`CLAUDE.md`, `.claude/skills` and `.claude/settings.json`, `local` is
`.claude/settings.local.json` and `CLAUDE.local.md`. With none (the default) a
fleet-run agent ignores the repository's instructions and skills. Loaded settings run
inside fleet sessions: a `PreToolUse` hook that answers `allow` and a local allow rule
both approved a Bash call that fleet's `default` mode would otherwise have asked about
(the CLI never consulted the prompt tool), so the GUI and the skills warn about it; a
settings `permissions.defaultMode` (`bypassPermissions`, `acceptEdits`, project or
local) did **not** override fleet's `--permission-mode`. (A project allow rule was not
honoured in a folder Claude had not been told to trust; fleet does not rely on that.)

The set in force is resolved by the daemon at **every launch** (new session, resume,
restart after a model or mode switch, broker delegate: all go through
`sessions::open`), first match wins: the choice a client stored
(`set_claude_setting_sources`, `kv` key `claude.setting_sources`, §5), else
`config.toml`'s `[claude] setting_sources`, else none. It travels in
`SessionSpec::setting_sources` (`Some` for Claude sessions only; `None` means the
driver's configured default), so the Claude adapter stays free of daemon knowledge
and the driver needs no shared mutable setting: a per-launch value is what makes "applies
to processes started after the change" true by construction, and it costs one copy
under a lock per launch. A process that is already running keeps its flags until it
next starts; fleet never restarts a live session for this. fleetd never writes
`config.toml`: forgetting the stored choice is how a client goes back to it.

**Background work.** `system/background_tasks_changed` is the full set of live tasks
(replace semantics; `task_id`, `task_type`, `subagent_type?`, `description`,
`parent_task_id?`, `ambient?`; `references/claude-agent-sdk-ts/package/sdk.d.ts`).
Housekeeping (`ambient`) tasks are left out; the rest become
`HarnessEvent::BackgroundWork { tasks }` whenever the set changes (a repeat is not
news), with `local_bash`/`monitor` as `shell`, `local_agent` as `agent`,
`local_workflow` as `workflow`, anything else `other`. The CLI sends no start time
and no output path for a live task (the output file arrives only on the finishing
`task_notification`), so `started_at` is the first report. The daemon's session
actor puts the set on the row, keeps the first `started_at` of a task id, and blocks
parking and eviction while it is not empty. If the agent exits with tasks still
listed, the set is cleared before the terminal state is published and a
`background_work_ended` notice says which. Fleet cannot know more than the CLI does:
a top-level session that is idle with tasks for a long time stays that way.
A delegate's logical run instead has the bounded background wait described in §9.
*Not wired (deferred):* `stop_task` (a control request that stops one task) and
`get_task_output` (the last 8 KiB of a shell task's output) would give the drawer a
per-row Stop and an output view.

**Questions.** `AskUserQuestion` arrives as an ordinary `can_use_tool` request (in
every permission mode). The adapter shows it as `ApprovalSubject::Questions`
(blocking; ids are the question texts, every choice takes "other"; an input it
cannot key, such as two questions with the same text, stays a tool permission)
and answers `Decision::Answers` by **allowing** the call with `updatedInput` = the
input plus `answers` (picks joined with `", "`, a skip as its placeholder text,
`(skipped)`) and `annotations` (`notes`, the picked option's `preview`, and
`unanswered` only when `system/init.capabilities` lists
`ask_user_question_unanswered_v1`, which a strict older host refuses). A withdrawal
is the usual deny-and-interrupt. The tool call row is the transcript record.
Verified live against 2.1.316 (`docs/research/questions.md`); the native tool is
not replaced or disabled.

### Codex adapter (app-server; schema in `references/codex-app-server-schema`)
JSON-RPC over stdio, LF-delimited, `jsonrpc` field omitted. `initialize` →
`initialized` → `thread/start|resume` → `turn/start|steer|interrupt`;
`turn/completed` is the only authoritative turn end. Approvals arrive as
server requests. Fleet tools via dynamic tools (preferred) or MCP HTTP; a
resumed thread keeps (and is served) the dynamic tools it was started with (§9).
Thread-scoped config (`model_provider`, `model_providers.<id>.*`) for
endpoint routing. One builder applies the daemon's app-server environment
policy to session and model discovery profiles. After any thread waits, pool
selection uses the current policy. Each synchronous start applies the current
set under its read lock, including supervisor retries. The lock ends at the OS
spawn call, before pipe registration, cleanup waits, or retry delays. Profile
identity includes the environment edits used at selection. The set grows for
the daemon's lifetime and holds names, not values. Gateway endpoint and proxy
saves and gateway routes add names
before writing or registering. Diagnostics for direct endpoints add no names.
Failure, cancellation, and removal do not drop names. Startup rebuilds the set
from valid configuration and stored profiles, including valid account-proxy
client-key and management-key names even when a proxy supplies no selectable
profile. A reserved key reference does not cancel removal of the other key.
The daemon binds this set to every driver before session recovery. Neither step activates a route.
Startup warns and ignores unreadable or invalid stored rows,
and warns and skips configured gateway or proxy entries that name reserved variables.
A skipped entry still shadows its profile names. Lookups for those names fail and
refer to the startup warning. Any configured proxy still shadows the stored proxy,
even if the names differ and the daemon skips the configured proxy.
Gateway credentials and both account-proxy keys (client and management) cannot
use an `env:` reference to a reserved process name. The reserved names are `FLEET_SESSION_HOME`,
`FLEET_SESSION_CREDENTIAL`, `FLEET_ENDPOINT_API_KEY`, `PATH`, `HOME`, `CODEX_HOME`,
`USER`, `SHELL`, `TMPDIR`, and `LANG`. The removal policy leaves them alone.
Codex, Claude (including model discovery), and ACP processes do not inherit
variables named by a gateway credential or a proxy client or management key,
even for sessions with no endpoint. The filter leaves explicit session values
and explicit ACP agent or preset values in place. Session edits take precedence
over agent or preset values. The Claude help probe starts with the minimal Claude
environment and applies the same removal set. ACP pool selection cannot reuse
a process from before the set grew. Until confirmed reap, that process still
counts against its original placement key, not against other placement keys.
After removing or changing every entry that names the variable, restart the
daemon to restore normal inheritance.

On Unix, if the inherited `PATH` is set and nonempty, Fleet appends `/opt/homebrew/bin` and `/usr/local/bin` to it for Claude, Codex and ACP harness launches. Fleet skips each directory that is already in `PATH`. Explicit launch overrides can still replace or remove `PATH`.

| Daemon environment source or carrier | Does this source add a name to the bound set? | Explicit delivery: what is kept, where, and for whom | Default inheritance **before** removal (not explicit delivery) | Scope in PR 259 |
|---|---|---|---|---|
| Ambient daemon environment; default `SessionSpec.env_inherit` (`crates/fleet-harness/src/spi.rs:143`, `crates/fleet-daemon/src/sessions/open.rs:1342`) | No. Reading a name is not registration. At this revision the kernel binds the endpoint service's set (`crates/fleet-daemon/src/kernel.rs:905`). A **No** below does not undo another source's **Yes** for the same name. | None. Session `MinimalPlus` and `All` expand inheritance, not the explicit assignment list; neither defeats removal for real providers. Claude help does not use the session override. | **D(n)** in this table means: for the actual source name *n*, Codex uses the safe list plus its exact names and prefixes (`crates/fleet-harness-codex/src/process.rs:99`); Claude session and help use the safe list plus Claude's exact names and prefixes (`crates/fleet-harness-claude/src/launch.rs:82`, `crates/fleet-harness-claude/src/help.rs:68`). ACP uses the safe list plus its preset patterns (`crates/fleet-harness-acp/src/env.rs:55`, `crates/fleet-harness-acp/src/agents.rs:50`): Claude ACP adds the Claude/Anthropic prefixes, Codex ACP adds the Codex/OpenAI prefixes, Antigravity and an unconfigured custom agent add none. The common list is `crates/fleet-proc/src/spec.rs:9`. Without a configured name there is no unconditional provider yes/no. | in 259 |
| Process environment classes: common OS names, network proxy/certificate and XDG names, native provider prefixes (`crates/fleet-proc/src/spec.rs:9`, `crates/fleet-harness-codex/src/process.rs:27`, `crates/fleet-harness-claude/src/launch.rs:45`, `crates/fleet-harness-acp/src/agents.rs:50`) | No by class. Only a separately registered reference adds a name. | Ambient copies, not explicit assignments. A proxy URL used by the **process** is distinct from an account-proxy key reference. | Common safe names: all. Listed network/XDG names: native Codex and both Claude paths; the additional Node CA name: both Claude paths. Provider prefixes follow the corresponding native provider and matching ACP preset; unrelated names match none. | in 259 |
| Fake harness process mode (`crates/fleet-harness/src/fake.rs`) | No. The optional child does not apply the set. | The optional child gets the session edits, including the build environment. The fake harness starts no child by default. | The optional child uses the safe environment list. It is not one of the four provider paths. | updated for ferric |
| macOS Keychain lookup helper: `/usr/bin/security` (`crates/fleet-daemon/src/secrets.rs:238`, `crates/fleet-daemon/src/secrets.rs:518-525`) | No. Applying the set to this helper is tracked work. | Fleet passes the service and account as arguments, not environment assignments. | The helper inherits the daemon environment, independently of provider selectors. | tracked: open follow-up |
| macOS ACP plugin-folder helpers: `/bin/chmod` and `/bin/ls` (`crates/fleet-harness-acp/src/session.rs:2620`, `crates/fleet-harness-acp/src/plugin_dir.rs:292-293`, `crates/fleet-harness-acp/src/plugin_dir.rs:308-309`, `crates/fleet-harness-acp/src/plugin_dir.rs:345-347`) | No. Applying the set to these helpers is tracked work. | Fleet passes the path and ACL options as arguments, not environment assignments. | The helpers inherit the daemon environment, independently of the ACP agent's selectors. | tracked: open follow-up |
| Gateway endpoint `auth.bearer.secret` or `auth.api_key.secret`, configured or stored (`crates/fleet-core/src/endpoint.rs:94`, `crates/fleet-daemon/src/endpoints.rs:341`) | Yes for a valid, nonreserved `env:` source name. Startup, save and route activation collect it; names persist for the daemon run. | Daemon resolves upstream auth. Only the selected session gets its loopback route and local credential, not an assignment of the upstream value. See the routed-open row for a same-name session edit. | D(n); the bound set removes the inherited value on all four paths. | in 259 |
| Direct endpoint, same two auth fields (`crates/fleet-daemon/src/endpoints.rs:341`); static endpoint `headers` (`crates/fleet-core/src/endpoint.rs:151`) | No. Direct auth is not a gateway source; a literal header is not an env reference. | For direct routing the selected adapter receives the resolved URL/auth and supported headers, in its endpoint mapping. Gateway static headers stay upstream. | D(n) for a direct env source; no source name for literal headers. | tracked: open follow-up |
| Configured account proxy `client_key`, including a shadowed or unselectable connection (`crates/fleet-daemon/src/endpoints.rs:231`, `crates/fleet-daemon/src/endpoints.rs:795`) | Yes for each valid nonreserved env name, independent of the other key. | Proxy client uses the value upstream; session receives local route auth, not the client key. | D(n), then removal. | in 259 |
| Configured account proxy `management_key` (`crates/fleet-daemon/src/endpoints.rs:234`, `crates/fleet-daemon/src/endpoints.rs:249`) | Yes under the same rule as `client_key`. | Proxy management operations only; no provider or per-server assignment. | D(n), then removal. | in 259 |
| Saved proxy connection `key_ref`, including the client RPC `key` (`crates/fleet-protocol/src/routing.rs:319`, `crates/fleet-daemon/src/endpoints/account_proxy.rs:67`) | Yes for the valid client env reference; the saved format has no management-key field (`crates/fleet-daemon/src/endpoints/account_proxy.rs:668`). | Same client/route split as configured proxy. | D(n), then removal. | in 259 |
| Account-proxy save preflight (`crates/fleet-daemon/src/endpoints/account_proxy.rs:654`, `crates/fleet-daemon/src/endpoints/account_proxy.rs:671`) | No at preflight. A successful save enrolls the reference later; a failed check does not enroll it. | Only the proxy check uses the candidate key. | D(n) unless another source has enrolled the name. | tracked: open follow-up |
| Managed MCP `transport.http.headers[header]` slot (`crates/fleet-core/src/mcp_servers.rs:162`, `crates/fleet-daemon/src/mcp_servers.rs:393`) | No for an env source. The header name is not a daemon variable. | Selected server's HTTP headers via MCP delivery; for OAuth, upstream headers instead go to the daemon's route (`crates/fleet-daemon/src/mcp_servers.rs:432`). | D(n) for the source. | tracked: open follow-up |
| Managed MCP `auth.bearer.secret` (`crates/fleet-core/src/mcp_servers.rs:193`, `crates/fleet-daemon/src/mcp_servers.rs:398`) | No for an env source. | Selected server's Authorization header via MCP delivery; not a provider-wide auth assignment. | D(n) for the source, independently of server selection. | tracked: open follow-up |
| Managed MCP `transport.stdio.env[destination]`: **slot source**, not destination (`crates/fleet-core/src/mcp_servers.rs:155`, `crates/fleet-daemon/src/mcp_servers.rs:370`) | No, even for `SecretSlot::Ref(env:n)`. The catalog enumerates this and the next three slot kinds at `crates/fleet-core/src/mcp_servers.rs:522`; resolving a slot does not register its source. The catalog accepts reserved env references (`crates/fleet-core/src/mcp_servers.rs:630`); reserved-name handling for existing and new entries is tracked with this policy. | Only the selected server spec gets the resolved value under its configured destination. **MCP delivery** below means Codex thread config (`crates/fleet-harness-codex/src/driver.rs:1209`), or ACP session protocol when supported (`crates/fleet-harness-acp/src/session.rs:2743`). No server spec goes to help. | D(n) applies to Codex and ACP in these four managed slot rows. For Claude, Fleet passes resolved managed stdio values only to the corresponding server process. Fleet omits environment variables referenced by selected managed servers from the Claude launch environment. | tracked: open follow-up |
| Managed MCP `auth.oauth.client_secret` (`crates/fleet-core/src/mcp_servers.rs:205`, `crates/fleet-daemon/src/mcp_servers/auth.rs:542`) | No for an env source. The public `client_id`, scopes and callback are not env references. | Only the daemon OAuth client resolves the configured client credential. The selected server gets a session route for Codex or ACP; its bearer is not the client secret (`crates/fleet-daemon/src/mcp_servers.rs:407`). | D(n) for Codex and ACP, independently of server selection. | tracked: open follow-up |
| MCP stdio `command` and `args` (`crates/fleet-core/src/mcp_servers.rs:459`, `crates/fleet-daemon/src/mcp_servers.rs:377`, `crates/fleet-harness-claude/src/launch.rs:326`) | No. These strings are not secret slots. | Fleet passes them to the selected server configuration. Expansion by Claude for inline `--mcp-config` is unverified. | D(n) for a name available in the child; no separate daemon lookup. | tracked: open follow-up |
| `SecretRef` backend and managed `SecretSlot::{Stored,Unset}` (`crates/fleet-daemon/src/secrets.rs:103`, `crates/fleet-daemon/src/secrets.rs:275`, `crates/fleet-daemon/src/mcp_servers.rs:476`); vault seal key (`crates/fleet-daemon/src/secrets/sealed.rs:192`) | No by themselves. Only `env:` identifies a daemon variable. `file:` and `keychain:` identify external storage; a stored slot uses its derived vault key; unset supplies nothing. | Resolved value follows its owning field above. Vault seal keys, generated OAuth registration credentials and stored grants are not provider env assignments (`crates/fleet-daemon/src/mcp_servers/auth.rs:1403`). | D(n) only for `env:`; no ambient name for the other sources. | in 259 |
| Imported MCP definitions: ordinary `env_vars`/headers and wrapper migration placeholders (`crates/fleet-import/src/canopy/mcp.rs:394`, `crates/fleet-import/src/canopy/mcp.rs:1049`, `crates/fleet-daemon/src/import/exec.rs:736`) | No independent registration. Ordinary import withholds values; accepted whole-value wrapper references become managed slots, as above. | No value at import; once configured, selected-server MCP delivery. | D(n) for a retained env reference; none for an unset slot. | tracked: open follow-up |
| Plugin MCP manifest stdio `env`, HTTP `headers` and URL; plugin-root substitution (`crates/fleet-plugins/src/mcp.rs:39`, `crates/fleet-daemon/src/plugins.rs:2186`) | No. These are config strings or a Fleet-supplied root, not `SecretStore` lookups. | Selected plugin servers join managed specs (`crates/fleet-daemon/src/sessions/plugins.rs:341`). MCP delivery uses literals; the standalone Codex projector can also lift a literal bearer into a generated env assignment (`crates/fleet-plugins/src/mcp.rs:425`). | No ambient source for literals or generated names; D(n) only for an independent ambient variable. | in 259 |
| Daemon `agent_env` and session `SessionSpec.env`; includes routed opens and forks (`crates/fleet-daemon/src/config.rs:487`, `crates/fleet-harness/src/spi.rs:107`, `crates/fleet-daemon/src/sessions/open.rs:421`, `crates/fleet-daemon/src/sessions/fork.rs:681`) | No. An assignment/removal is not a reference. | Codex protects explicit session literals at selection and spawn (`crates/fleet-harness-codex/src/process.rs:199`, `crates/fleet-harness-codex/src/process.rs:362`); Claude uses final launch edits (`crates/fleet-harness-claude/src/driver.rs:216`); ACP applies session edits over agent values (`crates/fleet-harness-acp/src/connection.rs:73`). Routed opens and forks pass the configured edits unchanged. The driver filters inherited values at spawn; it receives no removal edit for the selected source. Help gets no session edits. | D(n) for an ambient value; a literal assignment does not require a match. | in 259 |
| Codex `extra_env`, process config overrides and thread config (`crates/fleet-harness-codex/src/driver.rs:99`, `crates/fleet-harness-codex/src/driver.rs:182`, `crates/fleet-harness-codex/src/driver.rs:943`) | No. Configuration can name a child variable without making it a daemon secret source. | `extra_env` is a driver-wide base edit, including for discovery; unlike a session literal it is subject to removal. Config overrides are delivered as config, not read from the daemon env by Fleet. | D(n) for the independent ambient value. | in 259 |
| ACP custom agent `env`, registry package/target `env`, and built-in preset values (`crates/fleetd/src/config.rs:362`, `crates/fleet-harness-acp/src/registry.rs:88`, `crates/fleet-harness-acp/src/registry.rs:384`, `crates/fleet-harness-acp/src/agents.rs:246`) | No. These assign configured values, not values fetched by name. | ACP spawn keeps agent values then applies launch edits. This also applies to fork cleanup; a literal is not an inherited value. | D(n) for the ambient name; explicit ACP values need not match the preset. | in 259 |
| ACP inheritance selectors in the Rust driver API (`crates/fleet-harness-acp/src/agents.rs:252`, `crates/fleet-harness-acp/src/env.rs:42`) | No. Selecting names to inherit does not enroll them or exempt them from removal. | No explicit injection. Operator `[[acp.custom]]` accepts literal `env`, not `env_inherit` (`crates/fleetd/src/config.rs:353`). Registry npm conversion derives selectors from the preset ID (`crates/fleet-harness-acp/src/registry.rs:377`); binary-target conversion does not (`crates/fleet-harness-acp/src/registry.rs:398`). Child reuse requires the generation applied at successful OS start (`crates/fleet-proc/src/supervisor.rs:76`, `crates/fleet-harness-acp/src/connection.rs:507`). | ACP uses the common list plus applicable preset or Rust API selectors. | in 259 |
| Resolved endpoint destination names: Claude mapping, Codex process env/thread header, ACP preset or `Vars.{base_url,bearer,api_key}` (`crates/fleet-harness/src/endpoint.rs:152`, `crates/fleet-harness-codex/src/driver.rs:948`, `crates/fleet-harness-acp/src/agents.rs:109`) | No for a destination. Enrollment depends on the upstream **source**. | Selected sessions receive direct endpoint values or gateway-local values via these mappings. Gemini routing applies its required edits last (`crates/fleet-harness-acp/src/driver.rs:399`). These are not lookup keys for daemon env. | D(n) for any same-name ambient variable; explicit route delivery is independent. | in 259 |
| Fleet session home/credential and endpoint credential destination; reserved process names (`crates/fleet-core/src/session_credential.rs:12`, `crates/fleet-harness/src/endpoint.rs:298`, `crates/fleet-daemon/src/sessions/open.rs:1359`) | No. Reserved names cannot serve as gateway/proxy env sources. | Open replaces the home chain and drops the ancestor credential; Claude sets its own session credential (`crates/fleet-harness-claude/src/launch.rs:378`); Codex sets it on the thread's shell, not the shared app-server (`crates/fleet-harness-codex/src/driver.rs:1155`). The MCP session-route bearer and daemon HTTP MCP token file are separately minted, not env references (`crates/fleetd/src/mcp.rs:73`). | Common safe names: all. Codex home: Codex and Codex ACP. Fleet-specific names: none by default. | in 259 |
| Standalone MCP client configuration, including a native client's `bearer_token_env_var` (`crates/fleet/src/cli.rs:2290`), versus managed MCP catalog input (`crates/fleet/src/cmd/mcp_server.rs:929`) | No. A native client can name a variable in its own configuration; Fleet does not import it into the bound set. Catalog add/edit parses references into the four managed slots above. | A standalone client supplies its own auth. Fleet does not inject an external client's environment when serving its HTTP/stdio endpoint. | No daemon inheritance for an external client. For a Fleet-spawned provider, any ambient name is subject to D(n). | in 259 |
| Claude launch metadata, entrypoint, working directory, generated MCP env (`crates/fleet-harness-claude/src/launch.rs:351`) | No. They are generated or assigned by the launch builder. | Claude session applies endpoint edits, generated MCP edits, session edits and its credential in order. The help probe receives no launch edits. | D(n) for same-name ambient values; generated MCP names match no default. | in 259 |
| Build configuration `[agents.build]` (`crates/fleetd/src/build_guard.rs`) | No. These settings control builds. | Fleet passes ferric's build environment to sessions and Codex model discovery. The Claude Bash environment file restores those settings. Claude help does not get the build edits. | The provider removes inherited gateway and proxy secrets. The build guard also removes stale build variables. See [Agent build guard](#agent-build-guard-agentsbuild-fleetdbuild_guard). | updated for ferric |
| GitHub helper auth and Git subprocess environment (`crates/fleet-github/src/auth.rs:81`, `crates/fleet-git/src/runner.rs:491`) | No. Fleet requests a token from the `gh` helper; it does not take a caller-selected env reference. Git applies its own removals, fixed env and command/runner overrides. | Helper environment and returned token are not provider injections. Git-specific assignments apply to Git children only. | Conventional GitHub token and SSH agent socket names: none of these provider defaults. Other helper names follow D(n). | in 259 |
| Runtime locations and controls: daemon home, executable/path search, logging, initialize timeout, reaper choice and vault **mode** (`crates/fleet-daemon/src/config.rs:81`, `crates/fleetd/src/config.rs:521`, `crates/fleetd/src/config.rs:774`, `crates/fleetd/src/logging.rs:31`, `crates/fleet-proc/src/reaper.rs:55`, `crates/fleetd/src/main.rs:183`) | No. These select behavior or a path; the vault mode is not key material. | No session injection from these reads. The explicit build path and session-home chain have separate rows. | Path and home: all; Fleet-specific control names: none by default. | in 259 |
| Import roots, client daemon discovery and build-time identity (`crates/fleet-import/src/source.rs:45`, `crates/fleet-client/src/spawn.rs:62`, `crates/fleet-client/src/options.rs:263`, `scripts/build-id.rs:32`) | No. Import reads directory overrides; client reads locate/start the daemon. Cargo/build-script variables are compile-time inputs, not runtime credential references. | None from these reads. Likewise UI preferences, benchmark/live opt-ins and test-only variables do not define a daemon-to-provider config source. | Home/path: all. Import-specific and Fleet client/build controls: none by default. | in 259 |

Fleet does not set `CODEX_HOME` by default. Plugin history carryover uses the
home reported by the running Codex connection at `initialize`, not the pool's
selection profile. If the server reports no home or an empty home, carryover
fails without starting a replacement thread.

When a session closes, fleet caps `thread/archive` at 2 s.
This cap applies to park, stop, and daemon shutdown, independently of the normal
RPC timeout. An archive error or timeout on an open connection quarantines
the thread: the process drains and takes no new placements, its
other threads keep their turns, the archive request goes on in the background,
and a resume, fork or transition of the thread waits in `Pool::await_release`
(at most `release_wait`, 60 s, then a retryable `unavailable`) until the old
process confirms the archive or has stopped. The pool keeps every stop in
progress known, so `Pool::shutdown` waits for drained processes too. A
retirement closes the pooled connection with the shutdown reason and removes
the process from placement. It happens when the connection already closed, or
when the unload is not confirmed and Codex has not confirmed that the closing
session's own last turn is over (nothing else could end that turn). If archive
fails and Fleet cannot safely quarantine the thread, it retires the shared
app-server as a fail-safe even after a confirmed turn end. Only
`turn/completed` confirms it: a reply to `turn/interrupt` only accepts the
request, and a turn that fleet's interrupt watchdog ended, or a `turn/start`
that Codex may have taken, stays unconfirmed until Codex ends it. A turn that
Codex starts on its own (a goal follow-up) during teardown is tracked as a
separate `System` turn if no reservation could own it. Its native ID can be
interrupted; the turn stays unconfirmed until it ends.
After the session has left, the background unload keeps reading the
thread's inbox until the unload is confirmed or the process has stopped; a
`turn/started` there retires the process, because nothing else can end that
turn. Teardown can send `turn/interrupt` only for an identified native turn.
It waits up to the 2 s step for `turn/completed`; the bounded archive drain
also collects start replies, item echoes and matching completions for earlier
turns.

**Prompt turn identity.** Bind a Fleet turn ID to one native turn
on the same thread. Keep each unresolved reservation by Fleet ID, including
locally ended predecessors. A local transcript end does not resolve identity.

- **Start reply and item echo.** A `turn/start` reply binds the Fleet ID saved
  with that RPC, even if it does not echo `clientUserMessageId`. A `userMessage`
  with the reservation's `clientId` and a native `turnId` also binds that
  reservation. Look up ended reservations by the same keys. Recheck retained
  starts against the new binding's thread and native ID. A match belongs only
  to that reservation. Do not reopen its transcript or transfer its binding.
  An item that names another native turn does not enter the current prompt's
  transcript. Once other evidence makes a start reply redundant, Fleet
  releases the reply waiter and its connection entry.
- **Bare `turn/started` and local cancel.** A bare start confirms an already
  bound ID. Do not assign an unknown ID to a prompt based on order or on which
  turn is pending. Local cancel ends only the selected Fleet transcript and
  sends no native interrupt. Never send a Fleet ID or an unassigned native ID
  to Codex. A fresh unsolicited start that no reservation can own is the
  exception: track it as a separate `System` turn with its own native ID,
  including during teardown. Do not attach it to a requested turn.
- **Completion.** Retain early completions by thread and native ID for
  unresolved prompts, including after local transcript end.
  Replay only when independent evidence binds that ID. Apply proof and cleanup
  to that Fleet turn alone, without a second transcript end.
- **History.** Keep up to eight unassigned native IDs per thread, with at
  most 256 bytes per ID. Keep the completion status and fixed-size failure metadata, not error text.
  Evict the oldest unassigned entry when the buffer fills and report the
  retention limit. Keep the last eight ended native IDs, oldest first. A live
  or unresolved reservation keeps its identified native ID separately. Recheck retained
  starts when their possible prompt owners are identified. Adopt a fresh
  unrelated start as a System turn only under the freshness rule below.
- **Thread release.** A confirmed unload releases the old thread without
  identifying a compaction or reaping the shared process. An archive
  acknowledgement alone produces `UnconfirmedExit`. Transport loss alone
  proves neither unload nor process reap. A compaction request never supplies
  reservation proof or a transcript end.

**Turn-state implementation model.** This table defines the target behavior
for turn identity and control. A prompt item supplies evidence only for its
own reservation. A completion never binds an ID; it can settle only its
matched owner. Neither a prompt item nor a prompt completion confirms a
compaction or another prompt. Check prompt ownership, including locally ended
and still-unbound predecessors, before applying compaction or System-turn
rules. Leave ambiguous evidence unassigned.

| Structure | Creator and cap per thread | Resolution and ownership |
| --- | --- | --- |
| Active turn and unresolved predecessor records | The handle reserves one active turn. The engine tracks unconfirmed prompt owners by Fleet ID. Keep eight unresolved prompt owners total, including the active prompt. Refuse a new prompt before submission if no record is free. | A local end moves the same owner to predecessor state. A matching reply or echo binds that owner only. Its matching completion, definite start refusal, confirmed unload, or confirmed reap retires it. No deadline retires unresolved ownership. |
| Pending `turn/start` entry and reply waiter | Submission registers one wire entry for the Fleet owner before the request can produce evidence. The actor takes that same registration; it does not create a second one. At most one waiter per unresolved prompt owner. | Reply, redundant binding evidence for an ended owner, matched completion, or teardown removes the entry and waiter together. The normal RPC deadline is at most 25 s from submission. Allow at most 2 s more for a late reply, also bounded by the archive drain. Final expiry removes both the wire entry and waiter, not unresolved ownership. Pickup discards a registration already released, including one released by an early echo. |
| Unassigned starts, items and completions | The engine stages frames by thread and native ID, in arrival order: eight IDs, 256 bytes per ID, and at most 32 item or delta frames and 64 KiB of frame data total. Keep one completion per ID with status and fixed-size failure metadata, but no error text. | Replay only after independent binding and only up to the first retained completion. An ended owner can consume a matching completion but not transcript items. Recheck a retained start for System ownership once no prompt can own it; adopt only if no completion is retained for it. Warn when dropping unassigned data at the limit; evict the oldest unassigned data first. Never evict an identified live owner. Drop the staging buffer at teardown. |
| Item owners and deltas | An accepted item frame with a proven native turn ID registers its item ID for that Fleet owner. Keep up to 256 IDs, at most 256 bytes each. | Stage native-tagged deltas with the other frames for an unbound owner. Route a frame without a native turn ID only through the proven owner map and only while that owner is active. Drop unknown or retired item IDs; never assign a delta to the current turn by default. Clear the owner's map at its end. |
| Ended native ID history | The engine keeps eight ended native IDs, oldest first. Unresolved ownership lives in the reservation records, not in this history. | A local end records an identified ID, not proof. A matching completion resolves its owner. Completed IDs suppress replays while retained. Eviction discards history only; an unknown ID cannot bind by absence from history. Teardown drops the history. |
| Unsolicited System turn | The engine adopts an in-progress start from the uninterrupted live stream of a new thread only while it has observed the stream from creation without losing or evicting identity evidence and no reservation can own that start. A history miss alone is not evidence of a fresh start. | Keep at most one unresolved System owner, active or locally ended, with its exact native ID, apart from the prompt records. Do not adopt another System owner while it is unresolved. A matching completion, confirmed unload, or confirmed reap retires it. No deadline or history eviction retires it. |
| Steer, interrupt and interrupt watchdog | The handle tags commands with the Fleet owner when accepted. Bound the command queue at 64, outstanding steers at eight, and keep one coalesced interrupt and one watchdog per active owner. | For an unbound owner defer controls, not their owner check. Verify the same Fleet owner and native binding immediately before sending. End, timeout, cancellation, or teardown clears that owner's controls before another turn takes over. The watchdog can end only its owner's transcript. |
| Turn-local output context and end effects | The engine and actor keep one active normalization, usage, and proposal context. Keep the existing item and text limits. Deliver at most one transcript end per owner. | Buffer unassigned items separately from the active context. A local end or matching completion flushes that owner's effects before applying a replacement turn's controls. A matching late native completion resolves the owner without reopening the transcript or publishing a second end. Teardown drops any undelivered context. |
| Terminal event | The actor emits one terminal event per stream. | A confirmed reap permits `Exited`. An archive acknowledgement alone releases the thread and emits `UnconfirmedExit`. Both variants terminate the stream; the live-test `wait_exit` helper accepts either. |

**Known issue:** Without a matching reply or echo, an ordinary requested turn
can remain unassigned. Local cancel cannot confirm a native stop.

**Contract tests:**

- `no_native_interrupt_before_binding`
- `start_reply_alone_binds_its_turn`
- `item_echo_alone_binds_its_turn`
- `late_predecessor_evidence_leaves_the_current_turn_unchanged`
- `a_fresh_unsolicited_start_becomes_a_system_turn_during_teardown`
- `completion_replay_does_not_end_the_transcript_twice`
- `a_start_notification_does_not_identify_a_requested_turn`
- `archive_ack_releases_the_thread_without_confirming_process_exit`

All leases share one process-stop barrier. An archive acknowledgement can
release a thread, but only a confirmed reap permits `Exited`. A closed
connection without a barrier starts process retirement before that wait. A closed connection alone
cannot report a successful process stop. The bounded stop ladder runs
independently of each caller. Cancelling one waiter cannot abandon cleanup.
Processes stop in parallel (§3). The daemon's 20 s budget still bounds shutdown.

At scale, later batches may use crash recovery when the budget expires. After
confirmed termination, every thread retains its native id and remains resumable.
Active turns end `Interrupted`. Each affected session receives a
`codex_process_retired` notice with the cause after a clean retirement. Fleet
logs the number of affected leases when retirement starts. If termination is not confirmed, the barrier
returns an error to every affected thread. The actor keeps its existing `Failed`
rule and refuses resume or fork. It retains the native id.

Resume or fork loads the rollout in a fresh process. The driver uses
`thread/unarchive` for an archived source, including an archive whose reply was
lost. Unsubscribe alone cannot confirm unloading. A loaded thread would ignore
fresh route credentials on resume.

**Compaction turn identity.** A compaction binds only its own
turn. The thread-level operation has no Fleet turn identity.

- **Chosen design (option C).** Use Design A, a best-effort thread operation,
  and request upstream correlation in `openai/codex#61052`. The Codex compact
  reply has no native turn ID or client correlation key. No provider-side
  fence excludes scheduled goal or queue work. Idle snapshots and notification
  order do not identify the requested compaction. Refusal of all explicit
  requests was considered but not selected.
- **Design A — admission.** Accept only top-level sessions. Reject a delegate
  target before reserving anything; the request never touches a delegate's
  broker slot. Send `thread/compact/start` only when a fresh `thread/read` with
  turns or `thread/turns/list` covering the live turn shows no `inProgress`
  turn, the latest thread status is `Idle`, and Fleet has no running turn,
  pending send, or queued input. Seed status from the read and apply
  `thread/status/changed` in receipt order. Recheck local state and received
  evidence at enqueue. Check the Fleet input count and enqueue under one
  lock. Use the history gate for final admission as well as marker installation.
  Refuse visibly if any check fails or is unavailable;
  do not wait for idle or queue compaction. Codex may replace an active turn.
  Even after these checks a provider turn can start before Codex handles the
  request.
  Tracking `thread/goal/{updated,cleared}` and `thread/queue/changed` per
  thread, where supported, can help avoid visible pending work. Queue changes
  report no contents. This optional tracking does not close the race.
  Run preflight and reply waits off the actor command path. Claim no actor,
  send, or turn hold for the request. Bound preflight and enqueue together
  to 4 s and the reply wait to 25 s after enqueue. The `{}` reply means only
  **submitted**. Keep a thread-level `requested` state and, if a compaction
  item arrives during the observation window, an `observed` state that says
  only that the thread reported one.
  At 60 s from enqueue the request outcome is `unknown`, even if the thread
  reported a compaction. Never mark the request `completed` or treat timeout
  after possible submission as failure. Keep observations in thread history.
  Record `contextCompaction` from `item/started` and `item/completed` as a
  thread event, "compaction observed", keyed by `threadId`, `turnId`, and
  item ID. Update the observation for the same key rather than creating a
  second one. It may be automatic. Never attribute it to the Fleet request
  or use it to attach an unassigned item to a Fleet turn.
  Do not allocate a Fleet turn or broker reservation for the request. Match
  `turn/started` and `turn/completed` by native `turn.id` using the existing
  identity rules below. A matched interrupted completion ends exactly the
  replaced turn, once. If a newer turn is already active, use the older
  completion only for that older turn's record and cleanup; never forward
  it as an active-turn end. No request state, reply, or item supplies
  reservation proof.
  When a native completion matches a Fleet dispatch that already ended
  locally, report closure for that dispatch without a second turn end.
  If the dispatch was not yet bound, retain the completion until independent
  identity proof joins it to the dispatch.
  Deliver that proof through the same emitter during normal handling and
  archive waits. Pooled idle is not closure proof and does not discard a
  pending predecessor or release a compaction marker.
  Track a fresh unsolicited native start that no reservation can own as a
  separate `System` turn. It makes the session busy for sends because Codex
  is doing real work; it does not occupy a broker slot. Normal provider busy
  and interruption behavior still applies. Do not infer that the start was
  caused by compaction from its timing, or adopt it in place of the pending
  prompt when that prompt could own it.
  Retain a start while a pending prompt could own it. When independent proof
  binds that prompt to a different native ID, recheck the retained start in
  receipt order. If no reservation can own it, and native evidence shows
  that it is fresh and still active, make it a busy `System` turn once the
  prior active turn can be retired. A completed, stale, or ambiguous start
  cannot become a busy turn. Do not infer a compaction trigger.
- **Design A — fork protection.** Use the source history gate.
  Fork acquisition and installation of a durable fork-only mutation marker
  are mutually exclusive under its writer arbitration. Keep person-send
  priority. Refuse before marker installation and before enqueue if a fork,
  ordinary history writer, or person reservation has priority, or dispatch
  checkpoint settlement is unconfirmed. Read the marker under the capture
  hold. Codex's fork remains unpinned; commit the stored copy only after native open. Key each
  marker by the compaction operation ID. A second
  request has its own marker, and a no-send refusal releases only its own.
  Once the marker is set, refuse source forks without waiting. The marker
  does not block sends; it protects the fork's native and stored history
  copies from different versions of a rewrite. Release it on proven no
  submission or when confirmed unload or reap proves the old native writer
  is gone and the source's durable history, dispatch checkpoint, and state
  are reconciled. A System turn does not replace evidence for a dispatched
  turn. An ACK, item, idle status, or request deadline alone cannot release
  the marker. Preserve
  the marker across timeout and restart. Restore the buffered items if a
  history flush fails, and keep the marker. Persist no-submission or confirmed
  writer release before deleting the marker. Startup retries deletion for
  markers with either proof. Fork attempts remain bounded and return `Conflict`
  when protection cannot be released.
- **Design A — CLI and MCP.** A no-enqueue refusal returns the normal
  structured error with its reason and a nonzero CLI exit. The CLI checks
  `session.compact.thread` before dispatching any Codex compaction. After enqueue,
  return `{session, operation, status, warning}` in CLI JSON and MCP. The
  opaque Fleet operation ID replaces `turn`; there is no `queued` result.
  Without an observation wait, an ACK returns `submitted`; a missing ACK
  returns `unknown`, not failed.
  Warn that Codex can interrupt a turn that races the idle check. Text output
  says "Compaction submitted" or "Compaction outcome unknown".
  On Codex, CLI `--wait` waits only for a thread observation from the enqueue
  point, for at most the existing 60 s observation window. Include observations
  received before the ACK. On observation report `status: unknown` with
  `observed: true` ("Compaction observed; trigger unknown"); without one,
  report `status: unknown` with `observed: false`. Exit 0 for acknowledged
  submission without `--wait` or for meeting the observation wait; exit
  nonzero on the corresponding timeout. Neither success means the requested
  compaction finished. MCP does not wait. An `unknown` reply in either client
  can include `observed: true` and "Compaction observed; trigger unknown" if
  an observation was already recorded. MCP callers can also read thread notices.
  Keep other harnesses' output and `--wait` behavior. Step 2 updates both
  agent skills and the CLI and MCP contract tests for the Codex surface.
- **Future work.** If upstream returns the compaction turn ID or echoes a
  client token in both `item/started` and `turn/started`, a later Codex version
  bump can replace the thread-level design with exact turn binding. Update
  the Codex pin and pinned methods list together.
- **Refusal on unsupported profiles.** Advertise `compact: false` for a
  protocol profile that cannot supply the chosen operation. CLI and MCP,
  including a busy agent's own-session call, must get a visible refusal at
  the daemon's capability check before turn allocation or actor enqueue.
  Direct adapter calls must fail before taking either the actor or writer
  permit. Release any preflight gate without entering `Sent`. This path
  enqueues no bytes and changes neither send nor fork eligibility. A timeout
  after enqueue is not a no-send refusal.
- **Provider compaction.** Codex still compacts long sessions automatically.
  For a turn-scoped notice, require an `item/completed` whose thread ID and
  native turn ID match an independently identified turn. Drop early completions
  of compaction items rather than buffering them; drop mismatches too. The
  deprecated `thread/compacted` notice does not emit an alternative notice.
  Keep notices for automatic compaction; under Design A, do not assert the
  trigger when the protocol cannot distinguish it. The separate thread-level
  observation does not relax the turn-scoped check.
  A compaction item, a bare late start, an unrelated completion, and a local
  deadline are not identity evidence. Use the prompt start reply or matching
  client-ID echo for prompt identity. A separate, fresh unsolicited start that
  no reservation can own may be tracked as a `System` turn; otherwise leave it
  unassigned.
- **Observation and predecessors.** Use stdout receipt order before handing
  replies and notifications to different handlers. Pre-route frames and
  filtered status, goal, and queue updates cannot prove absence. Capture any
  proof inputs at ingress before filtering and route lookup, or mark the
  load ineligible for that inference, including gaps after open. Limit a gap
  to its thread when the frame names one. Only a frame without a thread ID
  invalidates evidence across the connection. A local end does not resolve a
  predecessor. Keep early completions by thread and native ID in bounded
  storage; replay only after independent proof binds that ID. Retain bounded
  prompt request correlation after a local reply timeout, scoped to the route
  lease. A valid late reply enters the same lifecycle stream. An unrelated
  completion cannot clear an unresolved predecessor. Never interrupt an
  unassigned ID. A deadline for work that may have been sent ends its Fleet
  transcript once, not its unresolved reservation.
- **Thread release.** `thread/closed` carries only a thread ID. Use it as
  unload proof only when the receiving connection identifies the lease
  unambiguously. Do not reload on a connection that hosted any earlier lease
  of the thread unless a provider ordering guarantee establishes the same
  separation. A matching current route alone does not establish it. Tie a
  `notLoaded` result to the exact `thread/unsubscribe` request, thread,
  connection and lease. Accept it only with a guarantee that shutdown
  completed before the reply. The pinned archive path can remove the thread
  from lookup and proceed after a shutdown timeout, so a later `notLoaded`
  does not prove release on that path.
  Archive acknowledgement, `unsubscribed`, `notSubscribed`, and transport
  loss are not unload proof. Wait for `thread/closed` within the existing
  teardown step after an archive acknowledgement. The marker's observer can
  outlast that step without extending normal archive or quarantine rules.

  **Known limit.** The release proof detects loss of writer or durable-history
  evidence, not every omission from Fleet's copy. An unpinned fork gets its
  model context from Codex's native `thread/fork`
  (`crates/fleet-harness-codex/src/driver.rs:653`), not from the Fleet transcript.
  An advisory gap stays visible in the transcript, harness-handoff context,
  broker answers and progress previews. The flag never gates park, stop,
  handoff or fork (`crates/fleet-daemon/src/sessions/handoff.rs:548`,
  `crates/fleet-daemon/src/broker/read.rs:490`). The gap flag covers dropped
  items, not the intended output caps (truncated command output and non-text
  tool output that Fleet does not store). Those caps are the same storage
  policy as on main. A streamed delta counts as a possible gap even when its
  item later completes, so some turns after a compaction show the notice
  without a real loss; lowering this noise is an open follow-up.

  | Marker path | Durable proof required |
  | --- | --- |
  | Submit | Arm notification coverage on the lease before writing the marker. Commit the marker before enqueue; make it eligible for close reconciliation only inside the successful enqueue fence. On a definite pre-enqueue refusal (including shutdown), keep tracking armed through retries until the exact no-submit receipt is durable. An ACK or reply timeout is not release proof (`crates/fleet-daemon/src/sessions/compact.rs:654`, `crates/fleet-daemon/src/sessions/compact.rs:485`). |
  | Notification coverage | Default-record an unrepresented notification unless on the content-free allowlist. Scope omissions to that marked thread or, if unattributed, marked leases on that connection. A streamed delta is not durable and a later item does not clear its advisory. Publish the advisory in a coalesced side lane, outside both bounded teardown queues. Record detached omissions without waiting for close and carry the flag with the durable tail (`crates/fleet-harness-codex/src/connection.rs:1746`, `crates/fleet-harness-codex/src/session.rs:2194`, `crates/fleet-harness/src/sink.rs:654`). |
  | Known item loss | A discarded completion in the bounded owner buffer still invalidates the history fence, even before enqueue. It does not fail ordinary teardown. A compaction item proves observation, not release (`crates/fleet-harness-codex/src/engine.rs:733`). |
  | Transcript write failure and recovery | Acknowledge Codex writes even before a marker. Retry retained items in order. The retry buffer holds at most 128 items and 4 MiB; excess keeps the marker and records a gap. Transfer a terminal tail only after acknowledged terminal state and a confirmed exit. If an exit cannot transfer retained writes, record a gap even without a marker (`crates/fleet-daemon/src/sessions/actor.rs:9832`, `crates/fleet-daemon/src/sessions/actor.rs:10392`). |
  | Oversized or undecodable history while live | A lost completed item invalidates the affected lease. A known thread, including a `conversationId` or the target of an oversized `thread/read`, does not change sibling eligibility. An unidentifiable oversized frame or undecodable envelope can invalidate connection fences (`crates/fleet-harness-codex/src/connection.rs:1350`, `crates/fleet-harness-codex/src/connection.rs:1379`). |
  | Archive acknowledgement | Hold the marker and continue observing the original lease. An archive reply is not a close or a history fence. |
  | Thread close | Release only with a drained, unambiguous `thread/closed` for the original lease, a valid writer and history fence, and a durable history batch including any advisory gap. A detached observer checks per-thread loss after the reader accepts the close fence. A reap without that fence still requires the connection-wide check at EOF (`crates/fleet-harness-codex/src/connection.rs:445`, `crates/fleet-harness-codex/src/session.rs:2825`). |
  | Quarantine | Keep the same history fence. Quarantine neither proves release nor authorizes retiring a sibling to clear a marker. |
  | Close writer backpressure | Retry cancellation replies within a bounded close budget. An undeliverable cancellation fails only the requesting close and cannot prove marker release. Quarantine an unconfirmed unload rather than retiring siblings for writer pressure (`crates/fleet-harness-codex/src/session.rs:2092`, `crates/fleet-harness-codex/src/session.rs:2478`). |
  | Exit waiter | Wait for the original lease's fence and a durable terminal flush. A confirmed reap can substitute for close only with a valid stdout drain to EOF. Commit release for the exact markers in the same transaction as late history and any advisory gap, before deleting them (`crates/fleet-daemon/src/sessions/compact.rs:513`). |
  | Terminal-state durability | Acknowledge the terminal row and lifecycle item, including Parked, before release. On failure, keep the marker; automatic terminal-batch retry across actor lives is not implemented (`crates/fleet-daemon/src/sessions/actor.rs:9811`). |
  | Late history publication | Invalidate the transcript after confirmed release, including when a retry finds the receipt already committed (`crates/fleet-daemon/src/sessions/compact.rs:485`). |
  | Route or delivery loss | Reject incomplete writer-fence evidence. Commit the gap flag and notice together; retry failed writes. Neither is itself a lifecycle gate (`crates/fleet-daemon/src/sessions/actor.rs:7082`, `crates/fleet-daemon/src/sessions/compact.rs:326`). |
  | Startup | Retry staged work and delete markers with durable history-fence or no-submit proof. Keep empty markers without staged proof and prior writer-only receipts (`crates/fleet-daemon/src/sessions/compact.rs:350`). |
  | Store error | Keep confirmed proof pending across failed reads, writes, and timeouts; retry until durable. Never drop protection on an ambiguous result. |
  | Graceful shutdown | Drain tracked preflight and confirmed release work after sessions and drivers. Commit or stage exact release work before store shutdown. An observer still waiting for a close is not confirmed work; retain its marker. If the store cannot accept staging, report incomplete work and keep protection (`crates/fleet-daemon/src/sessions/lifecycle.rs:241`, `crates/fleet-daemon/src/sessions/compact.rs:463`). |
  | Fork capture | Check for any remaining marker inside the unpinned source capture hold (`crates/fleet-daemon/src/sessions/create.rs:656`); a failed check does not admit the fork. |
  | Person repair | Only the verified person can dry-run repair against an exact outstanding marker of a Parked Codex session. Require Parked again before using the short-lived, single-use confirmation. Atomically check the exact marker, audit the verified principal, record the gap and delete the marker. A release receipt cannot reinstall a repaired marker (`crates/fleet-daemon/src/sessions/compact.rs:217`). |
  | Refresh after a gap | On Codex reopen, use a bounded, best-effort `thread/read` for completed items with native IDs. Insert missing rows only; never replace durable items. Skip tail insertion if there is a saved handoff cutoff; old rows must not appear as new context on return. Refresh never clears the flag or releases a marker (`crates/fleet-daemon/src/sessions/compact.rs:175`). |

  **Notification inventory.** The pinned method names are in
  `crates/fleet-harness-codex/tests/data/codex-0.164.0-methods.json:115`.
  The envelope separates notifications from requests and replies
  (`crates/fleet-harness-codex/src/connection.rs:1350`). Attribution uses
  `threadId`, `conversationId`, or the nested ID in `thread/started`.
  A missing route for a known thread is not an unattributed notification.

  - `item/started`, `item/completed`: the normal engine can persist item
    upserts with a known kind and owner, including a deduplicated compaction
    observation. Both drains forward them, but the detached drain retains
    only item upserts. Unknown shapes, missing owners and late echoes can
    carry transcript content (`crates/fleet-harness-codex/src/engine.rs:555`,
    `crates/fleet-harness-codex/src/normalize.rs:257`).
  - `turn/started`, `turn/completed`: both drains forward lifecycle evidence.
    The normal and attached paths can persist lifecycle transitions, not
    nonempty embedded item lists. The detached drain does not keep lifecycle
    events. The payload may carry items or a failure description. A matching
    start echo with no items or error already has a represented transition
    (`crates/fleet-harness-codex/src/protocol/requests.rs:466`,
    `crates/fleet-harness-codex/src/engine.rs:644`).
  - `turn/plan/updated`, `item/fileChange/patchUpdated`: the normal engine
    can upsert plan steps, explanations and patches. A plan upsert with any
    unrecognized plan field or status still records a gap. Both drains filter
    this content (`crates/fleet-harness-codex/src/protocol/notifications.rs:416`,
    `crates/fleet-harness-codex/src/engine.rs:590`,
    `crates/fleet-harness-codex/src/normalize.rs:746`).
  - `item/agentMessage/delta`, `item/reasoning/summaryTextDelta`,
    `item/reasoning/textDelta`, `item/commandExecution/outputDelta`,
    `item/fileChange/outputDelta`, `item/mcpToolCall/progress`: the normal
    engine streams text or output; both drains filter it. `item/plan/delta`
    is filtered by the reader. These notifications record a possible gap on
    a marked lease, including backpressure drops. A later completion does
    not establish that it represents the streamed content.
    `item/reasoning/summaryPartAdded` signals a part index, is also filtered,
    and is not exempt (`crates/fleet-harness-codex/src/engine.rs:827`,
    `crates/fleet-harness-codex/src/normalize.rs:570`).
  - `error`, `warning`, `guardianWarning`, `deprecationNotice`, `model/rerouted`:
    diagnostic or explanatory text. Both drains filter it. The normal path
    can persist an error notice; other notices are live events only
    (`crates/fleet-harness-codex/src/engine.rs:670`,
    `crates/fleet-daemon/src/sessions/actor.rs:7082`).
  - The drains consume `thread/closed` as a fence. The normal engine ignores
    `thread/compacted`, surfaces counters for `thread/tokenUsage/updated`, and
    settles approval state for `serverRequest/resolved`. Both drains filter
    the last three. `skills/changed`, `account/updated` and
    `account/rateLimits/updated` are consumed by the connection; no engine
    or drain receives them (`crates/fleet-harness-codex/src/engine.rs:664`,
    `crates/fleet-harness-codex/src/connection.rs:1771`).
  - The reader filters the remaining pinned methods before the engine and
    both drains (`crates/fleet-harness-codex/src/protocol/methods.rs:207`).
    Potential content: `autoApprovalReview/strictReviewRequired`,
    `command/exec/outputDelta`, `configWarning`, `hook/completed`, `hook/started`,
    `item/autoApprovalReview/completed`, `item/autoApprovalReview/started`,
    `item/commandExecution/terminalInteraction`,
    `mcpServer/event/stream/notification`, `process/outputDelta`,
    `thread/goal/updated`, `thread/prediction/updated`, `thread/realtime/error`,
    `thread/realtime/item/completed`, `thread/realtime/item/started`,
    `thread/realtime/item/transcript/delta`, `thread/realtime/itemAdded`,
    `thread/realtime/outputAudio/delta`, `thread/realtime/transcript/delta`,
    `thread/realtime/transcript/done`, and `thread/started`. `turn/diff/updated`
    can carry patches; Fleet opts out of receiving it and derives diffs from
    git (`crates/fleet-harness-codex/src/connection.rs:123`).
    The other filtered methods carry status, configuration, search, transport
    or application data rather than known Fleet transcript items:
    `account/gatewayOAuth/changed`, `account/login/completed`, `app/list/updated`,
    `externalAgentConfig/import/completed`, `externalAgentConfig/import/progress`,
    `fs/changed`, `fuzzyFileSearch/sessionCompleted`, `fuzzyFileSearch/sessionUpdated`,
    `mcpServer/oauthLogin/completed`, `mcpServer/startupStatus/updated`,
    `model/safetyBuffering/updated`, `model/verification`,
    `modelProvider/authRecoveryCompleted`, `modelProvider/authRecoveryStarted`,
    `process/exited`, `project/changed`, `remoteControl/status/changed`,
    `thread/archived`, `thread/attachment/updated`, `thread/deleted`,
    `thread/environment/connected`, `thread/environment/disconnected`,
    `thread/goal/cleared`, `thread/name/updated`, `thread/project/updated`,
    `thread/queue/changed`, `thread/readState/changed`, `thread/realtime/closed`,
    `thread/realtime/sdp`, `thread/realtime/started`, `thread/reverted`,
    `thread/settings/updated`, `thread/status/changed`, `thread/unarchived`,
    `turn/moderationMetadata`, `windows/worldWritableWarning`, and
    `windowsSandbox/setupCompleted`. They are not exempt unless listed below.
  - Unknown methods can carry anything. Routed unknowns become debug notices
    in the normal engine and are filtered in both drains. Unattributed
    unknowns record a gap on marked leases only. Malformed frames do not
    prove persistence (`crates/fleet-harness-codex/src/protocol/notifications.rs:440`,
    `crates/fleet-harness-codex/src/connection.rs:1746`).

  **Content-free allowlist.** Proofs refer to Codex `rust-v0.164.0`,
  under `codex-rs/app-server-protocol/schema/typescript/v2/`. Nothing else
  is exempt (`crates/fleet-harness-codex/src/protocol/methods.rs:275`).

  - `thread/closed`, `thread/archived`: thread IDs only
    (`ThreadClosedNotification.ts:5`, `ThreadArchivedNotification.ts:5`).
  - `thread/compacted`: thread and turn IDs only (`ContextCompactedNotification.ts:8`).
  - `thread/status/changed`: ID and lifecycle enum
    (`ThreadStatusChangedNotification.ts:6`, `ThreadStatus.ts:6`, `ThreadActiveFlag.ts:5`).
  - `thread/tokenUsage/updated`: IDs and counts
    (`ThreadTokenUsageUpdatedNotification.ts:6`, `ThreadTokenUsage.ts:6`,
    `TokenUsageBreakdown.ts:5`).
  - `serverRequest/resolved`: thread and request IDs only
    (`ServerRequestResolvedNotification.ts:6`).
  - `skills/changed`: empty invalidation (`SkillsChangedNotification.ts:11`).
  - `account/updated`: auth mode and plan tier (`AccountUpdatedNotification.ts:7`).
  - `account/rateLimits/updated`: account quota windows and metadata
    (`AccountRateLimitsUpdatedNotification.ts:13`, `RateLimitSnapshot.ts:10`).

  State inventory:

  - `history_failed` in `crates/fleet-daemon/src/sessions/actor.rs`: field
    `:1340`; initialize `:1600`; clear `:3376`; set `:3404`, `:3429`,
    `:8804`; read `:1873`, `:3500`, `:3505`, `:8799`, `:8823`, `:9813`,
    `:9996`, `:10135`, `:10360`. Separate `turnless_history_failed` is seeded
    at `crates/fleet-daemon/src/sessions/open.rs:987`, copied at `actor.rs:1596`,
    set at `:3406` and `:3434`, and read at `:9792`. Sticky `codex_history_lost`
    initializes at `:1602`, records retry-buffer loss at `:10392`, and guards
    release at `:9814`. Read the advisory flag in `crates/fleet-store/src/kv.rs:15`.
    In the harness, `connection.rs:271` tracks marker presence; `:279` sets the
    sticky notification gap and wakes the live actor (`session.rs:1349`) or
    detached observer's waiter (`compact.rs:409`). `session.rs:1478`, `:2484`
    and `:2830` consume that gap. It is independent of teardown overflow and
    the evidence counters below.
  - Connection-wide `unscoped_gap` in
    `crates/fleet-harness-codex/src/connection.rs`: field `:315`; initialize
    `:509`; increment `:1355` (parse failure), `:1419` (unattributed oversized
    frame), and `:1876` (unattributed lifecycle evidence). Snapshot at
    `:778`; compare at `:442`, `:954`, `:992`, `:1265`, `:1561`, `:1920`.
    A new open snapshots the current generation; it does not reset it.
  - Known-thread gaps in `connection.rs`: initialize pending-open `thread_gaps`
    at `:785`, insert at `:1468` and `:1884`, consume at `:1555`, `:1562` and
    `:1564`. Route `eligible` and `thread_gap` are installed at `:1561`; test
    at `:952`, `:964`, `:990`, `:1268`, `:1918`; update at `:1412`, `:1462`,
    `:1892`, `:1893`, `:1924`. Read observed loss at `:446`, set it at
    `:1463`, `:1555`, `:1721`, `:1895`. Close and EOF flags reset at `:711`
    and `:712`, set at `:1270` and `:1922`, read at `:432`, `:436`, `:973`.
  - Lease-local loss checks in `crates/fleet-harness-codex/src/engine.rs`:
    `history_items_lost` initializes at `:465`, is set at `:734`, `:1283`,
    `:1336` and `:1369`, and is read at `:738`; unresolved frames also block
    that fence. `session.rs:1492` reports loss without setting teardown overflow.
  - Release work: `crates/fleet-daemon/src/sessions/index.rs:237` and `:463`
    own the live key list. `compact.rs:654` arms tracking before the marker
    write; `:423` passes a refusal to the receipt writer and `:485` disarms
    that marker only on commit. `actor.rs:10352` reads the list;
    exit readiness initializes at `:1601`, is set at `:6615` and `:6619`, and
    is read at `:9811`; `:9817` transfers the list. In the harness,
    `session.rs:359` creates the proof channel, `:812` reads it and `:820`
    exposes a separate gap future. `:2301` hands off pending observation, and
    `:2484` and `:2830` publish after drain. In the daemon, `compact.rs:384`
    reads or waits for the proof; `:434` starts tracked release, `:451` retries
    deletion, `:463` retries or stages, `:500` enqueues durable staged work,
    `:513` commits the receipt and consumes staged work, `:350` restores pending
    work at startup, and `:49`
    drains the tracker on shutdown. Per-turn closure proofs use a separate
    queue (`crates/fleet-harness-codex/src/engine.rs:216`).
- **Contract tests.** Use bounded event gates and a paused clock, not sleeps.
  Test refusal of a busy own-session call before actor enqueue. Test direct
  refusal in two cases: hold the actor permit unavailable in one and the
  writer permit unavailable in the other, leaving the other permit available.
  Require refusal before releasing the held permit in each case. Check for no
  late write, then a successful send and fork. Test pending work despite empty
  snapshots and an observation gap at open. Test early, mismatched and
  correctly attributed compaction items, a legacy compaction notice, a stale
  predecessor completion, and receipt order opposite to handler order. Test a
  delayed close from a prior lease, an unambiguous close, and exact request-bound
  `notLoaded` without an unload guarantee. Check `unsubscribed`, `notSubscribed`,
  archive acknowledgement, transport loss, failed reap and confirmed reap
  separately.
- **Design A contract tests.** Cover an idle submission with `{}` but no
  completion claim; no enqueue on an active, unknown, or locally queued
  thread; and an idle snapshot invalidated by a status update before enqueue.
  Gate a competing goal or queue start after preflight. Test the older turn's
  interrupted completion and both start/reply orders; none may settle a
  different turn or its broker reservation. Deliver an inline automatic
  compaction and duplicate item phases, including an item before the reply.
  Assert one keyed thread observation and no request attribution. Test timeout
  with and without an item and a late item after timeout. Keep Codex idle
  and hold the compact reply while a send proceeds. Place the native compaction
  start next to a real prompt; assert only the prompt's proof binds it, only
  the matching interruption ends the replaced turn, and the delegate's exact
  broker slot is unchanged. Assert no older end is forwarded while the newer
  turn is active. Test a fork straddling a rewrite in both hold orders: the
  shared fork captures the pre-rewrite native and stored histories, or a fork
  is refused with no child published until reconciliation. Verify both
  histories against the same post-rewrite source cutoff on retry. Test CLI
  and MCP refusal, submission, unknown outcome, and the CLI observation wait.
  Let a send proceed during preflight. Check that an arriving send cannot
  register between the pending-input check and enqueue. Assert busy after
  rechecking a fresh retained start when the prompt binds a different ID.
  Check that a pre-open gap does not affect a different live thread. Fail
  marker deletion before a no-send refusal and after possible enqueue. Keep
  forks refused until startup can reconcile the durable proofs. A pre-ACK
  item satisfies `--wait` even when the acknowledgement never arrives.

Every `turn/start` carries `summary: "auto"`: without it
(no `model_reasoning_summary` in the user's config) codex-cli 0.164.0 runs
`gpt-6.1-sol` with `summary: null` and every `reasoning` item arrives with
empty `summary` and `content` (11 of 11 in one session). With it the summary
streams as `item/reasoning/summaryTextDelta` (in the short runs seen, just a
`**Heading**` line) and is repeated on `item/completed`; output tokens
did not change measurably (39 vs 38). A completed or late-started `reasoning`
item without text keeps what streamed. Hand-written serde types for the used subset + a test that
asserts every method/notification name we use exists in the pinned schema.
**Background work: none.** The app-server schema has no background-task set or change
notification. The nearest traces are `commandExecution` items with a `processId` and
`source: unifiedExecStartup | unifiedExecInteraction` and the
`item/commandExecution/terminalInteraction` notification, which describe a terminal
the agent is typing into, not "this will keep running after the turn"; nothing lists
live processes. Codex sessions therefore never report background work (`background`
stays empty). Revisit if the schema gains one.
**Questions.** `item/tool/requestUserInput` (blocking; in 0.164 only in plan
collaboration mode) maps to `ApprovalSubject::Questions` in full: every question,
option descriptions, `isOther` as "other", `isSecret` as a secret, and a question
without options as text. `Decision::Answers` is answered with
`ToolRequestUserInputResponse` (`{answers: {<id>: {answers: [picks..., text]}}}`,
an empty list for a skip). Codex has no item for the request, so the adapter
records a `request_user_input` tool call (awaiting approval, then completed with
the answers, secrets as `[hidden]`, or failed when withdrawn). An agent message
with `delivery: "async"` and `questions` becomes an async
`ApprovalSubject::Questions` on that message's item, asked once per message id
(its `item/started`, `item/completed` and any repeat), keyed `1`, `2`, ... (async
questions have no ids), each a choice with "other" or text. Nothing is pending in
the adapter for it: the daemon answers it with a message (§3 "Questions").
**Plan mode** runs as Canopy's (`plan_mode.rs`): a plan-mode `turn/start` carries `collaborationMode: {mode:
plan, settings: {model, reasoning_effort?, developer_instructions}}`, the
instructions being the thread's own developer instructions, then Canopy's
plan-mode instructions (rebranded "Fleet"); `developer_instructions` replaces
Codex's built-in template for the mode. The proposal mode is `required` (the
turn must end with a complete updated plan) while a proposal is outstanding
(from a turn that ended with one until a turn runs outside plan mode), else
`optional`. The first turn outside plan mode after plan mode, or after a
`thread/resume`, fork or carry-over (the thread may still be in it), sends
`mode: default` with the default-mode instructions, once. When Codex refuses
the `turn/start` (or it times out) that bookkeeping is raised back, never
lowered (Canopy records the applied mode only once the turn was accepted; a
second `default` is harmless), so the retry sends the mode again. A plan-mode
turn that completes (not interrupted, not failed) with a proposal emits
`ApprovalSubject::Plan` right before `TurnEnded` (§3 "Proposed plans"): the
first `<proposed_plan>` block of a completed agent message (Canopy's
`extractProposedPlan`: any case, up to the first closing tag, trimmed), else
Codex's own `plan` item, which is what 0.164.0 sends (it parses the block out
of the stream). A `plan` item maps to `ItemBody::Plan` with its `markdown`.
Nothing is pending in the adapter for it.

### Agent build guard (`[agents.build]`, `fleetd::build_guard`)
Parallel agent Rust builds once starved macOS and logged the owner out.
Ferric owns the machine-wide build limits. Fleet no longer creates cargo
shims, takes slots, or tracks slot usage. Use `ferric slots` to see usage.

- **Startup.** When enabled, the daemon reads the endpoint environment policy
  without changing the database before it starts either probe. It refuses to
  start if the store path is unsafe or the schema is too new. If the store is
  missing, older, or unreadable, it logs the reason and continues. In this case,
  the probes use only `HOME`, `TMPDIR`, `PATH`, `FERRIC_HOME`, and `LANG`.
  In this case, Fleet uses `[agents.build] ferric_home` or the default install.
  It does not use the inherited `FERRIC_HOME`.
  The normal store open creates or migrates the database later.
  Each probe inherits only the settings it needs, by exact name, and can
  return at most 64 KiB on each output stream.
  Fleet runs `ferric env` without `--kache` and parses literal exports for
  `FERRIC_HOME`, `PATH`, and optional `CARGO_BUILD_JOBS`. It accepts comment
  lines and does not evaluate shell
  code. It rejects empty, relative, and old shim entries in the reported
  `PATH` and in a custom ACP `PATH`. These checks also resolve existing paths
  to detect aliases to the old shim directory.
- **Session environment.** The daemon puts ferric's `bin` first and removes
  all `build-guard/bin` entries from `PATH`. A custom ACP `PATH` follows
  ferric's `bin` and precedes the remaining daemon paths. The daemon removes
  `CARGO` and ferric's per-build bookkeeping variables when enabled.
  It removes `FLEET_BUILD_SLOT*` and old shim entries from the inherited
  `PATH` even when ferric is disabled. It also removes the inherited Claude
  environment file setting if it refers to the old shim setup.
  When the build guard is enabled, a gateway credential cannot use a build
  environment variable as its source.
  It lets harnesses inherit ferric's owner-level switches without changing
  their values. The daemon uses the same
  edits for all harness opens, including a resume after a graceful restart.
  Other processes, such as git and managed MCP servers, do not get these edits.
- **Claude shells.** Claude can restore a login-shell `PATH` before each command.
  The daemon sets `CLAUDE_ENV_FILE` to `$FLEET_HOME/claude-env.sh`. It replaces
  that file atomically with mode `0400`. The file restores the prepared
  `PATH` and build variables. It removes stale variables and clears jobs if
  ferric did not provide them. The file uses POSIX shell syntax.
- **Other shells.** Fleet sets the Codex shell environment for the thread and
  disables login-shell execution when the build guard is enabled. Codex's
  shell policy can still set stale variables. Fleet does not replace the
  owner's shell policy. ACP has no common shell policy. An ACP adapter's
  login profile can replace its `PATH`.
- **Refusal.** The daemon records the resolved path and file identity of
  both ferric and its cargo shim at startup. It checks these identities at
  harness open and turn admission. Codex uses the same environment and
  check for model discovery. Recovery applies the same build and endpoint
  checks before starting a new provider. It can still clean up on a provider
  that is already running. ACP checks the retry after authentication too.
  A tool can still change between the check and execution. Fleet does not
  pin executables or supervise tool execution inside an admitted turn.
  At startup the daemon runs `ferric doctor --json` and requires the `shim`
  and `pools` results.
  Doctor warnings do not block opens. If the installation or startup
  report is not usable, the daemon still serves requests but refuses to
  open sessions.
  `fleet status` shows a startup failure. Run `ferric setup` and restart if
  startup failed. Run `ferric setup` and restart fleetd after the tools
  change. The daemon does not retry an admission with plain cargo.
- **Configuration.** Ferric is off by default. Set `[agents.build] enabled = true`
  to turn it on. `[agents.build] ferric_home` is an absolute UTF-8 path.
  It defaults to the daemon's `FERRIC_HOME` or `$HOME/.ferric`.
  `enabled = false` stops Fleet from adding ferric. This does not remove ferric
  from the daemon's inherited `PATH`. When enabled, Fleet sets
  `CARGO_INCREMENTAL=0` to reduce build disk use. Set
  `incremental = true` to omit that edit. This release accepts and ignores the
  old `jobs` and `slots` keys and logs a warning for each key it finds.
- **Cutover.** Set `[agents.build] enabled = true` and start fleetd with
  `FERRIC_PRUNE_SWEEP=0`. Confirm that `fleet status` shows no startup refusal.
  In a new guarded session, verify `test "$FERRIC_PRUNE_SWEEP" = 0`. Check that
  `[prune] incremental_delete = false` in the active ferric configuration.
  Keep both settings in place for this step.
- **Rollback.** Stop fleetd and its agents. Restore the matching previous
  Fleet binaries and daemon configuration. The previous daemon rejects the
  `ferric_home` key. Restore the previous session environment, including
  `PATH`, before starting fleetd and reopening agents. Check that a new
  session uses the previous build guard.

The workspace dev and test profiles use `debug = "line-tables-only"` to reduce
object-file disk use. Backtraces retain file and line numbers. These profiles
also apply to builds from a person's shell. Only fleet-run agents receive the
build-guard environment.

### ACP adapter (`agent-client-protocol` 5.x behind `fleet-harness-acp`)
We spawn processes ourselves (`fleet-proc`: process group, kill-on-drop,
signals only through the child's gate, so the connection's end task and the
`Child` drop after it send nothing once the agent is reaped) and feed
the SDK `ByteStreams`. Advertise **no** `fs`/`terminal` client capabilities.
Complete `mcpServers` on every `session/new`/`load`. Stage `session/update`s
that arrive before `session/new` returns (bounded). Pre-provisioned pinned
adapters (`@agentclientprotocol/claude-agent-acp`, `codex-acp`, registry
agents) run as `node <bin.js>`; never `npx` at session start. ACP has no
background-task concept either (fleet advertises no `terminal` capability), so ACP
sessions never report background work.

A new-session open takes the guard before its `session/new` request and keeps
it through the setup after the reply and the staged handoff. The guard checks
use a 20 s deadline inside the 120 s open budget; a fork keeps the route stall
limit. Until the handoff, other sessions refuse model, mode and effort changes
and wait up to 4 s to admit prompts, interrupts and actor decisions; a restore
open waits up to its open deadline. An open logs `acp_open_step` per step:
`spawn` (a new process), `initialize` and `session/new` (a new session only). An
`outcome` is `ok`, `timeout`, `closed`, `cancelled` or `error`; `cancelled` is a
step that the caller drops before it ends.

**Connection and process lifecycle.**
This table adds pool and stream rules to the accepted **Native session
lifecycle (ACP)** table and **Ordered permission reply
admission**. It does not change #167's one bounded
provisional owner per stream, atomic cutover, no further placement after an
ambiguous failure, #217 quiet source and latest durable native fork point,
or the original open, fork and bounded exit deadlines.
Production ACP adapters use one active session per process. The driver refuses
`peer_request_window` at startup and warns once per affected adapter without
logging the window values. Shared-stream rules below describe the behavior
exercised by pooled test fixtures, not a production opt-in.
A connection is one child's ACP stream, never reattached. Placement, route
ownership and transport teardown have separate gates: refusing placements
does not seal the wire. A lease covers opening, live, and closing routes;
an accepted reply or control remains teardown work even after the actor leaves.
An empty process can enter the final wire drain once its native holds permit
it; written replies, or a recorded timeout or loss, finish that drain.
Use the existing pool stall budget (default 10 s) and empty-process idle TTL
(5 min). The test column specifies one retained contract test per rule for
the code step, using a mock peer, event barriers,
a paused clock and injected reaper outcomes; no live agent calls or sleeps.

| Rule | Lifecycle and ownership contract | Deterministic contract test |
| --- | --- | --- |
| 1. States and authority | The connection goes `Initializing → Serving → Draining → Sealing → Closed`. `Draining` stops placement only: existing routes keep updates, approvals, settings, controls and new turns. `Sealing` cuts new work and owns the final wire drain. Actual transport loss can take any state directly to `Closed`. The process goes `Starting → Running (leased or idle) → Retiring → Stopping → Reaped`; failed initialization, actual loss or explicit daemon shutdown can enter `Stopping` early. An unconfirmed reap keeps it non-admitting and charged until proof. The pool may stop a healthy child only when its leases and drain obligations are finished or under explicit daemon shutdown. An authorized person's session Stop/Park, the daemon's idle Park, limits, and route overload may act only on the named route or pool admission; none can stop a leased child. A permission-floor downgrade drains placement, not existing work. | Drive a floor downgrade with two live leases and verify both still complete work, a reservation is refused, and the supervisor receives no stop until the child is empty. |
| 2. One route life per stream | For an already-bound ID, ingress pins the receiving stream and its owning route token; deferred dispatch never looks up a replacement. Request-ID-only cancels resolve in that stream's claim ledger. A live duplicate is `Busy`. If the first route lookup misses a route that registers before claim admission, refuse the request with a correlated cancellation or error; do not dispatch it to the new route. Keep a bound ID unavailable on that stream after detachment until the stream closes. Drop late notifications and permission requests; a new SDK-owned request can receive only a correlated refusal on the old stream. A replacement uses a different stream that has never bound the ID; no SDK wire generation is required. | Hold an old claim through detach; register the replacement on a different mock stream. Deliver an old-stream frame after that registration. Neither frame reaches the replacement, and the new permission request gets no reply. Simulate registration between route classification and claim admission; assert no dispatch and an original-ID cancellation or error for permission and form requests. Check that the replacement's own requests work, and that a live duplicate and sealed-stream reuse are refused. |
| 3. Seal budget | Bound the per-stream ID ledger at 1,024 entries and 1 MiB of ID bytes. Charge at first binding, including at #167's atomic cutover, so every bound ID already has room for its seal. Reaching either bound, or not being able to charge the next binding, atomically makes the process `Retiring` and the connection `Draining`. Refuse the binding if it cannot be charged; #167 owns the open outcome. No seal is evicted on an open stream. Never clear claims, force Park, report `Lost::Crashed`, or interrupt other leases at the limit. | With an active peer holding a reply and another turn in progress, run the count and byte limit cases on separate streams. Refuse further binding, settle the held replies exactly once, and let both turns complete without a loss or Park event. |
| 4. Another route retires the process during Stop | The committed Stop owns a terminal control lease that outlives dispatch detachment. A different route hitting a limit or committing Park cannot revoke that lease, mark the wire dead, skip the accepted native close, or start EOF. Only real loss or expiry of the Stop or coordinated shutdown deadline can cut that sequence short. | Hold an accepted Stop before cancel/close publication; drive a different route to the seal limit in that interval. Release the barrier and observe the first route's native close and its reply before lease release. A third live route keeps running. |
| 5. Stop at the seal limit | Strictly seal the route when Stop commits, not its right to send terminal controls. The seal was already charged at binding, so closing the route cannot overflow the ledger. Detaching dispatch does not release the ID or terminal lease. When supported, submit `session/close` after the cancel publication barrier and correlate the reply to that lease within #167's original close bound. Missing a native close response is not a successful native Stop; confirmed reap proves process exit, not durable native close success. Peers keep running. | Stop the route whose binding filled the ledger and hold the close reply. Assert the exact native close is sent once and the lease is retained. Run the success and deadline-expiry branches with the same fixture; only matching success confirms native close. |
| 6. Seals and route drain | Keep PR 220's three separate seals under its one publication gate. Interrupt seals automatic admission on the current route and sweeps held work. Strict-route seal at committed Stop/Park and connection seal at planned wire shutdown or loss cut admission for the route and stream respectively. Seal automatic admission before any output drain. On a still-reserved sealed route, new requests can only get correlated cancellation or refusal; they cannot reach session dispatch. After the route reservation ends, drop new permission requests for that ID and refuse new SDK-owned requests on the old stream. After the connection seal, admit no new requests. Publish held replies (including forms) before `session/cancel` when needed; require cancel publication before `session/close`. Park does not send native close. Use #167 and PR 220's existing bounds: native close has its own budget after route drain, clipped to the shutdown cutoff. No control can overtake a missing acknowledgment. On expiry keep unresolved native work fenced without replaying replies or closing a sibling's transport. | Race an ingress-held form against the last lease's Park with the writer gated. Assert its cancellation precedes any cancel and EOF, with no native close. Verify post-interrupt arrivals can only be cancelled or refused; after a strict route seal a new form gets a correlated refusal and a pooled peer stays live. Stall the same fixture past the drain deadline and assert no control overtakes a held reply. |
| 7. Monotone retirement | A committed Park marks the source process `Retiring` under the placement gate, even without a subsequent resume. It takes no new reservations and never becomes idle-reusable; bound peers keep working. Park releases the drained route before publishing its terminal event. The last lease release starts one idle epoch; once reply/control drains and settings holds allow it, retire promptly rather than waiting out the TTL. An ordinary, non-retiring empty process remains reusable up to its TTL. | Repeat Park/resume with barriers around last release. Block the terminal event and verify the drained route detaches first. Check the old empty process is retired without advancing the five-minute clock, a still-leased peer keeps working, and a competing placement cannot attach to the retiring process or reset its deadline. |
| 8. Holds and proof | An unanswered guarded settings request, prompt, or native close cannot be made safe by choosing a fresh stream. A guarded settings reply holds an empty retiring process open until reply or the original empty-process TTL; at expiry it may tear down, but EOF or timeout is not proof. A fenced key or unconfirmed reap stays fail-closed: no attach or permit release without matching proof. Coalesce one background proof pass per native attempt or child identity, bounded by one pool stall budget from its scheduling; expiry leaves the blocker in place. Further supervisor evidence or an allowed #167 owner recheck may supply proof, never reset the original deadline or turn an expired call into success. Show the owner the reason and next action: wait for confirmed reap before retrying placement, or use `fleet session acp-fences` and its eligible bounded `--retry <attempt>` recheck. | Park the last lease with a guarded settings reply held; check no early EOF or resume. Expire the idle and proof clocks with no reply or confirmed reap. Verify retries preserve the deadline, fence, permit and visible guidance; only matching reply or reap proof resolves its own hold, and any separate native close failure still needs #167 proof. |
| 9. Placement before cap | Check native holds before inserting a pool key. Reserve both an eligible process slot and the adapter's native ID under the placement gate before leaving it. Index ownership by adapter and native ID across placement keys. Transfer the claim to the registered route; final detach or confirmed reap removes the matching owner. A definite pre-dispatch failure releases the claim; an ambiguous restore retains it until reap. An ID used on one stream does not disqualify another eligible never-used stream. If New or Fork returns a duplicate ID, refuse it without replay and exclude that process from later New or Fork placement, not Continue or its live routes. No further placement after ambiguous failure; switching streams cannot bypass #167 ownership or proof. | Pause Continue after acquiring its slot but before registration. A second Continue for the same ID is busy with either the same key or a different key. Verify refused placements leave no empty keys and an eligible never-used stream can still be selected at the cap. Check indexed duplicate, detach and reap, and the next placement after a duplicate New or Fork reply. |
| 10. Cap includes retirement | Reserve process capacity before spawn under the placement gate. Count children per placement key across all environment-policy generations. For multiplexing, each key has at most 16 children, including starting, draining, stopping and unconfirmed children. For isolation, a key can host a child per session up to the supported live-session ceiling. Keep at most 16 idle children per key and retire the excess. Retiring children count against their key until confirmed reap. Proven no-child launch failure also releases a permit. EOF and route-seal cleanup do not. With no eligible process at the limit, retire an empty child if needed and wait for reap within the original stall bound. Distinguish a full pool from pending reap. Never retire a leased child for capacity. | Open more than 16 simultaneous sessions with one isolated key. Release them and check that excess children are reaped before the idle timer expires. At the key's limit, grow the removal set and distinguish all slots leased from a pending reap. Release one permit with proof and observe at most one new child. Verify that draining children do not block admission for another key. |
| 11. Route-local overload | Before PR 220's shared SDK queue, charge route traffic, including notifications, to per-route frame and byte quotas that leave capacity for siblings and controls. Claim the request that trips a quota under the publication gate before sealing. Publish a peer-visible error per unsettled claim using its original typed request ID. Do not drop a pending request or shut a shared stream for route overload. Share only when a verified adapter request window fits the reply budget; otherwise use an isolated stream before dispatch. On isolated overload, start the existing drain deadline at seal, settle claimed work and close only that stream so unresolved RPCs see EOF. | Hold SDK dispatch and observe the correlated reply to the request crossing the exact count and byte boundaries. On an isolated stream hold a claim through overload, observe its reply before EOF, and verify a separate stream keeps responding. |
| 12. Wire seal, EOF and shutdown | At daemon shutdown entry close pool admission and set one absolute monotonic cutoff for the first close pass: entry plus #167's 20 s. Every first-pass phase is clipped to that cutoff. A later phase may tighten it, but no late start, retry or handoff extends it. Driver shutdown begins when the pass finishes or at that cutoff, whichever is earlier, under #167's existing bounded exit. No new RPCs in driver shutdown; fence unfinished work. For planned wire stop, apply PR 220's connection seal before draining accepted SDK output into the Fleet FIFO, then drain the writer, close stdin and read to peer EOF within the remaining wire budget. Timeout or actual loss finishes uncertain writes locally once, without retry. Use the existing bounded owned-child ladder; EOF or exhausted wait is not reap proof. | Observe reply, cancel, native close, then EOF when in budget. Hold a late close at the sink, tighten the cutoff through pool shutdown admission and verify suppression and SDK settlement. Unconfirmed reap remains charged. |
| 13. Daemon restart | Do not adopt old streams or restore volatile route tokens, seals or replies. Keep #167's durable native fences. For previous children #191 relies on `fleet-proc`'s registry and read-only startup proof. A recorded survivor blocks only the corresponding adapter if its identity is known. An unreadable registry or an unclassifiable identity blocks conservatively. Absence of a child that was never recorded is a shared registry coverage gap, not exit proof supplied by #191; fixing it is out of scope. Do not signal saved PIDs. | A surviving child of a recognized unrelated harness or adapter does not block placement. A matching or unknown record, or an unreadable registry, blocks placement until proof. Verified departure does not clear a durable native fence. |
| 14. SDK form ownership | An SDK form can reach a session only if its ingress claim carries that registration's route token. A detached or unbound claim cannot transfer to a later registration. If the original claim still owns a reply, Fleet cancels it using its original typed request ID. | Hold an admitted form before SDK dispatch, change the dispatch registration, then verify the replacement cannot see or answer the old form and the original claim gets its own cancellation. |
| 15. Native close after timeout | Stop, stall and overflow reserve the registered route before dispatch detaches. Taking the reservation ends inbox delivery, including a delivery already waiting for space. If a stalled close and an explicit close overlap, each keeps the route sealed until its own reservation settles. The deadline bounds the caller's wait, not the reservation. Mark the reservation queued only when the exact close frame enters the writer FIFO. A proven local refusal before admission settles that reservation, as in ORDER 9 and ORDER 11; ambiguous delivery keeps the fence. When the sink is ready, the FIFO checks the reservation and the earlier of the queued deadline and the current shutdown cutoff before admission. A matching response settles a written close. FIFO suppression settles the pending SDK request with a local cancellation, not a wire reply. Late proof never changes a result already returned to the caller. | Hold sink readiness past the close deadline and verify nothing reaches the sink before a same-ID replacement serves an update. Tighten the cutoff while a close is queued. Verify SDK settlement without peer EOF. Refuse FIFO admission at the outbound-ID cap and verify that only the refused close settles. Reserve a close while delivery waits and verify a peer can make progress. Run overflow before the actor observes registration and verify the registered token can reserve and send the close. Let the stalled close reply or time out while the explicit close is pending; check that refusals and peer progress continue. |
| 16. Form answer admission | Admission of an SDK form answer to the Fleet FIFO settles the route's claim under the publication gate. A later route or connection seal must not substitute a cancellation for that queued answer. | Queue the answer without reading the FIFO, then seal the route and observe the original answer exactly once. |
| 17. Native conversation holds | Check holds by the configured adapter and native session ID before selecting a pool key. A change in mode, environment, version or plugin binding cannot bypass an attached route, pending prompt or setting, or unconfirmed owner reap. | Change the permission mode to another pool key with an eligible process. Verify unresolved prompt, setting and reap holds each block placement. |
| 18. Late reap proof | At the end of the bounded shutdown wait, retain the permit if there is no confirmed reap. Keep a passive subscription to the supervisor's exit result without retaining a signal handle or extending the close deadline. Release the permit and notify placement only after confirmed exit. | Let a supervisor-owned mock process exit after bounded completion; observe the connection's reap callback for that same child, with no earlier release. |
| 19. Correlated RPC replies | Match the response's typed ID to a request committed by the writer before charging SDK ingress or settling native close. Discard unmatched and duplicate responses. Charge matched replies to the originating route's reserve or the separate unattributed reserve. If that reserve is full, enqueue a correlated local error in ingress order with no wait for space. | Fill the count and byte reserves while SDK delivery is paused. Verify ordered, correlated errors at exhaustion, no charge for unmatched or duplicate responses, and a valid sibling reply while one route is full. |
| 20. Restore replay and route admission | Between writer admission of `session/load` and its matching response, never charge history to the live route quota. Discard it when replay output is disabled or the route shares a stream. On an isolated stream with replay output enabled, queue replay in wire order under a separate frame and byte budget; drop excess replay without sealing the route or retiring the stream. The matching response ends replay and queues at most one marker for the same route, outside the replay budget. Finalize the last replay item before emitting the marker as a transcript notice with only the count of replay updates dropped by the budget. Keep commands, mode, settings, and other live traffic within the normal route bounds. If the restore route has begun closing, fail the open instead of returning a handle. | Pause SDK dispatch across a history burst larger than the live quota, then complete a turn on the restored route. On an isolated stream with replay output enabled, check that replay within budget is emitted, excess replay is dropped, exactly one notice follows the last replay item with the exact drop count, and the stream stays live. On a pooled stream repeat with live state updates and require an open error on the affected route while a sibling stays live. |
| ORDER 1. Stop queued | The native-ID claim is held until every close reservation that exists or is committed has settled. Waiting for inbox space is not a commitment. A published Stop command already owns its reservation when native close is supported; enqueue does not depend on when the actor runs. | Hold the actor before dequeue. Settle the stalled close after Stop queues and verify a Continue on another stream is still `Busy`. |
| ORDER 2. Stop committed | Commit only against the live route token. Take the explicit reservation at commitment and before publishing the command. A stall can start or settle before or after commitment. If final detachment won before commitment, Stop cannot reserve or close a later registration. | Run stall settlement immediately before and immediately after commitment. Verify either no Stop commits on the detached route, or its reservation survives settlement. |
| ORDER 3. Explicit reservation taken | Reservation and commitment are one transition. The actor takes ownership of the committed reservation at teardown; it does not acquire a new one. Any other flow that takes over teardown must carry or settle that obligation. | Pause before teardown and verify the explicit reservation is already held. Dequeue the Stop and verify one explicit close. |
| ORDER 4. Stalled close started | Reserve the stalled close against the same route token before detaching delivery. If it overlaps a committed Stop, neither reservation replaces the other. A detached route cannot start a new close. With no native close, stop waiting on a blocked event send and detach the stalled route within the stall bound; other routes retain their own claims. | Start the stalled close before and after Stop commits. For an adapter without native close, hold a full sink and verify a different-key Continue can claim the stalled ID while a sibling route still works. |
| ORDER 5. Stalled close settled | Settlement clears only the stalled obligation. If Stop has committed, hold the claim even when Stop is still queued. Timeout ends the caller's wait, not the reservation for a close that can still arrive. A late matching reply can settle the wire reservation but cannot change the timed-out result or affect a sibling. | Settle the stalled close first by reply and by timeout with late proof. Verify no early detach, release or change to a sibling's work. |
| ORDER 6. Explicit close settled | Settlement clears only the explicit obligation. If the stalled obligation still exists, hold the claim. Both settlement orders use the same release rule. FIFO suppression or transport loss counts only when the close can no longer be delivered; a timeout alone does not. | Settle the explicit close first and verify the claim remains until the stalled reservation settles. Check the reverse order as well. |
| ORDER 7. Route detached | Delivery can end before either close settles; this does not free the claim. Final detachment and the last settlement may occur in either order. If there was no close reservation, final detachment alone ends route ownership. | Exercise detachment with zero, one, and two obligations. Verify other routes continue and no new delivery reaches the detached actor. |
| ORDER 8. Native ID freed | Release pool-wide ownership only after final detachment and all existing or committed close reservations settle. A lost transport must still respect any separate reap or native proof hold. A new life can use a different stream, never the old stream that bound the ID. Same-stream registration during a stalled close returns `Busy`; this is the intended change from PR 220. | Verify `Busy` before the release condition in each order. After the condition, allow a different stream and keep the old stream fenced. |
| ORDER 9. Explicit close refused before FIFO admission | A confirmed local SDK settlement discharges that exact reservation without marking the close queued. Release route ownership only after final detachment and settlement of all other close reservations. | Commit Stop during a stalled close. Settle the stalled close first. Refuse the explicit close at the outbound ID cap and verify that Continue succeeds on a different key. |
| ORDER 10. Prior native hold after detach | Final detachment removes the route owner, not an independent native conversation hold. New or Fork registration returns `Busy` while any stream for that adapter holds the native ID. | Detach the old route while its prompt remains unresolved. Verify that New or Fork cannot register the ID on another stream until the prior hold clears. |
| ORDER 11. Proven not handed off settles; maybe handed off keeps the fence | Definite non-delivery settles only the exact close reservation or restore obligation. This includes an exit before SDK submission, a correlated bridge refusal before FIFO admission, or writer proof that it suppressed a frame before sink admission. Before handing off `session/load` or `session/resume`, check the current shutdown cutoff under the controls lock. If it expired, suppress the frame and complete its pending SDK request with a correlated local cancellation. If the peer may have received the request, keep the fence until wire settlement or confirmed reap. A caller timeout is not proof. Other close reservations and independent native holds are unchanged. | Expire Stop before SDK submission, refuse restore at the outbound-ID cap, and tighten the cutoff after a restore enters the writer FIFO. Keep a sibling lease live and verify the native ID is available on a different stream after definite refusal. A dispatched restore that times out stays fenced. |

**Questions.** Agents with `AcpAgentConfig::elicitation_form` advertise
`clientCapabilities.elicitation.form`, never `url`. A session-scoped
`elicitation/create` form in an active turn becomes a blocking question
approval (§3, "Questions"). The first question includes the form message.
When a tool-call id is supplied, the tool must have started in that turn;
otherwise the form is cancelled. An unadvertised mode returns JSON-RPC
`Invalid params`. A choice's unique label maps back to its wire value.
Multi-select answers are arrays, and their length must satisfy the schema.
Numbers, integers, and yes/no answers retain their JSON types. An optional
`qN_other` field can take a typed answer for its optional choice question.
A required `qN_other` has its own text question. Skipped properties are
omitted. Fleet declines an empty form, a missing required answer, or an answer
that violates array item limits, numeric constraints, or text constraints.
Fleet counts Unicode scalar values for string length. It checks patterns with
a size-limited regex compiler and validates `email`, `uri`, `date`, and
`date-time` formats. Unsupported formats return `Invalid params` at ingress.
The session compiles admitted patterns on a blocking worker. Invalid or
oversized patterns return `Invalid params` before Fleet shows the form.

The SDK parses each envelope under the unchanged 64 MiB transport limit.
Fleet uses the SDK's method and ID regardless of field order. A nine-slot
connection-wide handoff sends parsed forms to a worker for admission. It
holds eight small forms plus one for the session to reject at its open limit.
The handoff and its active worker share a 2 MiB budget based on retained JSON
tree and ID size. Fleet counts these bytes without serializing the payload.
A confirmed form with an ID that cannot be echoed safely closes the ACP
connection with a fixed error. A reply with a null ID would leave a peer
waiting for its original request. The SDK gets at most the stall timeout to
drain writes before Fleet proceeds to process cleanup. A full handoff,
exhausted handoff budget, or full session inbox returns a server error for a
safely replyable form without holding up dispatch.
Fleet drops a rejected JSON tree on a blocking worker when the cleanup slot
is available. A busy cleanup worker does not close the connection.
The SDK does not preserve decimal number spellings. Fleet refuses numeric
limits parsed as floating-point values with `Invalid params`, rather than
treating a possibly rounded value as an exact bound.
Fleet checks numeric limits against the exact decimal answer text.
Fleet declines a number if its JSON encoding changes that decimal value.
The JSON-encoded request ID is at most 256 bytes. A session
shares a 1 MiB budget for queued form params and JSON-encoded open
approvals. Before queueing or compiling, Fleet charges the request ID and
256 KiB per pattern. The regex builder limits the program and DFA cache to
128 KiB each. Fleet returns `Invalid params` if the byte budget is exceeded
and the request ID is safe to echo.
A session allows eight open forms at most. Each open form reserves one of
eight cancellation notice slots so agent cancellation cannot lose a notice.
Fleet cancels forms that exceed the open limits with a warning. Each
form allows 64 properties and required entries each, 128 options per property,
4 KiB per mapped string and 256 KiB of mapped text. Dismissal, missing turns,
interruption, and session teardown also cancel. A dropped form responder
sends `cancel`, including when delivery races the final inbox drain. A pooled
connection settles open responders before its actors make a bounded attempt
to publish loss events, even if one event sink is blocked. Interrupting an
event flush on connection loss preserves every undelivered cancellation
notice for that final attempt. If a Close wins against the loss signal, the
actor still collects the loss resolutions and uses the bounded final flush.
If teardown starts during validation, `cancel` takes precedence over a schema
error. Fleet marks form questions as secret and strips answers from resolution
events. The agent still receives the original answer values.
Agent `$/cancel_request` closes a shown form, releases its budget, and emits a
cancellation notice. If loss settles a form before its watcher runs, Fleet
still reports a peer cancellation that the connection already recorded.
A late answer cannot reach the agent. Fleet answers an open form when it
interrupts and ends the turn as `Interrupted` even if the agent never answers
the prompt.
Agents without the capability keep their text fallback.

An ACP steer adds input to a running turn. An acceptance receipt confirms
that the peer accepted the input into that turn. Model processing is a
separate event. Fleet enables generic steering only when the ACP peer
advertises the JSON boolean `true` at `agentCapabilities._meta.fleet.steer`
in the session's `initialize` result.
Agents that require a named model, such as the Antigravity preset, still refuse steering.
Fleet submits at most one text-only
steer per turn. It sends a `session/prompt` request with a fresh ID and
`_meta.fleet.steer: true`. The peer must apply a marked request only to
the running turn.

The matching reply confirms acceptance only with
`result._meta.fleet.steerAccepted: true`. The steer reply's
`stopReason: "end_turn"` applies only to the steer request. A matching
`-32000` error with `error.data._meta.fleet.steerRefused: true` and a
reason of `late`, `cancelled`, `full`, or `not_started` confirms that
the peer refused the input. A missing or malformed receipt, a timeout,
or EOF after possible dispatch leaves delivery unknown. Fleet skips
replay when delivery is unknown.
An accepted steer keeps its original input and sender record. The ACP actor
buffers the accepted input item and its `InputSettled` event before it reports
success, and flushes both together. A link loss after the acceptance does not
discard the buffered output, but the flush can still fail if the daemon sink is
gone, and the daemon can fail to store the input. The turn keeps its history
checkpoint until the accepted input is stored. A definite refusal leaves a clean
turn history intact. A receipt that arrives after the route has closed (after
Park or Stop) releases its prompt key and publishes no input to the closed
route; receipts already in the inbox can still be processed during the close.
The daemon keeps the next send queued until the matching `InputSettled` arrives
or the call budget ends. If the receipt times out, or the budget ends while the
route stays live, the daemon marks the history failed, and a later
`InputSettled` can store the input without clearing that failure.

Only the original prompt's reply supplies the peer's turn outcome and
usage. Fleet can end the turn on that reply while the steer reply is
still pending. Fleet drains the steer request separately, and the actor
settles steer receipts in the order it receives them, and each receipt
releases its own prompt key. The proof drain stops at the matching event and
leaves later events queued. The next prompt waits for the matching
`InputSettled` until the call budget ends, or until Fleet confirms that the
route has stopped. The daemon queues a compaction request during that hold and
starts it when the hold clears and the session is idle. A daemon Stop can wait
behind an active steer call. An ACP Stop can close with a steer reply pending.
When the peer supports native close and Fleet can send it, Stop waits for the
native close reply, up to the reply deadline. After the cancel grace, an
unanswered original prompt alone does not block the next send.

An accepted interrupt immediately revokes pending approvals and sends one
`session/cancel`. After an accepted interrupt, the actor ends a steered turn as interrupted
when the replies arrive or the cancel grace expires. On grace expiry, the session
releases the turn slot. Late replies cannot end a newer turn.
If the original reply arrives after a cancel, the turn keeps the interrupted
outcome.
The prompt-bound driver test waits for the mock to register the first prompt
before steering. The mock shares that prompt's cancellation token with later
prompts.
Agents can also opt in to compaction
(`compact_by_command`). The actor processes earlier command-list updates before
deciding whether to send `/compact`. Ordinary prompts and steers cannot send
this command. The actor refuses compaction while an earlier prompt remains
outstanding. The native reference carries unsettled state across reattach.
A prompt settles on its own reply or confirmed exit of its agent process.
A daemon response with `queued: true` does not confirm ACP acceptance.
Fleet registers the `/compact` prompt before it reports ACP acceptance.
It reports acceptance only after the writer queue accepts the prompt.
Writer acceptance does not mean that compaction is complete.
For agents with either switch, and for every agent that advertises steering and
does not require a named model, the turn's permission policy applies only when
exactly one outstanding prompt belongs to the active, uncancelled ordinary turn.
The actor orders permission responses with prompt replies.
The guard keeps the prompt ledger locked through the response commit. An
answer must be claimed before it can commit. A deadline abandons an
unclaimed answer. A claimed answer returns the decision sent, even if the
deadline passes. The daemon does not apply a second approval deadline. An
ambiguous request produces a cancellation notice. If a shown request loses
eligibility, the adapter reports the cancellation it sent, not the requested
approval. Transport loss alone does not release the reattach guard. A
successful wait or shutdown confirms exit for the old process only.
Compaction never grants permissions, even in FullAccess.
Compaction refuses question forms. For guarded agents, an ordinary form and
its answer must belong to the same sole active prompt.

For Antigravity, a turn with an active `run_command` times out after 60 minutes
without turn progress. The timer counts only time outside approval waits.
Fleet requests cancellation, fails the turn, and marks the unfinished tool
call failed. Fleet retires the adapter when its lease is released and preserves
the existing process-exit checks. Running the command again requires a new
request.

A `/compact` prompt has 120 seconds to reply by default. The actor checks
its queued replies before enforcing the deadline. If there is no reply,
the actor sends `session/cancel` and releases the turn slot even if the
event sink is full. The failed turn end follows the events buffered for
that turn. A successful response emits a manual `context_compacted`
notice before the turn ends. The command takes no summary instructions.

**Permission model (ACP).** Only the first permission request for a live tool
call announced in the requesting session's current turn can receive an
automatic one-time allow. The session must have `FullAccess` with no mode edit
pending. Flush the tool item before `answer_approval` commits under the turn
lock. Other ACP agents still need a complete, displayable target from the
same request, with absolute paths for file targets.

Antigravity FullAccess works like Claude and Codex: it trusts the configured
agent binary and its working directory. Fleet does not check the tool kind,
title, command, MCP server, or arguments for automatic approval. Fleet selects
`allow_once` only for the first permission request of a live, announced tool
with unambiguous turn ownership. It cancels other permission requests without
a card, including when `allow_once` is missing or the tool ID recurs in a later
turn. A later refusal cannot block an otherwise eligible first request. Fleet
keeps a bounded history of tool IDs for the session. If it cannot track a new
ID, it cancels the request. The 32-request turn limit does not apply to
Antigravity. This policy also covers permission requests for `AskUserQuestion`
and `ExitPlanMode`; actual question forms still require a person. The adapter's
`permission_auto_approved` notice stays internal.
A running delegate keeps its mode after its parent is downgraded.
An oversized reject-only permission request can receive a JSON-RPC internal error instead of `cancelled`.
A duplicate permission request is answered when the event sink takes its cancellation.

For other ACP agents:

| Request or condition | Decision |
| --- | --- |
| First request, live announced tool, tool item flushed, automatic authority still valid, and a complete same-frame target | May select a one-time allow at the commit point |
| Ingress records a refusal for the same tool in the same prompt interval before the allow commits | Route the outstanding request to the person with a notice, unless the request has already settled |
| A same-tool refusal reaches the bounded reply queue's limit | Publish one ordered batch and show a notice; any valid retry for the tool in that turn goes to the person |
| Unknown or stale tool call ID, subsequent request for the same tool ID, or missing target proof | Route to the person with a notice |
| The turn reaches 32 permission requests | Turn off automatic approval for the rest of that turn; route to the person with a cap notice if automatic authority still applies, without scheduling a restart |
| No one-time allow option | Route to the person; a reject-only request is not automatically cancelled |
| `AskUserQuestion` or `ExitPlanMode` | Route unchanged to the daemon |
| Already-refused responder | Report the refusal without opening a card; apply any terminal status before handling the next request for the tool |

Count every permission request for the active turn, even if validation or
the queue budget refuses it or the tool ID cannot be stored. Check option
count and tool and option ID lengths at ingress, before waiting for inbox
space. A refusal that has already been answered never waits for inbox space.
If the inbox is full, retain the refusal in its wire-order interval between
prompt replies. The actor accounts for that interval before ending its turn
or considering an automatic allow in that interval. If no turn has started,
report the refusal and retain its accounting for the next turn. Each interval
retains at most one inbox's worth of tool details; additional refusals still
count toward the turn limit.
An outstanding request watches for same-tool refusals in its interval
between queued prompt replies. This applies to queued and deferred refusals.
A completion ends watches for its own prompt generation, not for a later
turn. Check the gate at Fleet FIFO publication, after checking the prompt,
sink, and connection.
Keep one set of bounded tool IDs to detect repeated requests before the
cap. Discard the count and set at turn end, not on a mode edit. The cap
does not withdraw connection authority or change existing open-request
limits. Ordinary manual approvals do not report automatic approval or
cap notices. A manual retry reopens a denied tool card, but cannot undo
an agent's completed or failed status. When a request omits its input,
the manual card retains announced input for display, not as automatic
approval evidence. There is no outcome or wire request-ID history,
and no cross-turn replay guarantee. Resume routing is unchanged.

**Ordered permission reply admission.** Fleet claims
permission requests at the public SDK `Channel` boundary, before the SDK
creates a responder. The pinned SDK's consuming responder cannot publish an
ordered batch. A bridge takes SDK output from `Channel` in FIFO order and
publishes it to the same Fleet outbound FIFO as prepared permission replies.
One writer serializes and sends every entry. An internal batch entry expands
into consecutive individual replies, not a JSON-RPC batch on the wire.
The bridge has 64 SDK output frame credits. Each inbound claim provides credit
for one queued or in-flight reply, independent of the bridge. The reader
does not wait for inbound request credit. A valid permission request waits for
space in its route inbox up to the existing stall timeout. A queued answer to
a request withdrawn by the peer is a no-op even if prompt cleanup removed the
request first or the session is draining its inbox. An unknown request ID still
returns an error.

**Ingress accounting.** Registered routes each have up to
3,072 ingress slots, 16 MiB of ingress bytes, and 1,024 request claims with a
16-claim refusal reserve. Shared streams use the window and per-route
budgets in the lifecycle table. Unattributed input and unattributed
responses have separate reserves of 4,096 slots and one maximum wire frame
each. Attributed responses get that budget divided by the process's session
slot count for each route token. At exhaustion, a compact local error uses
the matched outbound request's existing credit until the SDK consumes it.

| Frame or condition | Budget charged | When | At exhaustion or settlement |
| --- | --- | --- | --- |
| Request | Route ingress and request claims, with a refusal reserve | Resolve the route token for accounting and verify that same registration when inserting the claim | Discard the frame if registration changed. Ignore live duplicates before charging or sealing; at route exhaustion, refuse, seal, and settle only that route |
| SDK-owned request on a strictly sealed route | Claim credit for the attached route, or unattributed claim credit after detachment | Under the gate, after verifying the route token and typed ID | Send one correlated refusal without SDK dispatch if credit is available; excess cannot block or close a pooled peer |
| Notification | Route ingress | After route or live claim correlation | Replace the first overflow with one ordered stall marker and seal only that route |
| Matched response | Originating route's reserve (separate reserve if unattributed), or existing outbound credit for a compact local error | Correlate the typed outbound ID and its originating route before charging | If that reserve is full, enqueue one correlated local error to the same SDK waiter in ingress order; do not wait for space, seal a route, or charge a sibling's reserve |
| Unmatched response | None | Drop after the ID lookup and before charging | No reply, seal, or connection close |
| Duplicate response | None | Drop after the first response consumes the ID and before charging | No reply, seal, or connection close |
| Unroutable frame, including a request whose route registers after classification | Unattributed ingress and, for a request, unattributed claim credit | After the initial route lookup misses; do not adopt a route that registers before claim admission | Route-less forms and permission requests use owner-specific refusals without SDK dispatch. Other SDK requests keep normal no-route dispatch while request credit permits. The full-backlog reader uses the same refusal path. At unattributed credit exhaustion, ignore the request without changing route or connection state |
| Valid permission request at a full inbox | Existing route request charge; no new refusal charge | After validation and correlation | Wait within the route stall timeout; on expiry, settle the request and stall only its route |
| Answer to a withdrawn request | None beyond the original claim | After checking settlement for the live claim | No-op; no second reply and no error to the person |

Ingress budget exhaustion never closes a pooled connection. Route-level overload on an isolated stream follows the existing lifecycle drain deadline.
The bridge admits up to 4,097 outstanding SDK request IDs per connection.
Reaching that limit retires the process from new placement. Its existing
leases and requests continue. After the last lease leaves, wait within the
existing idle cutoff for outstanding replies and guarded settings before
starting the bounded wire drain. Only confirmed reap releases its retained
process capacity.
It refuses new requests at the limit with a local correlated error. At most
one such error waits for the SDK to consume it, independently of the reader
and writer. A close the writer suppresses keeps its outbound credit until
the SDK consumes the local cancellation. The writer does not wait for it.
The writer makes an admitted ID eligible for correlation at sink admission.
The first matching response consumes correlation; its credit stays charged
until the SDK consumes the queued result or error. A cancel notification
leaves correlation live for the SDK's eventual response. Suppression never
makes the unwritten ID eligible for a wire reply.

Keep one automatic candidate per route and at most 16 held refusal replies.
The actor still validates under the turn lock. Under the route, tool and
prompt generation gate, publish either the prepared allow or one batch of
the held refusals in receipt order. Every outbound permission result (allow,
deny, cancel, withdrawal, or peer cancel) uses this same publication gate.
A cancel or withdrawal revokes every armed automatic-allow watch for its
route, tool, and generation before publication. An automatic allow publishes
only while its watch is still armed. At capacity, revoke the uncommitted
candidate and publish the held prefix and the incoming cancellation as one
step. Do not take a seventeenth waiting slot. A matching refusal recorded
before publication vetoes the allow and leaves its request for the person.
If the allow already published, append the refusals after it; do not revoke
it. Other tools, generations, and routes do not wait. Publication commits
the choice. No serialization, writing, or spill queue is part of the gate.

Start the existing route stall budget when the first refusal is held. On
expiry, use the same gate to revoke an uncommitted candidate and publish the
held prefix. Enforce the deadline independently of the actor. The dispatcher
does not wait for the writer or actor to admit a reply. A pooled peer keeps
receiving updates when the per-route refusal FIFO fills.

Charge attributable ingress frames and request credits to the registered
route. If that route runs out of credit, publish a correlated overload error
for a request from the route, seal the route, and settle its held claims under
the same gate. One reserved reply and one dispatch marker suffice for the
seal. This work does not consume a pooled peer's credits or close its
transport. The reader keeps separate reserves for unattributed SDK responses
and other unattributed frames. A route-less form or permission request uses
unattributed refusal credit and does not reach SDK dispatch. Other SDK
requests keep normal no-route dispatch while their request budget permits,
because some requests use connection-level handling. The reader uses the same
refusal path when its unscoped backlog is full. If a route registers after
classification, keep the request unattributed and do not dispatch it to the new
route. While refusal credit is available, send one correlated response on the
same connection: cancel a form, return a cancelled permission outcome, or
return `request_cancelled` for another SDK request. If refusal credit is
exhausted, ignore the request without changing route or connection state.
Frames over these reserves are not admitted; their capacity does not affect
registered route credits or close the transport.

- **Request IDs:** Use one typed inbound ID namespace per connection, shared
  by Fleet and SDK peer requests and separate from outbound request IDs.
  Assign each live claim a unique token. Carry it on Fleet replies. Use a
  private per-claim ID for an SDK-owned inbound request and restore its
  original typed ID at the writer. A duplicate may count as a refusal at
  its dispatch position, but cannot replace or settle the original claim.
  Release on completed write or loss by matching the claim token, not the
  response ID. In particular, an uncorrelated SDK error with null ID releases
  no claim. Keep no history after release.
- **Cancellation:** Bind `$/cancel_request` to the live claim it names at
  ingress. A Fleet-owned cancel uses a private entry on the same ordered
  dispatch path as permission requests; an SDK-owned cancel uses the claim's
  private SDK ID. SDK 5.0.0 marks the request cancelled but leaves its reply
  unsettled. Ordered dispatch, not transport arrival, races publication.
  Under the same gate, a Fleet-owned cancel that wins settles that claim
  `cancelled` in its ordered position. A Fleet-owned cancel after publication
  or a cancel for a stale token cannot affect a reused ID.
- **Exactly once:** Register each admitted Fleet settlement slot at receipt.
  Share it with queue, actor, and deadline paths. Successful publication
  claims it once for allow, refusal, or cancellation. Expiry uses that same claim for
  held replies; revoking an allow does not consume the manual request.
  Atomic publication is not atomic delivery. A write failure closes the
  transport and marks unsent or uncertain replies lost. The peer may see a
  prefix of a batch and then EOF. Settle unclaimed slots locally on loss.
  Never retry a published reply.
- **Interrupt:** Sweep that live route's pre-interrupt claims in receipt
  order, including ordered ingress, the inbox, the approval store, and the
  held refusal FIFO. Those replies publish before `session/cancel`. New
  permission requests received on the interrupted route stay on ordered
  dispatch but can publish only `cancelled`, after the held refusals. They
  cannot become approvals, even if a new turn reopens the route before
  dispatch. The cancellation reply lets the agent finish a prompt that is
  waiting for it. New SDK-owned requests on the interrupted route get a
  correlated cancellation error without entering the SDK handler. A pooled
  peer is unaffected.
- **Shutdown:** Seal the route when close commits. Settle its remaining claims
  before the native close. If the actor and a detached stall task both close
  the route, their reservations share the same strict seal. Keep it until
  both settle, Fleet confirms suppression, or the transport can no longer
  deliver them. Caller timeout does not release a reservation.
  If the cancel publication deadline passes before SDK submission, settle
  that unsent close reservation as in ORDER 11. The strict seal belongs
  to the registration. A live duplicate remains busy. A later life of a
  bound session ID uses a different stream. Claims already received keep
  their original route token. On stop, EOF,
  process exit, or transport error, seal
  the whole connection and sweep all already-held permission claims. Later
  dispatch cannot settle swept claims again. Do not dispatch new requests on a
  strictly sealed route. With refusal credit available, cancel new permission
  requests while the close is outstanding and send a correlated cancellation
  error for SDK-owned requests. A duplicate live request does not publish a
  second reply. After detachment, drop late permission requests and refuse new
  SDK-owned requests within their refusal budget. Requests past the connection
  seal are lost with the transport. Capture the one existing shutdown deadline
  at seal. Use it
  for settlement, publication acknowledgments, SDK drain, and Fleet writer drain.
  No connection shutdown phase starts a new budget. A native session close on
  a live connection gets its own close timeout after the route drain. An input
  read or framing error stops admission but the writer still drains queued
  replies to a peer that can read. On write
  failure or timeout, close the transport and mark unfinished writes as lost.
- **Other traffic:** Feed one SDK ingress FIFO. Replace each intercepted
  permission request or Fleet-owned cancel in place with a private dispatch
  entry. Only Fleet creates these entries; they never go on the wire. SDK
  requests, responses (including prompt completion), and notifications keep
  their dispatch positions. On output, already-published entries keep FIFO
  order and nothing splits a batch. The required cross-source orders are:

  | Required writer order | Publication acknowledgment |
  | --- | --- |
  | The exact prompt generation's `session/prompt` and its preceding SDK setup frames before an automatic allow | `PromptPublished`: the bridge acknowledges the tracked prompt ID for that generation after appending the frame to the Fleet FIFO. The actor waits outside dispatch within the admission budget. An earlier prompt's acknowledgment does not cover a steered prompt still in SDK output. No acknowledgment for the exact generation means no automatic allow. |
  | Check replies held at interrupt before `session/cancel`; cancel before `session/close` | Held replies are published before Fleet submits the SDK cancel. The cancel carries a private ticket that the bridge strips before publishing the frame. The bridge acknowledges that ticket (`CancelPublished`) only after publishing the cancel. The close path waits outside dispatch within its close timeout. |
  | Accepted SDK output before final writer shutdown | `SdkOutputDrained`: the bridge acknowledges SDK output EOF after publishing its last frame. Teardown waits for the SDK drain to finish and for this acknowledgment before sealing the writer FIFO. It waits outside dispatch under the same shutdown deadline. |

  An independent SDK frame not yet in the Fleet FIFO has no order relative
  to a Fleet reply, even if the SDK has submitted it to `Channel`. This is
  safe because unrelated replies correlate by ID and do not carry a prompt
  or shutdown dependency. A missing shutdown acknowledgment does not permit
  a later control frame to overtake an earlier one.

Use event-gated in-process tests, not sleeps. Pause an allow before
publication and deliver 17 same-tool refusals. Check for no automatic allow,
ordered cancellations, and pooled peer progress. Also test allow publication
winning, unrelated refusals, and expiry with a paused clock. Check typed IDs,
live duplicates, ID reuse, and uncorrelated null errors. Dispatch a cancel
on each side of publication and verify exactly-once settlement. Include a
cancel that arrives before publication but dispatches after it, and a stale
cancel after ID reuse. Pause the SDK-to-Fleet bridge with a steered prompt
pending and interleave requests, responses, and notifications in both
directions. Check the exact generation acknowledgment, peer progress, and
that no other frame splits a published batch. Fail both a whole frame and a
partial frame mid-batch. Check that the peer sees the written prefix and EOF,
with no retry. Inject a read error with a held cancellation batch and keep the
peer's read half open to check that the batch drains. Fill one stalled route's
input backlog and check that a pooled peer still receives its update. Seal while
a claim is still in ordered ingress. Expire the
single deadline across both drains with pending requests in each slot
location. Check the exact writer order: check reply, `session/cancel`,
`session/close`.

If the inbox is full, settle open permission cards and cancel the active
turn before waiting for space, unless the client holds a form or a permission
request that has not reached the approval store. A dropped reservation in
those cases leaves the turn untouched. If the reservation succeeds or times
out, settle held forms and cancel the turn before queuing close or returning
the timeout, unless queued permissions still need settlement. In that case,
the actor settles them and sends the cancel on a successful reservation.
Forms answered at receipt take no validation queue slot.
If the validation queue is full, refuse that request without closing the
connection.

The session's turn lock (`Shared::turns`) is the
single owner. Under it, or ordered by it with no check-then-act gap: every
permission answer, every `session/cancel` (interrupt, `cancel_turn`, and
`close_and_cancel` for a stall or a dropped handle, which sets `closing` and
answers the open requests `cancelled` in the same step, before the cancel),
every native mode request, `closing`, the registered mode edits, and automatic
authority (`TurnState::automatic`). *Automatic authority is monotone within
one harness connection.* (a) It is set once, at open or reopen, only from the
mode fleet authorized: the session row's mode, which a harness report may
lower but never raise, so a resume never starts from a mode the agent gave
itself. (b) During the connection it only goes off, at once and under the lock,
before the daemon acknowledges anything: on a downgrade edit (when the daemon
registers it, `HarnessSession::begin_mode_edit`), an agent mode report below
full access or an unmapped one, any mode edit that fails, is stale, or is
unsupported or deferred, and any failure or doubt at open (a full-access switch
that fails, a start mode fleet cannot map with no lower mode to report). A mode
edit's timeout is decided under the lock against its completion: either the
edit is still open (abandoned and withdrawn in that step) or it completed first
and its result is returned; a completion answers its waiter in that same step
under the lock (its success, the agent's error, or "superseded"). Every
withdrawal is reported to the daemon once
(`HarnessEvent::AutomaticWithdrawn { at_open }`, where "at open" means before
the open's events, after any replay and the startup mode reconciliation; the
daemon also reads it with `HarnessSession::automatic_withdrawal` before a
turn starts, since events wait behind commands), which keeps the same flag for its own
automatic allows (`automatic_withdrawn`) and treats full access as deferred:
the notice `permission_mode_deferred`, and a restart before the next turn (for
a withdrawal at open, only once full access is set again, since a restart would
meet the same cause). (c) A raise back to full access may switch the
agent in place, but automatic allows come back only from the restart the
daemon does before the next turn (or a reopen); the person gets
`permission_mode_deferred` meanwhile, and requests go to the person. Once a
request goes to the person, a mode edit does not revisit that decision. (d) A
request withdrawn by the agent (`$/cancel_request`) cannot be allowed;
check the responder at the commit point. The adapter verifies file targets
in read, edit, delete, move and search requests. The displayed target must
name every location and diff path without truncation. Each path must be
absolute and must not contain a parent component. The adapter cannot resolve
parent components through the agent's file system. An explicit null for an
optional field has the same meaning as omission. A move must identify two
distinct paths. Full access does not require the full diff text. (e) One check
(`TurnState::automatic_allows`) decides every automatic allow. The adapter
does not accept automatic allows for cards it handed to the daemon. One
function (`send_answer`) writes every answer, cancel and compaction deny to the
agent (the router's own refusals and the open-request caps' error replies are
written outside it: they can never allow). Every allow goes through the
actor's commit point (`Shared::answer_approval`). A person's answer is not
checked against the mode but must be for an
open request of a live, uncancelled turn, and is recorded only after the SDK
accepted it. A tool the daemon routes by its own policy (`DAEMON_ROUTED_TOOLS`) reaches
the daemon unchanged: the adapter neither allows nor cancels it. A deferred
flush does not qualify for automatic approval. If interrupt or teardown
cancels a permission while its target is being flushed, the actor also
settles the tool item. The commit checks connection liveness and the daemon's
event receiver after the flush. The SDK enqueue is ordered with connection
shutdown and receiver closure, so neither can be followed by an automatic
allow. Observing clean output EOF, a transport I/O failure, or process exit
and closing the approval gate are one step, before the SDK shuts down.
A rejected mode edit falls back to the mode the
agent last confirmed (`ModeSurface::confirmed`), never to the optimistic one,
so a rejected downgrade is never reported. In the daemon, the session row keeps
two modes: `permission_mode`, which shows what the agent runs (a harness
report corrects it, a switch the harness took back included), and
`authorized_mode`, the mode fleet authorized when a report raised the shown
one above it. A report lowers both, never raises the authorized one; a
reopen runs the authorized mode (`Session::reopen_mode`); no restart is
scheduled for such a report and automatic approval stays off
(`permission_mode_not_taken`). A daemon-routed tool's announced name counts,
read before the request's fields are merged, so a request cannot rename it
away. A mode the agent reports live during `session/load` applies (it is
state, not replayed history). An agent with no mode surface that fleet
opened in full access keeps automatic approval (the authority came from
fleet at open and nothing lowered it); it still withdraws on any doubt. On
`close`, every request the client holds is answered `cancelled` before
`session/cancel`: open approvals and forms admitted by ingress, including
before validation, are answered under the turn lock. Interrupt and close
stop form admission before cancelling those responders. The next turn
resumes admission after an interrupt. When a permission request is still
queued at close, the actor settles it before sending the cancel. One
deadline (the stall timeout) bounds the teardown's drain, its final flushes,
and any wait for `Exited` sink space. Urgent reports stay queued until the
sink accepts them, including when teardown interrupts a blocked drain.
On stop, detach the route and wait for native `session/close` up to its
own timeout before publishing `Exited`. If the drain deadline has already
passed, enqueue `Exited` only if the sink has room. While an earlier mode edit is
unconfirmed, the mode cache is only what was asked for: an edit that would be
"nothing to send" against it is sent again, so a retried downgrade is
confirmed by the agent or fails, never reported applied from the cache. A
downgrade the agent rejects still withdraws, and the daemon gives the notice
and restarts before the next turn. Question forms (`elicitation/create`) share all of this: one store
(`PendingApprovals`, one lock) holds permission requests and forms, each with
its own limits (32 requests and 1 MiB; eight forms and the form byte budget);
a form's answer is claimed and committed by the actor at the same commit
point, under the same turn and connection rules, and is never automatic (an
answer with an epoch is refused); interrupt, connection loss, the stall and
dropped-handle path and teardown cancel both kinds through one path
(`PendingApprovals::cancel_all`, `cancel_pending_approvals`). (f) Teardown closes the inbox, then drains it until every permit
taken before the close is used. One deadline (the stall timeout) bounds the
whole drain, the work per message included (a full sink on a prompt reply or the
open's events); when the deadline passes, or the sink closes under an event,
what is left is settled (requests cancelled) and logged, and nothing more is
emitted, so no step blocks on that sink. Each mode edit
has an id and a generation: only its own completion settles it, and a
completion that is not of the newest edit, or that comes while closing, is
dropped with an error and changes nothing else. A compaction turn denies every
request first. The daemon proposes no automatic allow for ACP and sets no
outer deadline on its answers. It still cancels a blocking request of a turn
that ended, was interrupted or is closing, and denies a delegate's
`ExitPlanMode` (`auto_respond`). A turn begins, its `StartTurn` is queued and its
prompt is handed over in one critical section, and every permission check
reads the turn under the same lock, so no check sees a turn before its
hand-off; the prompt reply enters the inbox in wire order for every agent.
Nothing awaits while holding the lock: a mode edit sends its native request
under the lock, waits for the agent's confirmation outside it for at most the
stall timeout, and returns an error on that deadline or at teardown. "Sent"
means the SDK accepted the reply for sending. Requests are bounded: more than
16 options, an option or tool-call id over 256 bytes, or duplicate option ids
are cancelled; over 32 open requests or 1 MiB of open approval events, or the
router's 4 MiB per-session queued-byte budget, are refused with an error;
refusals the router answers itself wake the actor, which reports them as a
session notice. Tool titles are cut to 4 KiB, names and labels to 256 bytes.
Limit: ACP gives no prompt id, so traffic an agent sends for an ended prompt
after the next hand-off counts as the new turn's; it is never approved
automatically unless its tool call was shown in that turn.

**Multiple permission cards (ACP).** Track each card separately for its tool
call and turn. A non-terminal tool remains `AwaitingApproval` while any card
is open. When the last card settles, show `Running` if any committed answer
allowed the call, or `Denied` if none did. Cancellation and send failure do
not count as allows.

Keep raw state, event delivery and ordering identical to `main`. This covers
tool announcements and updates, permission intake and refusal, the per-turn
request count and seen-tool set, automatic commits, person answers, agent
withdrawal, send failure and reinsertion, terminal retirement, eviction,
turn end, and interrupt, close, stall and connection-loss cleanup. Keep the
router's queued-byte charge separate from the pending store's count and byte
reservations. Take and release each at the same points as `main`.

A withdrawn request stays pending until the normal answer or cleanup path
consumes it. Do not remove it in an urgent handler ahead of queued commands.
A queued person answer settles it as `Cancelled` (`allowed = false`), as on
`main`. Raw tool updates alone drive native wait routing, starting with the
first reply that changes raw status. The display is a separate, bounded
per-turn projection. It never writes raw state or delays, suppresses, or
reorders raw events. Live display updates do not share the durable flush
that an automatic allow waits on. Ready raw events go first.

The projection is in memory only. Publish each tool's own display status,
not the session status. Publish a display-only upsert only if the item's
original position is known. A terminal agent status takes precedence;
`Pending` or an absent status does not clear a settled card outcome. An
untracked tool uses its current raw status. Bound evicted item snapshots
per turn separately from tool keys. At the snapshot cap, send a final
in-memory update for the oldest snapshot before retiring it. Use its known
terminal status, or `Failed` if it is unfinished. On an interrupted or
failed turn, likewise finalize retained unfinished snapshots as `Failed`.
Each retained snapshot shares the position assigned by its raw upsert.
Publishing it does not require the daemon's item-order cache or a store read.
The live mailbox coalesces by item and lets a final update displace a
preview. If it fills with finals alone, report the overflow in the daemon
log and retain the newer update; do not block the raw lane.

The store receives only raw item writes. Transcript reads, including after
a restart, show the stored raw status even for a settled card, as on `main`.
Exit does not wait for display persistence. Persisted card outcomes are a
separate task.

The differential test `approval_projection_preserves_main_raw_trace`
replays the same inputs and barriers with the projection on and off against
checkpoints recorded on a pinned `main` revision. Compare actual router, actor,
SDK and daemon results: pending IDs and reservations, raw tool identity and
status, eviction order, raw event delivery and routing, person-answer results,
and SDK enqueue outcomes. Cover blocked durable delivery and blocked display
delivery separately. Cover withdrawal, send failure, terminal refusal with an
open card, eviction and the first request after an announcement or status-only
update, turn cleanup, and the router byte and both pending-store limits.
Check projected items separately. Regenerate the pinned baseline with
`bash scripts/capture-acp-approval-trace.sh`. The capture uses a separate Cargo
profile in the worktree's `target/` to keep the baseline artifacts separate.

**ACP lifecycle storage.** Additive migration 0020 indexes
saved ACP sessions by native ID and namespace, including hidden sessions.
The index is non-unique. Classify each row in the index: an explicit
`native.extra.acp_namespace` qualifies only if its agent equals the saved
`harness.agent` and its store label is valid for that agent. A routed
binding also needs a saved endpoint. A row without an explicit binding
can derive one from its saved agent and endpoint.
An invalid or unresolved binding is indexed by native ID with no qualified
namespace, not by a fallback namespace. If any such row has the requested
native ID, or more than one row qualifies for the requested key, lookup is
ambiguous: neither a saved owner nor a free key. The migration retains all
legacy rows and does not invent operation outcomes for them. The store
pins the binding separately from the session payload, which an endpoint
edit preserves except for the fields the edit intentionally changes.

Migration `0030_acp_new_reservations.sql` installs checked New reservations,
archived ACP bindings, and Fork ownership evidence after the dispatch-repair
migration (`0029_dispatch_repair.sql`). A v28 store applies both in order.

`acp_session_operations` keeps one pending or failed operation per
namespace and native ID. Each record keeps the Fleet session ID, binding
generation, unique attempt ID, kind (`detach`, `close`, `restore`, or `fork`),
and the original route selector. Keep the non-secret routing information
not derivable from the key, including the configured endpoint ID when
routed. Resolve credentials from current configuration; never store them
in an intent. A failure records its reason and settlement status. Each
transition checks the operation kind and attempt. A close retry uses a new
attempt and requires a settled failure. The predecessor attempt stays
reserved until the retry settles. Reconciliation without dispatch keeps
the prior failure, if any. A pending native close has a durable reply deadline.
The deadline uses wall-clock time so it survives a restart. A backward clock
jump can let an expired attempt pass the deadline check. The writer isolates
a close success from other queued writes. The cutoff is entry to `COMMIT`:
in the open writer transaction, after all commands apply and the `COMMIT`
statement is prepared, check the deadline immediately before executing it.
A caller's explicit batch stays atomic and must meet the earliest deadline
of its close successes. Time spent waiting for the writer counts. A stall
inside SQLite's `COMMIT` after entry can delay durability past the deadline;
it does not invalidate the outcome. Ordinary upserts and deletes continue
to accept legacy rows and do not change operation records. The storage
change does not change daemon or harness
behavior before the lifecycle switch.

*Native-key ownership contract.* A key is `(configured agent, store label,
native ID)`. A unique, qualified row identifies the saved owner. Each saved
binding has a durable generation. Allocate a fresh one on insert or binding
change, including a change to or from unresolved. Preserve it for edits
that leave the binding intact. Never reuse a generation on recreation or
on a move back to an earlier key. In the publication transaction, check
the current qualified owner and generation against the intent. The intent
continues to reserve its original key even if it loses publication authority.

An ordinary write does not move a live claim. At the lifecycle switch,
serialize delete and rebind with that claim. Before removing a live binding,
keep its existing intent, or record a teardown intent for the old key,
generation and route in the same writer transaction as the row change.
The old attachment retains teardown authority until it retires. Never
commit the row change without the handoff. If the writer wait times out,
report failure and keep the claim fenced until a bounded reconciliation
confirms what committed. A clean cold row needs no teardown intent.
The original attachment may drain and detach locally under its old claim;
this is not a new recovery RPC. An in-flight restore or fork keeps its
intent fenced during that cleanup. If teardown needs a separate intent,
replace the old intent with its teardown successor in one guarded writer
transaction after the old work settles. Never clear the fence between them.

| Operation | Ownership and pending intents |
|---|---|
| Open (new) | Hold one live claim on the returned key through publication and attach. The writer rechecks that the Fleet ID and saved key are free, including no ambiguity or intent, before inserting. |
| Fork | Hold the source and checked target claims through the copy commit; hold the target claim through registration. Check and reserve the target in the store after live admission and before attaching the child or replaying its traffic. The copy writer rechecks the source owner, generation, attempt and target receipt, then marks the copy committed. Registration publishes the child and finishes the exact pending source fork attempt atomically. The child that owns the receipt can reconcile once after source teardown, but cannot publish if that attempt is missing or superseded. Preserve the receipt and never change a successor intent. |
| Late Fork reply | Reserve the child against the exact source attempt before dispatch. A late distinct ID stays evidence unless both ownership checks and that reservation prove it belongs to this attempt. A checked late reply earns a cleanup-only receipt, never a copy or publication receipt. The original attempt closes the owned child; keep the evidence if cleanup is unconfirmed. |
| Close / detach | The recorded owner reserves the key. Before merging the final row, validate its agent and native ID and any explicit namespace, including its store label, against the close key. Omission uses the saved binding. Commit the final row and outcome together only for the same owner generation. |
| Restore | The saved owner reserves the key. Complete only for the matching pending kind and attempt while that owner generation still owns the key. Otherwise reconcile the old intent separately; do not publish a restore. |
| Delete | Release the saved claim, not the live teardown claim or intent. Recreation gets a fresh generation. |
| Re-key | Bind a different native ID only with a deliberate binding for that full key. Copied namespace metadata leaves the new ID unresolved. Retain old intents at their original keys. |
| Agent change | Require a deliberate binding for the new agent; never infer one for the existing native ID from a new agent field. Without it the edited row is unresolved. Retain old intents at their original keys. |
| Namespace change | A deliberate binding supplies the new agent, store, native ID and route together, verified by the operation that establishes the reference. An ordinary metadata write does not establish a new binding. A binding change never transfers an intent. |
| Store label | Antigravity `primary` is the native sign-in store; `routed` is separate. Custom agents use only `primary`. Before an endpoint-only edit, persist the old binding derived from the pre-edit row. The driver uses the saved store label and refuses an endpoint that conflicts with it. |

*Recovery after ownership changes.* Read operation records directly by
their original keys on restart, without joining to session rows. Act under
the key's claim using the persisted route selector; refuse dispatch if it
cannot resolve to the original store. In the writer, match the recorded
owner generation, kind and attempt, not a replacement row. Reconcile
provably unsent work separately and preserve a prior failure on an unsent
retry. With a replacement owner or ambiguity, do not dispatch the old
attempt or a retry. A replacement row cannot attach while the intent
fences the key. A definitive in-budget close success can retire only
its matching intent without writing a row. Settlement proof alone can
retire a non-close intent once it cannot affect another attachment. For a
close with no such success, record failure without writing a row; mark it
settled only with proof. Keep the key fenced and report the conflict while
the replacement owns it, even if the failed close is settled. If the
replacement releases or rebinds its saved key and no live claim or
ambiguity remains, a fresh rowless retry may use the original route after
settlement proof. Only matching success clears the close failure. Recovery
never recreates the old row or changes the replacement's row or intent.
Include the writer barrier in the 40-second lifecycle gate (or the earlier
caller deadline). Use the same close settlement budget with or without a row.

At the lifecycle switch, a person who owns the Fleet daemon can repair a
conflicting or ambiguous binding with `fleet session repair-acp-binding
<session>`. Agents cannot perform the repair. Report exactly: “ACP native
binding is conflicting or ambiguous. A Fleet owner must run `fleet session
repair-acp-binding <session>`.” A committed repair or a conflicting owner's
release or close triggers a bounded recheck and, if eligible, a fresh retry
on the original route. A remaining conflict or missing settlement proof
keeps the fence in place. The command confirms a cold row's saved binding
or an explicit namespace with a compatible route. It does not choose between
competing rows or clear an unresolved operation.

An older build refuses schema 20. To roll back, use the registered
pre-upgrade snapshot and account for writes made since that snapshot.

**Native session lifecycle (ACP).** A resume waits for any close
of the same native session. The ACP driver owns one live lifecycle claim per
qualified native key (configured agent, store label and native ID) across the
pool. A pool key or connection does not grant a second claim. The pool's #234
wire guard separately reserves the configured adapter and raw native ID across
placements. The wire guard and the lifecycle fence both apply; neither replaces
the other. The daemon's live index tracks actor readiness, not native ownership.
The store owns the durable intent and outcome described above.

| Runtime state | Owner and transition | Resume action |
|---|---|---|
| Closed | No live claim and no unresolved intent. A restore claims the saved key before selecting a connection. | Resume the active ACP adapter's saved ID even without any turns. If that adapter cannot resume, refuse before opening and keep the row unchanged. If the saved conversation cannot be opened, report the failure and keep the record; do not replay history into a new conversation. A row with no saved ACP ID, or with an ID saved by a different harness or adapter, keeps the existing fresh-open and handoff rules. |
| Opening | A restore or a checked creation target owns the key through attach and publication. Close can revoke readiness before publication. | Wait for readiness or retirement. Reuse only the same Fleet session's ready actor. |
| Open | A ready attachment owns the key. Reuse and close acceptance check the same claim. | Reuse the ready actor only if that check wins against close. |
| Forking | One fork holds the source reservation and claims the checked target before publication. The commit claim, not native open, decides its order against teardown. | Wait for the source claim to change, then recheck the actor and intent. |
| Closing | An accepted Stop or Park owns the key before inbox delivery. A repeated Stop joins it; a Stop during Park waits and rechecks the cold row. | Wait for settlement and actor retirement, then reread the row. |
| Fenced | A failure, pending intent without proof, or unresolved binding prevents attach. | Preserve the row and report the reason. A failed close needs a matching successful retry; a clean cold Stop remains row-only. |

| Boundary | Rule |
|---|---|
| ACP load-only restore | Use `session/list` to prove the saved ID exists before a journaled `session/load`. Keep the early `Starting` write for cold Continue. If existence cannot be confirmed, send no load and return the visible refusal through the normal failed-open path. Restore the prior state and keep the binding. The attempt may advance `last_active_at`. Pending broker reports stay in the ledger, and the failed open takes no delegate slot. |
| Races and restart | Close during Opening revokes readiness and hands off any committed intent without a gap. Fork during Closing waits within its original bound and revalidates the source. Duplicate Park joins; a duplicate fork against the reserved source is refused. Unexpected actor exit uses the same owner-scoped teardown. No runtime claim survives restart: recover under the durable fence before admitting a cold row. |
| Outcomes | Proved unsent retires only the matching intent and preserves any prior failure. In-budget native success commits with the final row; settled failure permits only an eligible retry; unknown stays fenced. A replacement process's exit proves neither that the parked process exited nor that the native close succeeded. With no close proof, refuse visibly and tell the person how to retry Stop. An eligible retry must still receive its own native confirmation. A stalled writer returns at its deadline with the fence held until bounded reconciliation. A late reply supplies settlement proof only for its own attempt and generation; it never reopens or makes the expired call succeed. |
| Fork and teardown (#217) | The history guard, separate from the lifecycle claim, requires a quiet ACP source and a copy point equal to the latest durable native point. Otherwise refuse with a retryable conflict. Teardown never waits for a fork open: it invalidates a fork that has not claimed commit. A fork that claimed commit first may reconcile its child from the commit receipt without blocking source teardown, but may publish only while the exact source fork intent is still pending. |
| Provisional ingress | `acp_new_reservations` durably records the Fleet session, attempt and original route before `session/new`; the source intent records `session/fork` before dispatch. Check the wire guard and claim the returned lifecycle key without waiting. Stage at most 1,024 updates and 16 MiB for the lesser of the guard limit (20 s for `session/new`, the route stall timeout for `session/fork`) and remaining open time; each wait for room in a session inbox during the handoff ends at the route stall timeout. Cut over atomically; never publish, retry or close an orphan by guessing its ID. |
| Fresh ACP open on an existing row | Reserve the attempt against the exact saved row generation before `session/new`. Keep the old row and binding visible. The first actor write consumes the matching reservation and atomically publishes the checked binding, row and any handoff item. Before that write, failure preserves the old row and binding and releases only this reservation. A stale reopen or handoff loses the generation check without replacing the row or binding. |
| Direct ACP New with writer ownership | Fence stream turn enqueues before native open. The checked binding inserts the Fleet row and seeds its writer owner. Install the writer life before promotion or a first turn. Broker reports stay in the existing report ledger and deliver once after installation. Claim the current notice batch before reading and account for every unread page, retrying the same cursor on read failure. Ordinary sends remain retryable conflicts while opening; ordinary notices keep their in-memory wait. An interruption before installation leaves a recoverable row and an owner without a life. Fork keeps its staged owner. |
| Delegated ACP New with writer ownership | The checked-binding transaction uses `MaterializeLaunch` for the row write, with the exact launch admission and no ordinary upsert fallback. Failed materialization leaves no row, releases the open reservation, and uses the broker's failed-launch settlement to return the parent's charge and notify it once. |
| Handoff return to ACP | Archive the outgoing checked binding with its exact handoff item. A return claims the earlier conversation using that archived adapter, store label and route, never the current harness's binding. Require both the lifecycle fence and the wire guard. Missing proof, an occupied wire identity or no resume support fails visibly with the old row unchanged and no history replay. Consume the archive and install the resumed binding in the first actor write. |
| Open setup refused | Failed handoff apply replies use a fixed refusal, even when no row write is needed. Directory checks distinguish definite absence from a retryable check failure using fixed, path-free replies. A refusal after publishing a checked New binding takes the normal failed-open path; it does not leave a Starting row without an actor. If native Restore is confirmed but local mode setup refuses, settle that Restore attempt and take the normal failed-open path without replacing the binding. |
| New or Fork collision (#234) | Fail only the colliding open and report it. Preserve existing rows and durable failure evidence. Do not publish the rejected child, replay its staged traffic, retry the rejected ID, or treat it as an owned orphan to close. Apply those rules after restart too. Exclude the reporting process from later New or Fork placement, not Continue. Do not retire it or disrupt its peers. |
| Fork returns its source ID | Reject the response before target admission or recording an owned child. Do not exclude the process from later placement for this refusal. Preserve the source and any live peers. |
| Partial target admission | If either the wire guard or the lifecycle fence refuses the ID, release only the failed attempt's provisional claims. Remove only its own settled Fork source intent from the active slot; keep the rejected child evidence. Keep incumbent claims, seals and unresolved holds; Continue uses its existing checks. |
| Close commit (#220) | Enqueue-only acceptance commits `Closing` and strictly seals the route before the inbox handoff. Publish held replies, then `session/cancel` when required, and confirm cancel publication before `session/close`. The seal survives release; reattach on a fresh connection. Park commits process retirement, not a native close. During a provisional window, cancel only eligible provisional requests and hold strictly sealed permission and form replies. Commit answers each held request with exactly one correlated normal refusal. Every non-commit exit, including fault, collision and a fork returning its source ID, cancels each held request exactly once. Never allow it. Outside the window keep the normal strict-seal replies. Registered unsealed peers use normal routing throughout. |
| Deadlines | The monotonic 30-second settlement clock starts at acceptance. Live close success must also meet its monotonic cutoff at writer commit entry, in addition to the persisted wall cutoff. The 40-second request-entry limit (or earlier caller deadline) caps caller wait, not settlement. Driver shutdown starts when the close pass ends or at the daemon's 20-second cutoff, whichever comes first. It stops new RPCs; any unfinished work stays fenced until durable reconciliation. |
| Broker follow-up admission | On a bounded ACP admission timeout before sending, keep the follow-up in memory and retry against the same broker owner and dispatch fence. Send it once when admission frees in that daemon life. After a restart the existing held receipt requires a new request and notifies the sender; no message text is persisted for replay. |
| Owner action (#176) | Report the reason and allowed next action. `fleet session acp-fences` lists durable fences even without a session row; a verified local person can request a bounded recheck with `fleet session acp-fences --retry <attempt>`. Neither that action nor dispatch-block repair clears a native fence without proof. Otherwise offer a fresh conversation without copied history. |

**Settlement after a durable write (PR 264).** This table distinguishes a
finished attempt with unresolved native work from a Pending attempt with no
recorded outcome. Use the exact attempt and binding for every settlement;
never update a successor or drop an unread report to make an exit succeed.

| Durable boundary and exit | Required settlement |
|---|---|
| Abandoned settlement (startup and bounded periodic sweep) | Reconcile each New reservation, Restore, Fork, Close (including retries), unused Starting owner and interrupted fresh-actor report scan that has no live attempt. Read back the exact attempt behind the writer barrier; apply known proof only to that attempt. If unproved, record Failed with a fixed unknown-outcome reason and retain any row, binding and fence evidence. Never replay native work or close an unproven ID. Recover reports from the existing unread ledger, never from a saved prompt. Native Fork discard remains receipt-gated. |
| Non-dispatch rule: any refusal before a frame can leave the bridge | Record request-scoped NotDispatched proof for the exact attempt and settle it, or leave that proof for the abandoned-settlement sweep. Keep the earlier retry link when RetryClose was refused. An ambiguous transport failure is not proof. This covers Fork Begin acknowledged after the ingress deadline and Restore, Close or RetryClose refused by the bridge cutoff or outbound cap before send. |
| New reservation or checked binding: acknowledgement, ingress, dispatch, reply, claim, staging or materialization fails; local setup, actor-life installation, Starting publication, first write or readiness refuses | Exact release and normal failed-open handling apply while live, including ordinary delegated-launch settlement. Keep an existing row unchanged before its first actor write; a checked new row keeps its binding if it fails. The abandoned-settlement sweep owns incomplete cleanup, including unused actor life and reservations. |
| Boot order rule: checked New is left before the first actor write | Reconcile the exact checked-New boundary before generic orphan recovery can obscure it, or select it from durable evidence that survives that recovery. After the checked INSERT but before writer-life install, ordinary recovery can reopen the retained binding. After life install but before the first actor write, settle the failed New and release only its matching unused life. Keep the checked binding in both cases. Ordinary orphan recovery is unchanged. The abandoned-settlement sweep owns incomplete settlement. |
| Faulted-window rule: provisional held-reply credit runs out (count or bytes) | Fault the window and never commit it. Cancel the overflowing request, every held strictly sealed permission or form request, and every later such request before exit exactly once, with a correlated reply and never an allow. Preserve staged neighbor updates when a shared-process window faults, including guard drop. Do not retire the process solely for the refusal. The abandoned-settlement sweep owns any incomplete durable settlement. |
| Fork settlement rule: a receipt-owned child is confirmed discarded | Use the same receipt-checked write for every discard, live or on restart, including failed transcript restore after copy commit and a stop between copy commit and child publication. Retire the reservation and settle the exact source Fork key and attempt atomically. Leave a missing or successor intent unchanged. The abandoned-settlement sweep owns any remaining Pending Fork; never publish the discarded child or close an unproven ID. |
| Fork settlement: ingress faults after the peer returned a distinct child | Keep settlement armed through ingress confirmation and ownership checks. A returned ID is evidence, not ownership. Discard only with the exact receipt and both guards; settle the source attempt only after confirmed close or reap. Keep a known child as evidence, not an unknown reply. Never close a source ID or a collision. The abandoned-settlement sweep owns incomplete cleanup. |
| Fork settlement: any checked child is left by failed live cleanup or a late-child claim commits after its waiter times out | The bounded abandoned-settlement sweep owns both ordinary and late checked receipts at startup and during daemon life. After the writer barrier it claims the exact abandoned attempt, never a pinned worker. Confirmed discard retires the child receipt and settles only its exact source intent. A rejected or unowned child remains evidence, never a Close target. |
| Fork settlement: child Close is unsupported, refused before dispatch, or may have left the bridge | Refuse late cleanup before claiming when the adapter cannot close; the sweep records a terminal refusal on Unsupported. Ownership is not dispatch proof. Persist the exact Close dispatch token before sending. Only proof of non-dispatch makes that receipt eligible again. Read back the exact Close/reap proof or settled receipt; if dispatch may have occurred without proof, mark failed with outcome unknown, keep the evidence and fence, and never re-send Close. Refer incomplete writes to the abandoned-settlement sweep. |
| Fork settlement: checked cleanup is unavailable before dispatch | The abandoned-settlement sweep keeps the exact receipt eligible after a delay, up to three proven pre-dispatch failures. No token behind a writer barrier, or exact non-dispatch proof for that token, permits a retry. Unsupported stops immediately. At the bound the fence is terminal Unavailable; the person-only fence route can arm one more checked try. Neither a dispatched Close nor an unknown outcome can be rearmed. |
| Fork settlement: recording Unsupported fails | Remember the refusal for the exact checked Fork attempt and target before writing the fence. The abandoned-settlement sweep retries only the terminal Unsupported write, not native cleanup, and does not spend the pre-dispatch retry budget. Native-operation recovery leaves the proof for receipt-aware pruning. Prune it only when the exact checked receipt is no longer active. |
| Person-only ACP binding repair, fence listing, or fence retry fails | Replies use fixed Fleet text, with neither path nor store, driver, or initialization diagnostics. Diagnostic details belong only in the daemon log. A retry still follows the same exact settlement rules. |
| Restore: early Starting, reopen owner or intent exists, but preflight, native reply, local setup, Init or readiness stops | Use the normal failed-open path, keeping the old binding and never replaying history. Settle proven non-dispatch or confirmed native completion, even if local attachment never became ready. Apply and archived-return failures use fixed refusals and directory checks use path-free errors. Fleet-owned request preconditions retain their structured fields; live pre-park consent is unchanged. The abandoned-settlement sweep owns incomplete writes and unknown outcomes. |
| Handoff error pass-through list: fleet-owned preflight refuses | Return these refusals unchanged: session missing; hidden-row reopen-tab guidance; requested state mismatch; stopped-session and parked-recipient restrictions; dispatch and usage guards; caller cancellation; person-priority and source-use conflicts; dispatch-choice blocks; unsupported request features; attachment support, count, per-file and total size, and input validation; fixed path-free directory and checkout refusals; saved-row generation conflict; live pre-park consent. Keep their structured fields and retry guidance. Only actual apply or archived-return failures get the fixed handoff refusal. Do not pass through adapter, store or OS diagnostics. If a durable boundary was already crossed, use its settlement rule and the abandoned-settlement sweep. |
| Close or retry: intent, dispatch, reply, sink, acknowledgement or writer cutoff fails | Record proven non-dispatch without consuming a retry. Success requires confirmed on-time close at the writer cutoff. Confirmed late close or same-process reap only settles a failure; a generic RPC error or cancellation proves nothing. Do not offer RecheckClose while Pending. The abandoned-settlement sweep owns incomplete writes, without sending the Close again or replacing a binding. |
| Proof pruning sees no retry in a committed snapshot while RetryClose Begin can still be queued | Cross a fresh bounded writer barrier before deciding the proof is unused. On timeout retain it. The abandoned-settlement sweep uses the exact Unsent proof to settle the committed retry as NotDispatched. |
| Fresh-actor report recovery: batch changes, parent goes Away or the scan stops before the last page | Claim before reading and hold notice delivery until every page is accounted for. Retry an unread page at the same cursor and deduplicate exact generations. An incomplete scan does not report success. The abandoned-settlement sweep resumes an abandoned load for the exact live owner; otherwise receipts remain unread for the next owning life. |

The owner commits intent before dispatch. A timeout does not cancel a
submitted store write or establish non-dispatch; reconcile the committed
row and exact attempt behind a bounded writer barrier before allowing new
work. An intent without proof stays fenced. A Stop requiring a native reply
cannot treat transport loss or driver exit as success. Recovery uses the
binding and route on the intent, not a replacement row. Confirmed exit of
the process that received the close settles the failed attempt for retry,
not for success, and proves nothing about an earlier process. A cancellation
reply supplies no settlement proof. The refusal
tells the person to retry Stop when settlement is proved.

The provisional window starts only on a quiescent connection. Stage even
idle-neighbor updates. Apply provisional request eligibility before replying.
Under the ingress gate, decide overflow or cutover before making any actor
ready. A refusal alone never retires the process. Held-reply credit exhaustion
faults the window, cancels its requests and preserves staged neighbor updates.
An ingress fault requiring retirement notifies neighbors and keeps any
committed child cold. An isolated timed-out Fork may drain its late reply on
the retiring connection, but never admit new work there. Production allows
one active session per ACP process. Shared-process cases are test fixtures.
A shared route is not quiescent before initialization and ingress cutover
complete, while it is closing, or while it has a reserved or active turn.
An idle bookkeeping lock alone does not make a route busy.
A retiring Park process takes no new reservations.

Divide the 30 seconds into 5 for intent, 10 for handoff and drain, 5 for the
native reply, 5 for outcome and 5 for cleanup. Allow up to 10 more seconds
for exit and index publication, subject to the caller's bound. An admitted
open has up to 120 seconds more, capped by an earlier caller deadline. Driver
shutdown has its own 10-second bound. A wake, retry or pool switch does not
reset a clock. The persisted reply cutoff still uses wall time as above;
runtime waits use monotonic time. No native operation can have been sent
before its intent committed.

Verify with deterministic gates: close during Opening and a full inbox,
caller cancellation, duplicate Stop/Park/Fork, fork during Closing and both
sides of the fork commit claim, Live reuse, and unexpected exit across pool
keys. Check all four reply outcomes, late writes and replies, restart and
the shutdown cutoff. Verify held-reply/cancel/close order, fresh placement
and Park retirement. Check collision rollback, an unbound orphan across
restart, ordered idle-neighbor updates, all three staging caps at cutover,
and one-session process isolation. Check visible recovery guidance, binding
repair and that dispatch-block repair cannot clear the native fence.

**Custom ACP agents.** An agent with `permission_modes = ["full_access"]` opens, and retries a cold close, only in Full Access.
Other modes are refused before launch. The agent must advertise steering to use `fleet session steer`.

**ri preset (`ri`).** Setting `[ri].binary` registers the built-in ri
preset unless a custom agent already uses the `ri` ID. When an ACP request
omits the agent, Fleet uses `[acp].default_agent`. If `[acp].default_agent`
names an unknown agent, `fleetd` warns and ignores it in two cases: no ACP
agent is registered and `[ri].binary` is unset, or `[acp].agents` is unset
and no custom ACP agent is configured (the Antigravity preset does not count
in the second case). In every other case `fleetd` refuses to start.
Fleet ignores a default that names the
automatically registered Antigravity preset; list Antigravity in `[acp].agents`
to make it the default. Without an explicit default, Fleet uses the sole
configured agent, excluding the automatically registered Antigravity preset.
If multiple agents count
toward the implicit default, the request must name an agent. Set
`[acp].default_agent` to keep an existing default when adding ri.
The ri preset is experimental. Do not set `[ri].binary` for a routed endpoint yet.

**Antigravity preset (`antigravity`).** The daemon registers the
preset by default. An explicit `[acp].agents` list replaces the default list.
Set `[antigravity] enabled = false` to disable the built-in preset, even if
the list names it. This does not disable other agents or explicit
`[[acp.custom]]` entries. A disabled preset is not used as the configured
ACP default. A custom entry with the same ID still replaces the preset.
When the agent list is omitted, a lone custom agent keeps its implicit
default, even with the same ID as the preset. If no other agent was configured,
an unresolved `[acp].default_agent` with an omitted list is ignored with a warning.
The daemon still validates explicit lists. Registration does not start `agy`.
A missing or non-executable binary or an unsafe native home leaves the preset visible with an
`unavailable_reason`. The daemon logs one warning for the refusal and
continues serving other harnesses. It does not probe or retry the launch.
Recovery still uses the preset's known resume capability. It can park a
session without discarding its native conversation or owed handoff context.
Fix the problem and restart the daemon to run Antigravity.
An automatically registered preset cannot be the ACP default. Without an
explicit agent list, `default_agent = "antigravity"` does not select the
built-in preset: the daemon logs a warning and uses its normal default
selection. An explicit list that names the preset or a same-ID custom agent
can still select Antigravity as the default. An explicit list with only the
preset makes it the implicit ACP default.
Delegates do not inherit the automatically registered preset from a parent.
They use the configured ACP default, or must name an agent when there is no
such default. An explicit preset or a same-ID custom agent can be inherited.
The picker keeps a person's previous choice. Harness listings identify the
built-in preset with `antigravity_preset` (`auto_registered` or `explicit`);
Settings uses this marker to show sign-in guidance, not the name or availability.
Antigravity behaves like other harnesses for agents. By default, agents can
open, resume, delegate to and wake Antigravity sessions. `[antigravity]
delegates = true` is the default. Operators can set `delegates = false` to
opt out of agent launches and control cost and quota. The account-proxy routes
and telemetry stay opt-in.
Every create, fork, handoff, send and resume that needs a harness reaches the
same opener with a required origin. The opener checks the resolved harness
before any driver call. A person origin requires both `Caller::Person` and
person provenance. A queued request can carry that verified origin forward;
automation cannot infer it from a human-looking prompt or a saved creator.

| Open origin | `delegates = true` | `delegates = false` |
|---|---|---|
| Verified person with person provenance | Allow | Allow |
| Agent (including broker delegation) | Allow | Refuse |
| Internal daemon caller | Allow | Refuse |
| Scheduler or automatic recovery | Allow | Refuse |
| Broker completion notice | Allow | Refuse; keep the report unread |
| Unknown or unverified | Allow | Refuse |

The table describes only this launch policy; reach, mode, capability and
availability checks still apply. The shared check also runs before a
requested change or park of the live harness, including a settings or
plugin restart, a handoff and a plan's Implement answer. It also checks the
live harness before sending feedback on the proposed plan. A refusal leaves
the live session and the approval unchanged. Ordinary turns that can use
the already-open harness without these changes are not blocked. The refusal
names the setting and is not transient. A refused completion notice stays
parked and unread, with a visible warning and no delivery retry. A successful
keyed create replay starts no harness and still returns its recorded result.

**Named limits of `delegates = false`.** These follow-ups apply only to the
opt-out. They do not affect the default:

- A stdio MCP peer outside the session tree counts as a person.
- Close and fork cleanup can start `agy` outside the shared check.
- Plan feedback and question answers do not carry origin into live settings changes.
- A concurrent plugin edit can race the check for a restart.
- Automatic park does not carry an origin.
- Daemon startup by an agent is outside the shared check.
- More call sites can construct `OpenOrigin::Person` than necessary.

`[antigravity] auto_resume` defaults to `true`. The usual startup recovery
and automatic usage-limit retry policies apply to Antigravity. Set
`auto_resume = false` to leave interrupted sessions parked with a visible
note and prevent the scheduler from recreating or delivering automatic
usage-limit retries. A saved automatic retry blocked by the policy is
cancelled with a reason. The setting does not restrict manual resumes or
manual usage retries. An automatic restart continuation or scheduled retry
still needs `delegates = true` if it would open Antigravity.
A manual resume of a parked session with an unresolved saved model choice
reports the choice state and any candidate to reaffirm without clearing its
interruption. Automatic recovery still requires a live harness to report a resume.

The preset runs the Antigravity CLI as `agy acp --gemini-dir
$FLEET_HOME/acp/antigravity --app-data-dir antigravity-cli
[--disable-telemetry]`. The ACP harness's teardown
no longer signals a group after its leader is reaped, and the restart sweep
no longer signals saved pids (see "Process teardown model" in §4).
Phase 03 added the model guard. The guard applies and confirms the model
before every prompt (below). (`[antigravity] binary`,
default `agy` on `PATH`, then fixed bin dirs chosen at startup, off when set; `telemetry`, default `false`). It is a profile on the
generic ACP harness, not a new `HarnessKind`.
A process-free daemon config test checks that omitting `telemetry` adds
`--disable-telemetry`.
- **Native Antigravity terms.** Section 6 of Google's
  [Antigravity terms](https://antigravity.google/terms) permits running
  unmodified `agy` through ACP, including headless use, subagents and supported
  extensions. `agy` signs in directly; Fleet never handles the credential.
  Violations may suspend Antigravity access, with an appeal path and no impact
  on the broader Google account. Fleet does not cap sessions or automatic turns
  per account. The plan quota limits use, and Fleet's limit stops respect it.
- **Native integration rules.** Never send another client's name or version to
  `agy`. Never expose `agy` as a model endpoint or route another agent loop's
  model calls through it. A delegate task that `agy` runs with its own agent
  loop is permitted. Do not use `agy` for Fleet-internal model tasks such as
  titles, summaries or review scores.
- **Home.** The fleet-owned `--gemini-dir` (created at daemon start; `agy`
  keeps its app data in its `antigravity-cli` subfolder, passed explicitly and
  resolved inside `--gemini-dir`, not the session cwd, as a live check of
  1.5.13 showed; `agy` also makes its own `config/` there) keeps fleet's
  conversations and settings out of the person's `~/.gemini`. The sign-in is
  **not** isolated: `agy` keeps it in the OS keyring, so an existing login is
  reused. An "authentication required" error (at open or in a turn) says to
  run `<binary> acp --login`. The default spawn does not inherit `SSH_*`,
  `AGY_*`, `GOOGLE_*`, `GEMINI_*` (including `GEMINI_HOME`), or `BROWSER`.
  Each level of the home is created without following a symlink;
  the preset refuses to launch when a level is a symlink or a file, or the
  path is not UTF-8. An `[[acp.custom]]` entry with a preset's id replaces
  that preset (as for every preset): the daemon logs a warning and does not
  build the preset (no agy home is made). Two custom entries with one id:
  the last one wins, as before, with a warning.
- **Live smoke (phase 08).** The opt-in ACP `live` target has separate open,
  resume and load tests. Each uses one child with a fresh scratch
  `--gemini-dir`, telemetry disabled, and the existing keyring sign-in.
  Each restore uses its own post-prompt native ref. The tests check outgoing
  method names: `session/new` at open, then `session/list` followed by
  `session/resume` or `session/load` for the respective restore. The normal
  harness prefers resume; the load test overrides that choice.
  It requires replies to confirm both `gemini-3.8-flash` and `low` after
  each open, resume or load and before each prompt. Unlike
  the ordinary guard, the test refuses a prompt if the reply omits the effort
  selector. The test closes the session and connection through their handles
  and checks its private process supervisor for unreaped children. CI only
  compiles the target with clippy; `docs/agents/rust.md` gives the run command.
- **Google account risk.** A Google-issued Gemini API key is distinct from
  subscription OAuth. If CLIProxyAPI reuses a Google subscription sign-in
  for `[antigravity] account_proxy` or `quota_account_proxy`, the proxy holds
  the sign-in credential and uses it outside Google's Antigravity client.
  With `quota_account_proxy`, it uses that sign-in to call Google's internal
  quota endpoint for the same Google account that native `agy` uses.
  Fleet does not read or keep the sign-in credential. Google's
  [Antigravity terms](https://antigravity.google/terms) (section 6) state:
  “[…] using entitlements or credentials […] directly within third-party
  software, tools, or services outside the official Antigravity runtime; […]”
  Use this opt-in path only with an account you accept losing. See §8 for
  the warnings and the separate native path.
- **Proxy opt-in scope.** Setting `[antigravity] account_proxy` in
  `config.toml` opts the user in for the whole daemon. An Antigravity root
  session an agent creates uses that default. `--no-endpoint` opts a session
  and all its Antigravity delegates out of the default route. If the user
  records an opt-out on an ancestor later, already-running descendants keep
  their route until they end or the user stops them.
- **Gemini API-key mode.** The preset prepares a separate
  `$FLEET_HOME/acp/antigravity-routed` home for Gemini gateway sessions.
  Only this home gets `antigravity-cli/settings.json` with
  `modelProvider: "gemini"`. No key is written into either home. The process
  receives the loopback URL and route token in its env (§8). It offers only
  Gemini models and has different default model and thinking options from
  native sign-in. Cache model and effort catalogs separately for each endpoint
  profile and for native sign-in. `list_harnesses` returns routed catalogs
  separately. An unknown route never falls back to the native model list.
  ACP catalogs list only the model and thought level selects.
  The Settings sign-in row uses only native sessions as evidence. Damaged
  routed settings log a warning and disable routing without preventing native
  startup. Native and routed conversations cannot cross homes.
- **Routed usage-limit stop.** The stop on a Gemini gateway
  route (§3, "Normalized events") uses only evidence
  for the confirmed model of the current turn. A title or summary request
  on another model cannot set or clear the evidence. An ordinary Gemini
  gateway profile has the response observer even without an account-proxy
  notice receiver.
  - The session actor supplies the `TurnId` and a registration hook bound
    to the gateway route the live harness uses. The ACP adapter calls the
    hook after the model guard confirms the model. The hook commits the
    `TurnId`, model key, and monotonic registration time synchronously, under
    the config lock, before the adapter publishes `session/prompt`. ACP
    registers the model before it waits for writer capacity. ACP checks
    authority again before the prompt enters the writer queue. Pin the
    harness route generation when registering. Do not register on a
    replacement route the harness does not use. A failed model check or a
    compaction does not register a turn.
  - Map the model selector ID from the ACP confirmation reply, not a
    requested or cached value, to the model key the gateway extracts from
    the Gemini generation URL. Remove an optional `models/` prefix and
    require a literal model path segment of at most 128 bytes. Do not guess
    from a display label. Treat an unmapped selector as unreadable. Let the
    prompt run without a slot and emit `routed_model_unmapped` to explain
    that the gateway-only stop is unavailable for this turn.
  - Admission decides membership. Only generation `POST`s admitted at or
    after registration (before buffering), on the pinned route generation
    and with the registered model key, can update the slot. A model list,
    another model, or an unreadable request model does not count. There is
    no turn marker on the wire. A same-model side request or a same-model
    request from an earlier turn or compaction that is admitted after the
    next registration can count for that turn. The route cannot distinguish
    these from the main generation.
  - First upstream send time decides recovery, as in the per-model reset
    cache. Keep the latest unrecovered 429 with its reset evidence and the
    latest 2xx send time. A matching 2xx that was sent later clears the 429
    or rules it out if the 429 response arrives late. A 2xx that was sent
    earlier does not clear it. Neither admission order nor response order
    decides recovery. Retries keep the first upstream send time.
  - Each route holds at most one turn slot and one 429 record in it. The
    slot is separate from the 32-entry per-model reset cache. If that cache
    is full, it does not admit a new model, but the registered model still
    records or clears evidence in the slot, even if it is the 33rd model.
    A new registration replaces the slot without carrying over evidence.
    If dispatch fails after registration, including authority refusal or
    failed prompt publication, clear only the slot for that `TurnId` and
    pinned generation. Abandoning the turn clears the same slot. A late
    response cannot recreate it.
  - At turn end the actor takes and clears only the slot for the ending
    `TurnId` on the pinned generation. Retiring the route before turn end
    discards the slot even if it holds a real 429. The actor never reads a
    replacement route's slot. No matching slot or no unrecovered 429 means
    no routed stop, even when the harness reports a limit. A matching
    unrecovered 429 can stop a failed turn without replacing the failure
    message. Reset precedence and automatic continuation policy are
    unchanged.
- **Plugins** (phase 09). `plugins = true`. `agy` reads `.agents/` in each
  workspace folder and does not follow symlinks there (research §9.3, live
  P6–P8). The harness copies the session's effective roots (native `agy`
  roots or the daemon's existing Claude-layout roots) into
  one folder per selection, `$FLEET_HOME/acp/antigravity/sel/<hash of the
  projected files>[-n]/.agents/` (`fleet_plugins::agents_dir`,
  `fleet-harness-acp` `plugin_dir.rs`), and passes the folder that contains
  `.agents/`, as an absolute path, as `additionalDirectories` on
  `session/new`, `session/load` and `session/resume` (only when `agy`
  advertises `sessionCapabilities.additionalDirectories`).
  - **Allowlist.** The output holds only the folders of the selected skills
    (`.agents/plugins/<plugin>/skills/<dir>/`; one `SKILL.md` marker, letter
    case ignored, else the skill is skipped and named; each file goes with
    the deepest folder above it that holds a marker, so a nested skill is
    copied only when it is selected itself) and one generated
    `plugin.json` per plugin (name, version, description: `agy` finds plugin
    skills only under a plugin folder with a manifest). Nothing else is
    copied: no hooks, MCP files, commands, agents, rules or other files, and
    never the source manifest. An empty `skills` list selects nothing; a
    skill that is the plugin root is not copied. One `plugin_warning` per
    plugin says what it loses (its hooks, commands, agents, MCP servers
    declared in an `agy` manifest, and the count of other files). Plugin MCP
    servers from the catalog still run through fleet (`mcpServers`). Native
    `agy` declarations are not catalog MCP servers.
  - A file in a selected skill with a non-ASCII path part is left out and
    named (plugin and escaped path). Paths that differ only in letter case
    never share a place, and no output file is placed twice. A selection is
    capped at 64 MiB and 10,000 files; at most two projections run at once.
  - Threat model (the phase 09 file has the full text). In: all source
    content is untrusted; the published folder is read-only and complete or
    absent; the agent never gets write access to it. Out: a hostile process
    of the same user racing fleet's private staging folder or fleet's own
    levels `acp`, `antigravity`, `sel`, on the condition that those levels
    are created `0700` and a level not owned by the user, or writable by
    group or others, is refused (`plugins_failed`); and a user other than the
    person who can modify `$FLEET_HOME`'s parent folders. In model:
    `$FLEET_HOME` itself must be owned by the person and not writable by
    group or others, and (macOS) its own ACL may not allow a change. On
    macOS, a level fleet creates (also `fleetd` for `acp` and `antigravity`)
    has its inherited ACL entries removed, a level with an ACL entry that
    allows a change is refused, and a published folder with one anywhere in
    its tree is not reused. Every fallible check runs before the publishing
    rename; a failed cleanup is reported. A plugin root that is a symlink is
    refused and named; plugin sources are read without following symlinks
    (also at every component of a git sub-directory), and reads are capped
    by the bytes read. Warnings and errors that reach session events name
    roots by folder name and show `$FLEET_HOME`, never an absolute path. An
    `agy` process serves one plugin selection (the pool key holds a hash of
    the effective roots). Also out of model: a same-user race on a mutable
    plugin source, and a same-user agent that makes the published copy
    writable again (every open re-verifies it). Gate re-check: source files
    are opened without following a link and checked on the handle
    (`fstat`); marketplace discovery never follows a symlink and caps
    `marketplace.json`; the copy takes only skills both listed and parsed
    (the Codex-to-Claude projection keeps `skills`); the pool key is the
    folder actually sent (prepared before the process is chosen); a
    published folder carries the sealed identity; the home is resolved once
    and `fleetd` checks it before creating anything; texts that reach events
    show `$FLEET_HOME` and `~` (`fleet_core::private_paths`; only these two
    prefixes are masked), also in the prompt-error `TurnEnded` and the crash
    failure. Gate re-check 2: `marketplace.json` is opened with no-follow and
    checked with `fstat`; a local marketplace plugin records its root and an
    update re-checks every folder below it. Older entries with no root use
    the canonical-path check in §10. An `agy` manifest follows the
    listed-and-parsed rule; a folder failure after the process was chosen
    refuses the open. Also out of model: another user who can write a
    person-chosen shared local source. The folder's identity is checked again before every send
    (also the `session/new` retry after authentication).
  - Publish: the folder is built in a new private staging folder (`0700`) in
    `sel/`, sealed (files `0444`, `#!` scripts `0555`, folders `0555`), and
    published by one rename that never replaces anything (`RENAME_NOREPLACE`
    / `RENAME_EXCL`). A file system without it fails closed (`plugins_failed`
    names the cause), as does an OS that refuses to rename the sealed folder.
    Any error removes the staging folder and publishes nothing. An existing
    folder is used only when it holds exactly the expected folders and files,
    with those modes and one link each; fleet never changes or moves it and
    uses the next name (`<hash>-1`, …) instead. The folder's device and inode
    are checked again right before the path goes to the agent; a mismatch is
    `plugins_failed`.
  - A folder that cannot be built is a `plugins_failed` warning and the
    session opens without plugins. A toggle parks and resumes the session
    onto the new folder. Unused selection folders are not collected yet. Only
    sessions with a plugin selection get a folder.
- **Version gate.** `initialize` must report `agentInfo.version` 1.5 or later
  (`AcpAgentConfig::min_version`), else the process fails to start.
- **HTTP MCP.** `agy` 1.5.13 omits `mcpCapabilities` but takes HTTP MCP servers
  (fleet tools included; a tool call works without `--process-per-session`).
  `force_mcp_http` makes the connection treat HTTP MCP as advertised, so the
  broker's route grant and the `mcpServers` list both see it.
- **Questions.** The preset opts in to elicitation forms. The ACP driver
  replays a live `ask_question` exchange from
  `crates/fleet-harness-acp/tests/fixtures/agy-1.5.13-question.jsonl`.
- **Modes.** `Ask` → `default`, `AcceptEdits` → `accept-edits` (an explicit
  override: name matching would pick `auto`, which runs an extra review agent),
  `Plan` → `plan`. `agy` has no full-access session mode, only the process flag
  `--dangerously-skip-permissions`, which fleet never passes. `FullAccess` runs
  on `default` (`full_access_on_ask`): `agy` asks, and the ACP adapter
  decides the answer under the turn lock. The daemon proposes no automatic
  allow for ACP. It still cancels a blocking request of a turn that ended, was interrupted
  or is closing, and denies a delegate's `ExitPlanMode` (`auto_respond`). The "Permission model (ACP)" part above gives the rules:
  FullAccess permission requests, including requests for `AskUserQuestion`
  or `ExitPlanMode`, get `allow_once` or `cancelled` without a card. Requests
  can still go to the person while a mode edit is pending. Actual question
  forms still require a person. Because
  those approvals rely on `agy` asking, a
  `FullAccess` session fails to open when fleet cannot put `agy` in its Ask
  mode (no modes at all, no Ask mode, or the switch fails), as a restricting
  mode does. A mode switch through a `mode` config option checks the reply:
  the option must be there, as a select, holding the requested mode (any
  other reply fails the switch). While running, a report of an unknown mode
  or of a native full-access mode (`agy` has none), and the rollback after a
  failed switch, fail closed:
  it is never reported to the daemon as `FullAccess` (which would restore its
  approvals after a downgrade), and a session above `Ask` is lowered to
  `Ask`. A `default` mode report is not read as a switch
  down while the session is in `FullAccess`; an agent's own switch to full
  access still stops the session (`on_permission_mode`).
- **System prompt.** `agy` advertises `_meta.antigravity.systemPrompt.append`
  in `initialize`; the adapter records the key (`AgentCaps::system_prompt_meta`,
  generic: any `_meta.<key>.systemPrompt.append: true`) and reports
  `Capabilities::system_prompt`, so the daemon gives the session its append
  (today the base-branch hint) as for Claude. It goes on `session/new` only:
  a live check of 1.5.13 showed the append survives `session/resume` and
  `session/load`, and a different one sent there is ignored, so a session
  keeps the append it was created with. Other ACP agents keep the
  `system_prompt_unsupported` warning. The daemon decides on the append from
  the capabilities before the open: a custom agent without a preset reports
  the capability only once a process of it has initialized. Fleet's tool route
  is decided the same way (from `mcp_http`), so such an agent's first session
  after a daemon start can get neither the append nor fleet's tools (as before
  this change). Later sessions get both only when the agent takes HTTP MCP:
  the daemon gives the append only together with fleet's tools, so an agent
  without HTTP MCP gets neither on any session. The `antigravity` preset
  declares both before launch. The advertised `_meta` key is kept only up to 64 bytes.
- **Known before launch:** `resume`, `mcp_http`, `model_select` (so the
  model can change after open), `system_prompt` and `compact`.
  The preset also sets `require_model`. An open `agy` session reports
  `steer_mid_turn` false and refuses a steer (see *No mid-turn message*
  below).
  The preset enables both prompt switches above. Each active session uses
  its own process. An idle process can be reused when its route is clear.
- **Resume and model guard (phase 03).** A resume or load resets `agy` to
  its default model and effort (`gemini-4-neon`, `high`). The preset sets
  `AcpAgentConfig::require_model` on both the native and CLIProxyAPI-routed
  presets: **apply and confirm before every prompt**.
  - *Standalone creation.* `fleet session new` and `fleet_session_create`
    accept a named effort for the built-in Antigravity preset before the route
    has a learned catalog. Fleet checks the model's levels when the route has
    a catalog. Fleet confirms the model and effort with `agy` once during
    create. It checks an idle create at open. If the create includes a prompt,
    its check replaces the normal confirmation for that prompt, before dispatch.
    If `agy` omits the selector or does not offer the level, create returns an
    error before any prompt. `fleet harnesses` and `fleet_harnesses` show effort
    support before any session opens. They list model levels only after Fleet
    learns them. This check does not apply to delegates or inherited fork effort.
  - *One source of truth.* The daemon's session row holds the person's
    wanted model and effort and the hold (`Session::model_hold`: the
    reason, capped at 300 bytes, the pair the agent runs, and whether the
    person chose again while the session was not open). The harness gets
    them at open (`SessionSpec::model`, `reasoning_effort`, `model_hold`)
    and keeps no copy that survives it; only the unanswered-request fence
    lives with the agent process. The in-process kernel restart test closes
    and reopens the store, then checks that the persisted hold reaches the
    harness at open before the first prompt.
  - *A guarded session always needs a confirmed model.* Before a turn's
    prompt or a compaction (`/compact` is a prompt), under the session's
    config lock (also taken by every model or effort change of the session,
    and held until the prompt is sent), fleet sends
    `session/set_config_option` for the wanted model, then the effort, also
    when nothing changed, and reads each reply: every reply must show every
    id asked for so far. When a new session (`session/new`) names no
    model, the model the agent reports at open becomes the wanted one
    (the agent's own default), confirmed by that reply; the
    daemon records it before it accepts edits, so a later resume (which
    resets `agy`) applies and confirms it again. This happens only at
    `session/new`: after a resume, load or fork `agy` reports its reset
    default, which is never adopted. With no wanted model (the open reply
    shows none, or the row names none at a resume, for example after a
    reset of the model, which restarts the session by a resume) every
    prompt is refused until the person chooses a model; a reply without a
    model selector also refuses the prompt. The daemon never fills the
    catalog default as the wanted model of such an agent
    (`HarnessDriver::confirms_settings`), and when the restart a reset
    needs is blocked, the send is refused (`Conflict`, with the reason)
    rather than run on a model the row no longer names. Outside the standalone
    create check, a model reply without an effort selector means no effort
    applies. The row clears its effort. This includes later model changes,
    forks and restores.
  - *No mid-turn message.* A guarded session reports `steer_mid_turn`
    false: a steer could not be confirmed when sent. The daemon refuses a
    steer with `Unsupported` with `unsupported_feature: steer_mid_turn`. The harness also refuses
    it (`HarnessError::Unsupported`) as a second guard. The caller must send the message again when the
    turn ends; it is not kept.
  - *Compaction.* Before a guarded compaction the daemon applies the row's
    current choice in place, so the compaction confirms it; a choice that
    needs a restart, or an effort reset the harness cannot make in place,
    refuses the compaction before sending `/compact` (`Conflict`: send a
    message first). Only harnesses that confirm
    (`HarnessSession::confirms_settings`) get this;
    Claude and Codex keep phase 04's rule (a pending change waits for the
    next real turn).
  - *Replies, not the cache.* The agent's latest reply (`replied`), never
    the shared cache, names the option to send and tells what the agent
    runs. A guarded request is never given up locally: the process's fence
    (`SettingsFence`, per agent process and session id) stays shut until
    the agent answers or the process exits, and no new request goes while
    it is shut. On the same process, resume or load waits for that fence
    before sending its own request. A late reply may update the old hold,
    but cannot replace the settings from the resume or load reply or
    confirm a later request. If the fence does not settle in time, the
    restore fails without sending a resume or load on that process.
  - *Edit order.* A report carries the live session's model/effort edit
    revision from when the harness made the observation. Only reports for
    the current revision can change the row or the applied settings. The
    daemon reconciles the open's model report before it accepts a first
    prompt or an edit. It ignores that same observation on the event queue
    without discarding a later observation of the same edit. An ordinary
    edit commits the wanted pair before it changes the live pair or advances
    the revision. A failed write leaves both unchanged. A committed edit
    advances the revision only if the wanted model or effort changes.
    The harness's confirmation of an explicit choice advances the revision,
    even if its values equal the row. Only the synchronous result records
    a live choice.
    Before the guarded dispatch, the daemon stages the whole wanted pair
    from the row. A discarded report cannot leave the harness with only
    part of a more recent choice.
  - *Refusal and hold.* The lock wait and both replies get at most 4 s
    (`CONFIRM_BUDGET`, counted once the session's queue has room). An
    error, a timeout, an id the agent does not offer, or another value
    refuses the prompt (`HarnessError::Unavailable`, nothing sent) with a
    `prompt_refused` error notice naming the requested model and effort and
    the reason, and starts a **hold**: the harness reports it with the pair
    the agent runs (`HarnessEvent::ModelFault`), and the daemon stores it on
    the row; the row's wanted pair stays the person's. Before a guarded
    dispatch without an existing hold, the daemon commits a provisional
    hold to the same row. The daemon removes it only after it knows that
    the harness did not enter a hold, or replaces it with the actual hold.
    A crash before that outcome commits leaves an unchosen hold on reopen,
    even if the agent already confirmed the model. The session fails closed:
    the person must choose again. A fork cannot overlap a guarded turn or
    compaction check on its source. This exclusion lasts until the daemon
    resolves the checkpoint, even if the turn ends before the dispatch
    replies. After admission, a fork reads the source's wanted model,
    wanted effort, and hold together from one snapshot. Endpoint preparation
    and validation use that same snapshot. After validation, the fork checks
    caller cancellation, the admission hold and the checkout lease before it
    writes. It reads the native reference and last turn from the same
    post-validation snapshot, with a settled native history tail. The native
    reference carries the source's current usage baseline. The store checks
    the caller's authority epoch at the fork write boundary. Copy the
    transcript and its last turn only after the native open is authorized.
    The copy verifies that the source's last turn still matches the settled snapshot.
    The child can inherit a confirmed fault or an unresolved checkpoint,
    but its hold is always unchosen: the child needs its own choice. Refusals
    and reports use a queue the actor drains before its inbox. Under the
    options lock that orders setting replies, a refusal or a rejected live
    choice reads the running pair and queues its report in one step. A later
    report of the same revision can supersede it, not the reverse. If saving
    the newest report fails, the daemon retains it as unsaved and retries the
    write. An identical report does not skip an unsaved write. Every prompt
    is refused while the hold stands, also after a close, park, daemon
    restart, stop and resume, or fork (the hold is on the row).
  - *Model choice lifecycle.* The session JSON has a defaulted, optional
    attempt record; there is no migration. It stores the phase, revision and
    candidate pair separately from the applied pair. Only explicit, revision-
    checked store transitions may change the attempt; whole-row writes cannot
    erase it or re-arm a choice. The legacy `model_hold.chosen` flag is false
    while an attempt is unresolved, including on recovery.
    - **Parked.** There is a hold but no attempt. `chosen` means the person
      saved a pair for the next open. Without it, the person must choose a
      model or effort. A reset alone does not record a choice.
    - **Consuming.** Commit the attempt before calling the driver, under the
      session claim. A failed write leaves the parked choice intact. Check
      authority before the write and before open. The settled post-open
      authorization under the claim is the last check that can veto the
      choice, including for a cold send. Its first prompt still needs a
      current authority epoch at dispatch; a later change can refuse that
      prompt, not undo the authorized choice.
    - **Pending confirmation.** The agent confirmed the pair. The store
      retains its candidate and revision until the final commit. The actor
      owns the harness reply and retry timer, not the fact that an attempt
      is unresolved. A report of the running pair does not change the
      applied pair.
    - **Confirmed.** One commit records the confirmed pair and removes the
      hold and attempt. Only then update applied settings or acknowledge the
      save to ACP. On reopen after this commit, use that pair and confirm it
      with the agent again before sending.
  - *Other outcomes and recovery.* A definite model rejection leaves an
    unchosen hold. A known refusal (including a driver error known not to
    have applied the choice) records that the saved pair awaits restore.
    Once the old attempt has settled, restore the same parked choice; if
    the write fails, keep the attempt and retry without opening or sending.
    An ACP confirmation timeout is not a rejection. Register the restore
    fence before waiting for an earlier setting reply on the same process.
    Keep it across a driver error or the open deadline. A timed-out attempt
    stays blocked until the reply settles or process exit is confirmed;
    then let the person reaffirm the saved pair. Requesting close is not
    proof of settlement. After a crash or forced close, an unresolved
    attempt with no live owner is **orphaned**. This also covers a driver
    error whose result is unknown once its process has settled. Keep the
    saved pair for explicit reaffirmation. Do not replay it or promise a
    retry that has no owner. A legacy unchosen hold without a saved attempt
    still requires a choice.
    If recovery finds both a prior confirmation and a replacement intent,
    show the replacement intent's pair and revision. It is the person's
    latest saved intent, not proof of what the agent ran. Reaffirm it with
    `fleet session set <id> --reaffirm-model-choice <revision>` or the MCP
    `fleet_session_set` field `reaffirm_model_choice`. Under the session
    claim, check that the revision still identifies the displayed orphaned
    pair. A stale revision changes nothing. Reaffirmation saves that exact
    pair as a parked choice. It does not open the harness or send a prompt.
  - *Operations while unresolved.* Send, compaction, normal close, park,
    stop and idle parking check the stored attempt, not the retry timer.
    The root passes this check before a tree stop cancels broker work.
    They wait or refuse while it owns work; an orphan cannot send or
    compact until reaffirmed. Keep both the prior confirmation and a new
    edit intent in the store until the edit settles. A rejection with the
    same running pair keeps the old confirmation eligible. Acceptance makes
    only the new revision eligible. A different running pair invalidates
    the stale confirmation but keeps the hold. Every confirmed report
    commits before applying. No new attempt starts while a setting request
    is unsettled. Agents cannot choose or reset held settings. A supported
    fork copies neither an attempt nor a parked choice. An inherited hold
    is unchosen. An ACP agent must advertise native fork support.
  - *Client replies.* Publish the attempt state before exposing the live
    session. Derive CLI and MCP text and JSON from the same state. An unchosen
    hold asks for a choice; a parked choice or consuming attempt awaits agent
    confirmation. A refused attempt waits for restore. An ACP timeout waits
    for settlement, then asks for reaffirmation. A pending confirmation asks
    the person to wait for the save. An orphaned attempt asks them to reaffirm
    the saved pair, not to wait. A confirmed session is ready for a message.
    In CLI and MCP resume JSON, optional `model_choice_state` is
    `choice_required`, `parked`, `consuming`, `restoring`, `timed_out`,
    `pending_confirmation`, `orphaned`, or `confirmed`.
    For an orphaned attempt, `model_choice_candidate` gives its `revision`,
    `model`, and `reasoning_effort`. An unset setting is `null`.
    `model_confirmation_pending: true` means a live save is pending. Keep
    the legacy `model_hold` and `chosen` fields on the session. MCP `next`
    gives the same next step as CLI text. `model_held` lists only newly
    reopened tree descendants that need a choice. `model_reaffirm` lists
    newly reopened descendants that need reaffirmation. Each entry has a
    `session` and a `candidate` with the exact saved pair and revision.
    A refused send has no started-turn payload. Both skills describe the
    fields and when to retry.
  Every other ACP agent (`require_model` false, the default) gets its model
  and effort at open and a warning when they do not take, as before. A
  session that names none keeps the agent's default.
  `session/load` of an unknown id succeeds with an empty session, so a
  restored session is first looked up in `session/list` (no `cwd` filter,
  `nextCursor` followed up to 64 pages; past that it is restored unchecked
  with a warning). An id not listed fails `open()`. Only a session marked in
  `NativeRef.extra.prompted` is checked: fleet sets the mark when the agent
  answers its first prompt, because `agy` 1.5.13 lists a session only after
  one, but resumes one that had none. `session/resume` of an unknown id
  already fails in 1.5.13.
- The recorded exchanges `crates/fleet-harness-acp/tests/fixtures/agy-1.5.13-turn.jsonl`
  and `agy-1.5.13-resume.jsonl` (scrubbed) are replayed by the mock agent
  (`MOCK_REPLAY`) in the ACP driver tests.
- **Limits and plan (phase 05).** `limit_stops` reads `agy`'s limit stops
  (see "usage limits"); `agy-1.5.13-limits.jsonl` replays the real shapes
  (sources named in the fixture's test). The plan tier of a session reply
  (`_meta.antigravity.tier` of `session/new`, `fork`, `resume` or `load`)
  becomes `Capabilities.account_plan` (`name`, `id`, each at most 80 chars;
  never the tier's `upgradeUri`). The session's live capabilities
  (`LiveSession::caps`) take every later `HarnessEvent::Capabilities`, so
  `session_opened` and `session_detail` carry the plan. No event announces a
  change: a client that read the session before the agent's capabilities
  arrived reads them again. The field is additive and absent for every other
  harness.

### Attachments: what each harness receives

Shared pieces in `fleet_harness::attachments`. A file that does not go inline
is listed by absolute path in Canopy's exact block at the head of the prompt
text (`<system_instruction>Review these attachments before responding to the
user message:` / one path per line / `</system_instruction>`, then a blank
line and the person's text); the transcript keeps the person's text and the
attached blocks, never the block.

| Harness | Images (`kind: image`) | Other files |
|---|---|---|
| Claude (stream-json) | base64 `image` content blocks first in the `user` message (`source: {type: base64, media_type, data}`; PNG/JPEG/GIF/WebP, the SDK's set), up to 3.75 MB each (5 MB encoded, the Messages API limit); a larger one goes by path | paths in the block, prefixed to the first text block |
| Codex (app-server) | `localImage {path}` inputs after the text | the block as its own `text` input ahead of the text; the `userMessage` echo is mapped back (the block's paths and local images become the attached blocks, with the metadata the session remembered) |
| ACP | `image {data, mimeType, uri}` when the agent advertised `promptCapabilities.image`, else a `resource_link` | `resource_link {name, uri, title, mimeType, size}` (every ACP agent must take one) |

`Capabilities.attachments` is true for all three and the fake; `image_input`
is true for Claude and Codex, and for an ACP agent once its `initialize`
said `image`. The daemon refuses attachments for a harness whose
`attachments` is false (`Unsupported`).

### Skills and commands (the composer's `/` menu)

Every adapter reports what its harness offers as `HarnessEvent::Commands(
CommandReport)` (`fleet_core::commands`: normalized by `CommandReport::new`:
typeable names only, no `__internal` ones, descriptions folded to one line and
cut at 160 characters, de-duplicated, sorted case-insensitively, at most 256,
`truncated` says if it cut). It is the harness's state, not a transcript
event: never persisted, not an `EventKind`. The report names the harness's
spelling (`CommandSyntax::Slash`: only `/` opens the menu and `/name ` is
inserted; `Dollar`: `/` and `$` open it and `$name ` is inserted, whichever was
typed), so no client branches on a harness name; `HarnessDriver::command_syntax`
gives it for a session that has not reported yet.

| Harness | Source | Live updates |
|---|---|---|
| Claude Code | the `initialize` answer's `commands[]` (name, description, `argumentHint`; reported before the open completes, so before the first turn); `system/init.skills` marks which are skills (known from the first turn, so every row is a command until then) | `system/commands_changed {commands}` and the `reload_plugins` answer's `commands` (that is how a plugin toggle is seen without a turn); only changes are re-announced (`src/commands.rs`) |
| Codex | `skills/list {cwds:[cwd]}` after the thread opens (enabled skills; description `interface.shortDescription` > `shortDescription` > `description`; skills of plugins the thread does not load are dropped); all `Skill`, syntax `Dollar`. There are no custom prompts over the app-server | `skills/changed` (connection-level, no params) bumps a per-connection `watch`; each thread re-lists with `forceReload` after a per-thread jitter (≤ 1.5 s) with at most one read in flight |
| ACP | `available_commands_update` (the last one replaces the list; also when staged before `session/new` returns or sent while `session/load` replays) | the same notification |

Verified live (Claude Code 2.1.316, codex-cli 0.164.0): Claude's list arrives
at open (58 entries in the capture); Codex's `skills/list` does **not** include
the skills of `selectedCapabilityRoots` plugins, which Codex names
`plugin:skill` and accepts as `$plugin:skill` in a turn.

**The daemon's part** (`fleet-daemon::sessions::commands`). A live session
keeps its harness's latest report (`Live.commands`); a bounded shared cache
(256 lists, keyed by harness, agent and working directory, least recently
touched out) gives a session with none of its own (just created, or parked,
which costs no memory) its siblings' list. What a client sees is the list with
the session's plugin selection laid over it
(`CommandReport::through_plugins`, §10): entries `plugin:member` of a catalog
plugin that is off, or whose member is switched off, are removed; skills and
commands of an enabled catalog plugin that the harness did not list are added
as `plugin:member` with the catalog's description. This is what makes the menu
right *before* the harness applies a toggle at the next turn boundary, and
what supplies Codex's plugin skills. Plugins that are not in the catalog (the
user's own harness plugins) are never touched. Antigravity uses the spellings
in its harness report without adding catalog aliases. Its menu updates when
the harness reports the refreshed selection. Shared Antigravity reports also
require the same compatible catalog root IDs and disabled skills; a parked
session never uses a report from a different selection. The result is stamped with a
daemon-wide increasing `rev` and pushed (§4) on every harness report and
every selection or catalog change; one worker per session coalesces a burst
into at most one more pass. Nothing polls, and an unwatched session costs a
store read or two per change, no wire traffic.

## 8. Endpoint routing and the account proxy

The primary use case is Canopy's **account proxy**: a CLIProxyAPI (CPA) server
that pools the owner's provider accounts behind Claude, OpenAI and Gemini
APIs. fleet points Claude Code, Codex and Antigravity (proxy routing is opt-in) at it by swapping the harness's
base URL to a loopback route on `fleet-gateway`, which holds the client key,
keeps a chat (and its delegates) on one proxy account, and records which
account served each response.
Provider-terms policy for pooling subscription credentials is the operator's
(open decision 1); fleet implements the mechanism.

**Google account risk.** A Google-issued Gemini API key does not reuse a
subscription sign-in. If CLIProxyAPI reuses the subscription sign-in for
`[antigravity] account_proxy` or `quota_account_proxy`, it uses the credential outside
Google's Antigravity client. With `quota_account_proxy`, the proxy calls
Google's internal quota endpoint using the sign-in for the same Google account
that native `agy` uses. Google's
[Antigravity terms](https://antigravity.google/terms) (section 6) state:
“[…] using entitlements or credentials […] directly within third-party
software, tools, or services outside the official Antigravity
runtime; […]” CLIProxyAPI holds the sign-in
credential; fleet does not read or keep it. Use this opt-in path only with an
account you accept losing.
Native sign-in does not use this proxy path when both keys are unset and no
Gemini route is selected. An explicitly selected Gemini profile can point at
CLIProxyAPI even when both keys are unset.

Setting `[antigravity] account_proxy` in `config.toml` opts the user in for
the whole daemon. An Antigravity root session an agent creates uses that
default. `--no-endpoint` opts a session and all its Antigravity delegates out
of the default route. If the user records an opt-out on an ancestor later,
already-running descendants keep their route until they end or the user
stops them.

`fleetd` emits one warning at startup if either key is set. The desktop
new-session picker shows the same notice for a Gemini route. The CLI sends
the notice to stderr when `fleet session new` or `fleet session set` selects
a Gemini route. JSON and text on stdout do not change. The notice does not
block routing or change any default.

**Config** (`$FLEET_HOME/config.toml`; secrets are references, never values):

```toml
[[account_proxy]]                  # one or more named CPA connections
name = "cpa"
url = "http://127.0.0.1:8317"
client_key = "env:CPA_CLIENT_KEY"  # env:NAME | file:PATH (mode 0600) | keychain:SERVICE/ACCOUNT; omit = open server
keep_chat_on_one_account = true    # X-Session-ID / X-Parent-Session-ID (default)
[claude]
account_proxy = "cpa"              # new Claude sessions route through it
[codex]
account_proxy = "cpa"
[antigravity]
account_proxy = "cpa"              # optional; requires the antigravity ACP preset
```

A session picks its initial route **at creation**: `CreateSession.endpoint` (a
profile) > the harness default (`[claude]/[codex] endpoint` or `account_proxy`
in config, else the stored connection; or `[antigravity] account_proxy` in
config only) > none;
Setting `[antigravity] account_proxy` is the user's daemon-wide opt-in to
proxy routing. A root session an agent creates uses the same daemon default
as any other root session. `CreateSession.no_endpoint` (`fleet session new
--no-endpoint`) opts out of that default for the session and its Antigravity
descendants. The session records the profile id or no endpoint for native
sign-in. At resume, Fleet keeps native sign-in or
registers a fresh route from the recorded profile (current values). Fleet
refuses to reopen an older Antigravity delegate with a proxy route that
conflicts with an ancestor's opt-out. Create a new native delegate instead.
Changing the global default does not migrate existing sessions. CLI:
`fleet endpoint list|add|rm|test`, `fleet session new --endpoint <profile>`,
`fleet session route <id>`, and `fleet proxy` for the connection.

For `[[acp.custom]]`, `required_account_proxy` accepts only `api = "anthropic"`. The explicit
profile or `default_profile` must use the gateway and an account proxy.
`base_url_env` and `bearer_env` name distinct, nonreserved variables outside
literal `env`. Only the child environment gets the route URL and bearer.
Fleet refuses native opt-out and all endpoint edits. It refuses handoffs to these
agents at queue time and on saved handoffs, without launching the target.

**Switching an existing session's authentication.** `UpdateSessionEndpoint`
(`session.endpoint` feature) takes an explicit profile id or `null` for native
authentication; omission is invalid. CLI: `fleet session set <id> --endpoint
<profile>` or `--no-endpoint`, separately from model/effort/mode changes. MCP:
`fleet_session_endpoint`. The GUI's session info drawer shows Native, Proxy
with its profile, or Endpoint for a generic profile, and offers native/proxy
choices when a compatible account-proxy profile is available.
Antigravity cannot switch between native and routed auth on the same
conversation because each mode uses a separate home. Create a new session.

The operation preserves the session id, native conversation and transcript.
A live idle session validates compatibility and credentials before releasing
its harness, revokes its old gateway route, then persists the selection and
ends parked. Its next message resumes with the chosen authentication. Running
turns, pending approvals/plans, background work and sessions that cannot
resume are refused. Parked and stopped sessions are updated under the session
claim without being started. Selecting the current endpoint does not restart
the harness. Selecting native sign-in on an already-native session records
the opt-out for its lineage. Only a caller that the daemon verifies as the
person can change an existing session to an endpoint profile or clear its native
choice. An agent within reach can select native sign-in instead.
The actor serializes live changes against sends and edits; a cancelled caller
does not abandon an accepted change halfway through closing. A failed write
keeps the prior endpoint, with the session parked and the old route revoked.
The live switch records the sequence floor for usage resets with the endpoint
write. It publishes the resets after commit and before the new endpoint upsert,
so a resumed actor never reuses a reset's sequence.
The endpoint label changes only after the old harness is released. This
explicit operation closes the gap where a conversation created before proxy
setup stayed on native authentication indefinitely.
An unconfirmed or failed close leaves the session failed with its prior
endpoint, and reports the failure to the caller; a cold auth change refuses
that state. An unexpected Codex error also cannot certify that its pooled
thread unloaded, so it follows the same rule rather than being considered
safely parked. A failed or slow Codex archive has a controlled fallback (§7):
the thread is quarantined and its process drains, so no open reuses the
loaded thread. The close parks resumably, and the reopen with the chosen
endpoint waits until the old process confirms the unload or has stopped (at
most `release_wait`, then a retryable `unavailable`). The process is retired
only when the connection closed or the session's own turn end is not
confirmed.

### The connection (`set_account_proxy`)

An account-proxy connection is a base URL plus an optional client key, given
as a `SecretRef` (`env:`, `file:`, `keychain:`), never the key. The API shows
one connection. It comes from one of two places:

- **Stored**, named `cpa`: the GUI's Settings > Account proxy card, or
  `fleet proxy set --url <url> [--key-ref <ref>]` (`show`, `test`, `rm`).
  Protocol: `get_account_proxy` (memory only), `set_account_proxy { url, key? }`,
  `test_account_proxy`, `remove_account_proxy`; manifest feature
  `account_proxy.connection`.
- **`[[account_proxy]]`** in `config.toml`: one or more named connections,
  read-only through the API.

- *Storage.* `kv` `account_proxy` holds `{url, key_ref}` (the reference, never
  the key). The last check is `kv` `account_proxy.check.v2` = `{url, check,
  models}`, keyed to the URL; `models` are those of that check (a failed
  re-check drops them). Config connections keep the last successful list by
  name and URL in `account_proxy.config_checks.v2`. Neither cache reads checks
  saved before plain-http `localhost` was pinned. A restart reads the caches
  without a network call. `remove` deletes both stored-connection rows.
- *Precedence.* A `[[account_proxy]]` connection is the one in force: the API
  shows it (one named by `[claude]`, `[codex]` or `[antigravity] account_proxy`, else the first)
  with source `config`, and a stored connection is ignored (left in `kv`) while
  it exists. `set` and `remove` are refused there ("defined in config.toml; edit
  it there"); `test` works. fleetd never rewrites `config.toml`. Existing configs
  load unchanged: profile ids derive from profile names (`config_profile_id`), so
  sessions recorded on `cpa-*` profiles keep routing.
- *Derived profiles.* Each connection yields up to four gateway profiles, all
  `via: Gateway` with the affinity and attribution described below:

  | Profile | API | `base_url` | Turn path | Default |
  |---|---|---|---|---|
  | `<name>-claude` | Anthropic | `<url>` | `/v1/messages` | Claude sessions |
  | `<name>-codex` | OpenAI Responses | `<url>/v1` | `/responses` | Codex sessions |
  | `<name>-chat` | OpenAI chat completions | `<url>/v1` | `/chat/completions` | never (ACP agents name it) |
  | `<name>-gemini` | Gemini | `<url>` | `/v1beta/models/<model>:streamGenerateContent` or `:generateContent` | only with `[antigravity] account_proxy = "<name>"` |

  For a config connection, `<name>-chat` is skipped when an `[[endpoints]]`
  profile already has that name. A stored connection's profiles appear and
  disappear at runtime with `set` and `remove`. A profile named like one of
  them (`cpa-claude`, ...), in config or stored, blocks `set`; `put_endpoint` and
  `remove_endpoint` refuse the stored connection's profiles (use the proxy
  commands). A session routed through one fails to resume until it is set again
  after a `remove`.
  `<name>-gemini` is derived only for the config connection selected by
  `[antigravity] account_proxy`; removing this setting removes the derived
  profile. Use `--no-endpoint` to start a native session without removing it.
  Endpoint listings identify Antigravity in `default_for_agents`. When the
  daemon's default ACP agent has a profile default, `ListEndpoints` also adds
  a bare `acp` entry to that profile's `default_for_agents`. This marks the
  default for an omitted agent, not for the entire ACP family. Settings names
  that profile even when a different connection is on the account proxy card.
  `list_endpoints` lists Gemini only for clients that advertise `endpoint.api_extensions`.
  Clients with that feature decode future APIs as `unknown`. The daemon
  does not route an unknown API.
- *Default routing.* A stored connection is the default for new Claude and Codex
  sessions unless config names an `endpoint` or `account_proxy` for that harness
  (config wins). `AccountProxy.routes` lists the defaults that use the
  displayed connection. `acp` in this list denotes Antigravity only.
  A same-family delegate inherits a parent's profile only when the child can
  use it. Other delegates start with their own default. If an Antigravity
  delegate uses a different route from its parent, it does not inherit the
  parent's model or effort. Use the route's default or name them explicitly.
- *The check* (`set` and `test` only; never on a timer, at startup or as a
  retry). (1) The URL is normalized like Canopy (`normalize_url`): trimmed;
  `https://` added when there is no scheme; `http`/`https` only; no userinfo,
  query or fragment; a trailing `/` and a pasted `/v1`, `/v8/management` or
  `/v0/management` dropped; a path prefix (`/cpa`) kept. Plain `http` only for
  loopback hosts, as for every gateway profile (`validate_profile`); the derived
  profiles are validated and their names checked before anything is sent.
  (2) The key reference is resolved (`credentials` when it cannot be read).
  (3) One direct `GET <url>/v1/models` per connection from the daemon (`fleet-gateway`
  `probe_get`): not through a route; `Authorization: Bearer` only when there is a
  key; 15 s timeout; body capped at 256 KiB; redirects not followed. No error
  quotes the body or the key. A manual check of config connections checks the
  displayed connection and any other connection used by a harness default.
  It returns the result for the displayed connection.
- *Ok* is a 2xx with an OpenAI-style list (`{"data":[{"id","owned_by"}]}`).
  `X-CPA-VERSION` is recorded when sent but never required (it is unproven on
  `/v1/*`).

  | `failure` | Meaning |
  |---|---|
  | `bad_url` | the address is not usable (scheme, userinfo, query, fragment, no host) |
  | `dns` | the host name did not resolve |
  | `refused` | nothing accepted the connection |
  | `tls` | the TLS handshake or certificate failed |
  | `timeout` | no answer within 15 s |
  | `not_proxy` | an answer with no model list and no `X-CPA-VERSION` |
  | `unauthorized` | 401, or a 403 that is not a ban |
  | `blocked` | 403 saying the address is banned / too many failed attempts |
  | `credentials` | the key reference could not be read |
  | `server_error` | 5xx |
  | `other` | anything else (e.g. a non-2xx answer that carries `X-CPA-VERSION`) |

- *Never retried.* CPA bans an address for 30 min after five wrong keys, and the
  ban rejects the right key too. Nothing re-probes on its own, and `unauthorized`
  and `blocked` are never retried. `set` saves only when the check is ok: a
  failed `set` writes nothing and returns the unchanged connection (`proxy` is
  the current one, absent when none is saved). `test` with no connection is
  `NotFound`.
- *Models.* For Claude and Codex, the cached models of each harness's
  default connection are appended to `HarnessInfo.models` after
  the driver's own. They are deduplicated, described as
  `via account proxy (<owned_by>)`, and never marked as the default.
  Antigravity gets its routed catalog from ACP. The new-session picker remembers
  the model's route. If the default route changes, even while the picker is closed,
  it clears a model that the new catalog does not list. A routed selection must
  come from that catalog. If there is no selection, ACP uses the route's default.
  The Antigravity picker sends the profile ID it validated, or explicitly
  requests native authentication. The daemon must not apply a different
  default while the picker waits for a catalog update.
  All lists read from memory only.
- *Events.* `set` (ok), `remove`, and a `test` that changed the outcome or the
  models announce `catalog_changed` `endpoints` and `harnesses`.
- *`test_endpoint`* is unchanged: through a route, `Unreachable` still lumps DNS,
  refusal and TLS together. Only the account-proxy check tells them apart.

**Generic profiles** (kept, not the focus): `EndpointProfile { id, name, api:
Anthropic | OpenAiResponses | OpenAiChat | Gemini, base_url, auth: None |
Bearer{secret} | ApiKey{secret}, headers, model_map, compat, via: Direct |
Gateway }`, from `[[endpoints]]` (read-only, wins a name clash with a stored
one, which is listed `shadowed`) or `put_endpoint`/`fleet endpoint add`
(validated: URL, secret-reference syntax, a plain-http base URL must be a
loopback host for both `gateway` and `direct`;
unique names). The same check runs on every use that reads the credential
(`prepare` for a session, `test_endpoint`), before the secret is resolved, so
a stored row from an older build is refused with the reason. At start, a
`[[endpoints]]` `direct` profile whose only defect is plain http to another
machine is skipped with a warning that names it; any other invalid config
profile (also a `direct` one with another defect) still stops the start. Static `headers` are stored as written and are not for
credentials (use `auth`, a secret *reference*): listings, `put` results and
`Debug` show header names with the value `<redacted>`, and sending a listed
profile back keeps the stored values. `via: Direct` hands the harness the real URL and credential
(it lands in the harness environment); `Gateway` never does. `[claude]
endpoint = "<profile>"` is the generic default. Not built on further: model
remapping beyond `model_map`, side-model pinning, non-Anthropic compat flags.

`test_endpoint` sends one `GET /v1/models` (`/models` under a `/v1` base) through
a temporary route and reports more than the status: it reads at most 256 KiB of
the answer (chunked or sized) and returns the first 64 model ids of a
`{"data":[{"id":..}]}` (or `{"models":[..]}`) body with the full count, plus
`X-CPA-VERSION`. A body that is no list is not a failure. A non-2xx answer is
classified into `TestFailure` and a one-sentence, secret-free `error`: the
gateway's own `502 upstream_error` is `unreachable` (name lookup, refusal and
TLS cannot be told apart), its `504 upstream_timeout` or the 20 s limit is
`timeout`, 401/403 `unauthorized`, 404 `not_found`, other 4xx `rejected`, other
5xx `server_error`, an unreadable secret `credentials`. Response bodies are
never copied into the result: an upstream may echo the key it was sent.

**Harness translation** (`fleet-harness::endpoint`): Claude gets
`ANTHROPIC_BASE_URL=<route>`, `ANTHROPIC_AUTH_TOKEN=<route token>`, blank
`ANTHROPIC_API_KEY`, `CLAUDE_CODE_USE_BEDROCK`/`VERTEX` cleared; Codex gets
thread-scoped `model_provider`/`model_providers.fleet_endpoint.{name,base_url,
wire_api="responses",requires_openai_auth=false}` plus the route token as the
thread's bearer (so endpoint differences do not split the app-server pool).
ACP agents use a per-agent env mapping.

Antigravity gets `GOOGLE_GEMINI_BASE_URL=<route>` and
`GEMINI_API_KEY=<route token>`. The daemon resolves the effective ACP agent
before validating a profile on both open and resume. Antigravity refuses
direct profiles before credentials are resolved. Each route needs its own
token to preserve per-session affinity, attribution and 429 evidence; routed sessions do not
share ACP processes. The gateway allows `x-goog-api-key` as route auth but
strips it before it injects the real upstream credential. It forwards only
caller content, negotiation and SDK identification headers. A brokered Gemini
route preserves `content-type`, `content-encoding`, and `x-goog-api-client`
without decoding the request body. Caller project, quota and billing headers
cannot select the upstream account. Gemini routes
allow `/v1beta/models` and model actions under it, with no query or `alt=sse`;
`?key=` is not accepted. Use the root of the upstream URL (before `/v1beta`).
`fleet endpoint test` for Gemini uses `GET /v1beta/models`, which does not
clear a limit. Only a successful generation for the same model clears older
evidence. The lookup uses the model ACP applied to the prompt, not the
requested alias. Success bodies stream without inspection. For Gemini
generation 429s, the observer reads the bounded error body inspection result.
On credentialed routes it sees the sanitized result, not the upstream secret.

Codex also receives the typed `modelProvider` on resume/fork: its persisted
provider can override a config-only selection. Native resumes resolve the
provider from `config/read` (OpenAI if unset), and refuse to guess if that
lookup fails. Codex parking archives the thread to unload it, then resume
unarchives the same conversation. Unsubscribing alone leaves a loaded thread
that can ignore fresh route settings, including a new gateway token, so it
cannot safely implement parking for authentication changes.

**Secrets** (`fleet-daemon::secrets`): `SecretRef` strings only name a source.
`env:NAME` reads the daemon's environment live; `file:PATH` requires no
group/other access (0600), is a regular file owned by the daemon's user (not a
symlink), is opened once with `O_NOFOLLOW` and judged by `fstat` on the open
descriptor (no check-then-open race), is read through a 16 KiB cap and uses the
first line; `keychain:SERVICE/ACCOUNT` runs `/usr/bin/security
find-generic-password -w` (macOS). File and keychain results are cached for
5 s **including failures** (a broken keychain costs one `security` spawn per
TTL, not one per request); when an entry expires concurrent requests share one
read (single-flight per reference); each read is bounded to 8 s (the `security`
child is killed on timeout); availability changes are logged when they happen,
not per request, as "a secret could not be read" or "a secret is readable
again" with no reference, path, variable, keychain item or error text (the
caller logs its own neutral context, such as an endpoint name). Error text
names only the kind of source ("the secret file", "the secret's environment
variable", "the secret's keychain item"), never which one, because callers
put it in logs, notices and API answers. Values are never returned by any
API, logged, put in errors or written to harness config. The gateway
re-resolves the credential per request, so rotation needs no respawn; if a
re-read fails it keeps the last good value, and a route whose key was never
readable answers 401 `credentials_unavailable` instead of going out
unauthenticated.
Provider processes do not inherit the source of a gateway `env:NAME` reference.
The filter preserves explicit assignments, including a generated route bearer
with the same name. The daemon can still read the variable. A same-user agent that independently reads
a `0600` secret file is outside this boundary.

Managed MCP server slots (§10a) use the same `env:`, `file:` and `keychain:`
references, plus `stored` values held by fleet. The `file:` resolver refuses
any file that is a vault entry, judged on the descriptor it opened (device and
inode against the vault's entries), so symlinked ancestors, `..` and hard links
cannot name a vault entry and nothing can swap the path between check and read.
The check runs on actual reads only, never on cache hits. The vault is
under that 0700 directory; each entry is a 0600 file named by the hex
SHA-256 of its logical id (for example `mcp-value/<server>/<slot>`), written
through a private temporary file, `fsync` and rename. The exceptions are the
vault's headers, 0600 files that keep readable names so nobody deletes them as
orphans: `vault-header`, `vault-header.ephemeral` (`FLEET_VAULT_KEYS=
ephemeral`), a transient `vault-header.pending`, and archived
`vault-header.lost-<hash>` files. Only those exact
forms get a readable name, so no id can name a path outside the directory. The directory is checked for symlinks and foreign
ownership when opened.

**Sealed vault records** (`secrets::sealed`, the owner's "align with Canopy"). Every entry the vault holds is
sealed: MCP OAuth token sets (`mcp-oauth/`), the dynamic client registration
cache (`mcp-oauth-registration/`), stored MCP static values (`mcp-value/`),
the Canopy account's key (`canopy/`, §10b), and any entry added later. The
key structure is Canopy's daemon-native vault's (ADR 7), as record format
`fleet-sealed:v2:`:

- *The slot* holds a random 256-bit key-encryption key (KEK), one per install.
  On macOS it is a login-Keychain generic password (service `fleet Safe
  Storage`, account `vault-key-<hash of the canonical vault path>`), read
  through `security-framework`. On Linux it is an item in the Secret Service
  default collection with the same `application` and `account` attributes,
  read through `secret-service`. Other platforms have no keychain (below).
- *The header* (`vault-header`) is
  `fleet-vault-header:v2:<vault id>:<base64url nonce‖wrapped data key‖tag>`.
  The vault id is minted once (32 lower-case hex digits, so it fits Canopy's
  slot pattern `^[a-z0-9][a-z0-9-]{0,63}$`). The 256-bit data key is
  AES-256-GCM-wrapped under the KEK with the vault id as associated data. The
  first sealed write creates the header (a legacy record's rewrite at its
  first read counts as one); reads of sealed records never do. A header that does not
  parse, or does not open under the slot's KEK, is
  `SecretError::SecureStorage` (`storage_unavailable`) and is never replaced:
  a new data key would orphan every record. Restoring the file restores them.
  Only the header step ever makes a slot key, and never while a header exists
  and the slot holds a key. A header is never deleted. When the slot answers
  "no key" (the item was deleted, `$FLEET_HOME` moved or renamed, which
  changes the account, or another Secret Service provider answers), a read is
  refused as a lost key. A write asks the slot again, making nothing: a key
  that came back opens a header and nothing changes, and a key that opens no
  header is refused like any foreign key. Only a slot still empty starts a
  new vault: the header is copied aside as `vault-header.lost-<hash of its
  text>`, a new key is made in memory, the new header is written as
  `vault-header.pending`, the key is stored, and the pending header is put in
  place. A failure before the store leaves the slot empty, so the next write
  starts over; one after it leaves a pending header that the stored key
  opens, which the next read or write puts in place. No state needs a
  "recovery in progress" marker, so a foreign key can never pass for one. The
  vault uses the first header that opens under the slot's key (the current
  one, a pending one, then the archived ones), so the old records reopen if
  their key comes back. A locked or
  unanswered slot never starts a vault, and a definite "no key" is not asked
  again for 30 s on reads. `FLEET_VAULT_KEYS=ephemeral` has its own header,
  `vault-header.ephemeral`, so it never touches a real one.
- *Records* are `fleet-sealed:v2:<base64url nonce‖ciphertext‖tag>`, one
  AES-256-GCM record (`ring`) per entry. Its key is HKDF-SHA256 of the data
  key, with the vault id as salt and `fleet-sealed:v2:` followed by the entry id
  as info. The associated data is `fleet-vault:<entry id>`. A file copied over
  another entry, or into another vault (another header), does not open. The
  KEK can change without re-sealing the records (only the header is re-wrapped);
  fleet has no rotation command yet.
- *Key reads.* The slot is read on first use, never at boot unless a stored
  sign-in exists, and is then cached for the daemon's life: one prompt-free,
  single-flight read per daemon however many entries are opened. The header
  is read once too, and its record-key material (an HKDF pseudorandom key) is
  cached; the data key itself is dropped once unwrapped. Key buffers fleet
  owns (slot key, its hex form, random bytes, record keys, AEAD buffers) are
  wiped when dropped (`zeroize`); `ring`'s own key schedules and the
  plaintext `Secret` strings handed to callers are not. Token sets are decrypted once into the in-memory token
  cell, so the gateway hot path never reaches the vault; stored static values
  are read when a session's MCP servers are resolved.
- *Refusal.* As Canopy does, an unavailable, locked or refused keychain refuses
  reads and writes (`SecretError::SecureStorage`) until the key is first
  loaded. Because the KEK and the record keys are cached for the daemon's
  life, a keychain locked after that does not refuse reads (Canopy's
  `assertCanRead` checks at every read). fleet never writes plaintext
  and never unlocks a locked collection, which would prompt (Canopy's "never
  dismisses unlock UI" rule): a locked store stays `storage_unavailable` until
  the person unlocks it. The refusal is asked again at most every 30 s, so a
  denied prompt is not repeated once per server at boot. One keychain request
  may take 4 s before its caller treats the keychain as unavailable. The request
  runs on its own thread and keeps waiting, so an unanswered macOS prompt never
  holds daemon startup past the client's spawn timeout. A later call collects
  its answer instead of asking again. A stored grant that boot could not read
  (`storage_unavailable`) is restored by the auth maintenance pass (every 30 s,
  under the server's lock) once that request is answered, with no restart or
  new sign-in. Maintenance never asks the keychain itself (`Vault::key_ready`),
  so after a refusal (Deny, a locked keychain) the person is not prompted in
  the background. Only a sign-in, a session that resolves a stored static
  value, or the next start asks again. A server whose stored static value
  cannot be read is skipped with the `mcp_server_skipped` notice, naming the
  OS keychain as the reason; deletes never need the keychain.
- *Upgrade.* Every rewrite goes through the vault's atomic temp-file and
  rename, and happens only if the file still holds the value that was read
  (under the vault's write lock), so it never undoes a concurrent write or
  delete. Reading a legacy record (plaintext, or `v1`) needs the vault's keys
  first: a locked keychain, or a header that cannot be read or does not open,
  refuses it and keeps the file. Only a failed write (the header or the
  record on a full disk) defers the rewrite: the value is still used and the
  file is retried at its next read. An ephemeral vault never rewrites a
  legacy record, which would be lost with the process.
  - Temporaries a crash left between a write and its rename (`.tmp-*`, which
    a daemon before sealing filled with plaintext) are removed when the vault
    opens, through the directory's descriptor under the vault's write lock,
    and the directory is synced. The daemon opens its vault once, under its
    instance lock and before any read, so every migration runs after it.
  - A plaintext OAuth record (JSON) from a daemon before sealing is sealed in
    place, in `mcp-oauth/` and `mcp-oauth-registration/` only: those are the
    namespaces that ever held plaintext JSON. Plaintext anywhere else
    (`mcp-value/`, `canopy/`, later families) is an unknown format, refused.
  - A `fleet-sealed:v1:` record (AES-256-GCM directly under the slot key, which
    v2 keeps as its KEK, so the slot item does not change) is rewritten as v2.
  - A stored MCP static value from a daemon before every entry was sealed
    lives in plaintext at `mcp/<server>/<slot>`. It moves: its exact bytes are
    sealed into `mcp-value/<server>/<slot>`, then the legacy file is deleted
    (a crash in between repeats the move at the next read). Only an older daemon
    writes a legacy file, so one that exists is always the newer value and
    replaces any sealed copy. A write to `mcp-value/` deletes any legacy file,
    and so does every deletion (`secret set` rollback, clear, server removal,
    target change). Callers cannot name `mcp/` ids, so fleet never puts a sealed
    record where an older daemon reads plaintext.
  - Records are migrated when read, so the auth maintenance pass, once the
    keychain has answered, reads every stored value and OAuth grant one time
    and logs how many vault files are still not `v2` records (a count, never
    names). Client registrations and values of removed servers have no id to
    read, so they are sealed at their next use and counted until then.
- *Residual risks.* A writer running as the person's user can plant legacy
  plaintext (an `mcp/` file, OAuth JSON) that fleet then accepts and seals,
  or roll a record back to an older revision whole, which still opens. `mcp/`
  acceptance stays because downgrades round-trip through it. Migration seals
  the files fleet reads; old inodes, snapshots and backups can still hold the
  plaintext, so static credentials stored before the upgrade are best
  rotated. (Canopy's record format lists the same residual risks.)
- *Unreadable records.* A lost key, a missing header, a failed authentication
  check or an unknown `fleet-sealed:` version is refused and the file is kept.
  `fleet mcp-server secret set` over such a value replaces it (there is nothing
  to restore if the write is rolled back).
- *Downgrade.* The slot item keeps its form, so an older daemon still opens its
  own v1 records. It reads a v2 OAuth record as an unreadable token record: that
  server is left signed out and the file is preserved (the unknown-format rule
  in section 10a). It reads a moved static value's legacy id and finds nothing,
  so that server is skipped as having an unreadable secret; it never receives
  a sealed record as a credential. A value it signs in or sets again is
  written in plaintext (`mcp-oauth/` or `mcp/`), and the next upgrade seals or
  moves it again.
- *Windows* (specified, not built; §13). The slot will be a
  Credential Manager generic credential (`CredReadW`/`CredWriteW`/
  `CredDeleteW`, `CRED_TYPE_GENERIC`, `CRED_PERSIST_LOCAL_MACHINE`, scoped to
  the user) with target `fleet Safe Storage/vault-<vault id>`, through
  `windows-sys` (`Win32_Security_Credentials`) behind `cfg(windows)`, as
  Canopy's `credential_slots_win32.c:61-94`. Until fleet builds for Windows,
  `OsKeychain` answers "no OS keychain on this platform" there.
- *Tests.* Tests never use the real keychain. Daemon tests get an in-memory
  key store: `MemoryKeyStore`, which the test-support kernel openers force.
  Real daemons started by tests get `FLEET_VAULT_KEYS=ephemeral`, whose sealed
  entries do not survive a restart. Its key lives only in the process, so its
  header (`vault-header.ephemeral`) left by an earlier process is a lost key,
  never a corrupt header: the first write after a restart starts a new one.
- *What the person sees.* On macOS, the Keychain item is created by `fleetd`
  itself, so its default access list trusts that binary and reads do not
  prompt. After `fleetd` is rebuilt or upgraded (an unsigned binary's identity
  changes), macOS asks once whether `fleetd` may use "fleet Safe Storage";
  "Always Allow" ends the prompts for that binary. With no GUI session (SSH),
  or after "Deny", the keychain is unavailable. On Linux, a locked or missing
  Secret Service is unavailable until it is unlocked. Without a keychain, MCP
  sign-ins and `fleet mcp-server secret set` values are refused; `env:` and
  `file:` references still work (`keychain:` references need macOS's keychain
  too).

**Gateway wiring**: the daemon owns one `fleet_gateway::Gateway`, bound lazily
on loopback at the first routed session. Each routed session open registers a
route (token in the URL path and as the harness's bearer); the route guard is
attached to the session's admission record and dropped when the harness exits
or fails to open, which revokes the route (404 afterwards). `GetSessionRoute`
(`fleet session route`) returns the live route's stats; `SessionStats` carries
`routes_registered/active/route_requests`.

**Managed MCP OAuth route profile** (§10a): This route profile applies to harnesses that accept managed HTTP servers. OAuth servers use the same gateway
with a separate MCP profile. A route is bound to the server's **exact
configured URL string**; the configured path is part of the binding, so even a
path-only edit signs out and invalidates the old binding. A route-root request
maps to that URL exactly (for example `/mcp`, never `/mcp/`). Only that
endpoint is reachable: route-local `/.well-known/oauth-*` discovery paths are
404. Requests allow `accept`, `content-type`, `mcp-session-id`,
`mcp-protocol-version` and `last-event-id`; no affinity headers are added, and
the upstream `mcp-session-id` is returned to the harness. The upstream
`WWW-Authenticate` header is stripped for every status. On upstream 401 or
403, the route returns a fleet JSON sign-in message and no challenge, so a
harness cannot start a second OAuth flow. The route injects the current access
token and configured static headers per request; neither reaches the harness.

**Account-proxy behaviour** (mirrors Canopy `account-proxy/routing.ts` and the
loopback broker `agents/codex-gateway-proxy-service.ts`):

- *Affinity*: `X-Session-ID` = `fleet-` + a hash of the session id,
  `X-Parent-Session-ID` = the parent's hash for delegates; the harness's own
  session headers never reach the proxy (header allow-list). The hash
  (`fleet_harness::endpoint::opaque_session_id`) is used for **every** profile
  kind: a generic gateway profile or a direct-mode Codex thread gets the same
  hashed ids, never fleet's raw session ids. A Claude chat's
  `metadata.user_id` in the body is left untouched (it outranks generic
  headers at CPA), so a chat and its in-process subagents stay on one account.
- *Attribution*: `X-CPA-TRACE-ID` (`<14-digit ts>-<auth_index>-<request>`) is
  parsed on **every** upstream response (retries included); per session the
  accounts and response counts are recorded in an O(1) LRU (hash index +
  intrusive recency list, no scans under the lock) sized `[gateway]
  tracked_sessions` (default twice `max_live_sessions`, at least 4096), at most
  16 accounts per session (least recently used out). A session whose route is
  dropped is *retired*: still readable (so a park/resume is told it moved
  accounts) but first in line for eviction, so stopped sessions never displace
  live ones.
  Only a successful turn request (`/v1/messages`, `/responses`) moves the
  chat's current account; changes become durable `account_transition` items
  with original observation time, connection and full previous/new ids. The
  bounded observation queue has a five-millisecond delivery deadline; overload
  increments `session route.observation_drops` rather than holding a model
  response until the actor drains it. A successful upstream response therefore
  does not promise observation admission; explicit history reads flush accepted
  moves. The actor owns the receiver and drains
  accepted moves before a turn ends or the terminal state is published. A turn
  has one stable item id: the first move commits immediately; subsequent moves
  update an in-memory summary (`count`, optional `first_at`, latest `at` and
  `to`), committed at turn end, exit, or an explicit history read. Without
  reads, at most two account-item commits occur per turn. A crash can lose
  unflushed updates; the first committed move remains durable. Outside-turn
  moves commit individually. A last-account kv index commits atomically with
  the item. Activation seeds the tracker from it; pre-index history is scanned
  backward once per session and memoized, including negative results. Session
  deletion removes the index. `session.accounts` negotiates the item; older
  clients receive equivalent system text. New daemons emit no switch banner.
- *Local account labels*: the socket writer synchronously decorates a private
  copy from a bounded (4,096-entry) inventory cache per configured proxy. Cold
  reads use IDs. Stale/cold reads schedule one background refresh per source;
  writers never await secrets or network I/O. `GET /v8/management/credentials`
  uses `management_key` through SecretStore, a three-second network timeout
  and four-MiB cap; no redirects or body/error logging. The management key is
  sent only to an `[[account_proxy]] url` over `https://`, or over `http://`
  to a loopback address (127.0.0.0/8, `::1`, or the name `localhost`, which
  is never resolved over plain HTTP) (`endpoints::check_management_url`, which
  checks the URL every management-key request uses and keeps it, so the `Host`
  header is the configured one); for any other URL the connection has no
  labels and fleetd logs one warning with the connection name. A bracketed
  host must be an IPv6 literal. The shared probe (`fleet_gateway::probe_get`,
  also the account-proxy check) follows the gateway route: for plain http to
  a loopback host it connects to the pinned address itself
  (`fleet_gateway::loopback_address`; `localhost` is `127.0.0.1`), so a check
  reaches the same listener a session does. It skips interim heads without
  extending the deadline. A 101 is a final HTTP status, not an interim
  head. The probe does not use the upgraded connection. A valid `HTTP/1.0`
  or `HTTP/1.1` 401 or 403 status line is final. The rest of the head and
  then the body get one second each. A later error, a stall, or the probe's
  deadline (which covers the lookup, the connect, TLS and the head) does not
  erase that result. A bearer over plain http goes
  only to a loopback address (it drops every resolved address that is not
  loopback; with none left it refuses with `ProbeError::NotLoopback` and sends
  nothing). Failed parsing keeps
  the last good map. Static warnings are deduplicated by key fingerprint
  (bounded to 64 keys per source). Labels prefer email, label, account, name
  and strip invisible direction and zero-width controls. Both
  `session.accounts` and `session.account_labels` must be requested, with GUI
  kind, on the peer-checked local Unix transport. Only the GUI requests labels;
  library defaults, CLI and MCP do not. The shared projection guard denies
  remote ingress even if it claims Gui and requests both features. Stored
  items, shared events, logs, CLI, MCP and remote output retain IDs. Resolution
  is at read time, not a historical identity snapshot: renames/reused indices
  can relabel old rows. Refreshed labels appear on a subsequent read/event.
  Only configured connections with a management-key reference have labels;
  API-stored connections retain IDs. No lookup runs in a GUI render.
- *Failures*: an upstream 401/403 counts as a credential rejection and raises
  one `account_proxy_credential_rejected` notice per key generation; `X-CPA-VERSION`
  below 8 raises `account_proxy_version` once per proxy connection (and per
  reported version), not per session. fleet has no native
  sign-in recovery, so proxy failures cannot be mistaken for native ones.
- *Out of scope / later*: local mode (downloading and running CPA), the
  management API mutations and limits (the one read is the `agy` account
  quota, "usage limits"), quota waiting, a second
  stored connection (`config.toml` may name several; the API holds one).

**Canopy parity** (account-proxy path):

| Canopy | fleet |
|---|---|
| `ANTHROPIC_BASE_URL`/`AUTH_TOKEN`=loopback token, blank `API_KEY`, `USE_BEDROCK`/`VERTEX` cleared | same; the token is a per-route 256-bit secret, not a shared constant |
| Codex provider block (`wire_api=responses`, `requires_openai_auth=false`, `base_url`=route) | same; provider id `fleet_endpoint`, name = profile name |
| Real key injected per request, `resolveToken` + credential version, `onCredentialRejected(status, generation)` | `CredentialSource` per request with generation; same callback; 401 `credentials_unavailable` when a required key is unreadable |
| Held-back harness headers: Claude forwards only `CLAUDE_BROKER_FORWARD_HEADERS`; Codex only the responses-lite marker; session headers, `x-canopy-*`, `X-Codex-Turn-Metadata` dropped | `RouteSpec::broker_profile()`: identical allow-lists (+ `content-type`/`content-length`) |
| Allowed paths `/v1/messages`, `/v1/messages/count_tokens` (Claude), `/responses` (Codex); queries `beta=true` only (Claude), none (Codex) | queries identical; paths are a superset (`/v1/models`, `/v1/complete`, `/models`, ... so `fleet endpoint test` works); a refused path/query is 403, not 404 |
| `X-Session-ID` = opaque hash of the session key, `X-Parent-Session-ID` for delegates, `keepChatOnOneAccount` | same, hash of the session id (`fleet-<32 hex>`) |
| Request buffered up to 8 MiB (413), replay on 500/502/503/504/529 and pre-connect errors only; delays 250/750/1500 ms, 8 s budget, `Retry-After` (seconds) capped at 2 s; never replays after headers | same retry policy (`RetryPolicy::default()`); `Retry-After` HTTP-date form is ignored. Deliberate difference: bodies over `[gateway] max_request_mib` (default 8) stream once without replay instead of 413, except required cache-control rewrites (below). Held bodies draw on a gateway-wide byte budget that Canopy's single-user broker does not need |
| `stripCacheControl` for upstreams without prompt caching | `RouteSpec::strip_cache_control` (recursive, JSON bodies); the generic `compat.disable_prompt_caching` also sets `DISABLE_PROMPT_CACHING` |
| Response relayed with `content-type`, `retry-after` and marker headers only | end-to-end response headers are relayed unless they contain the injected credential (rate-limit headers normally reach the harness) - deliberate |
| Attribution per session from `X-CPA-TRACE-ID`, LRU 500, `movesChat` only for a successful turn request, switch event | same (`Tracker`) with an O(1) LRU sized to the live sessions (not 500), exposed in `GetSessionRoute`; switch becomes a `Notice` |
| Route decided once at session creation; routing signature recreates the session | decided once per open and recorded; a profile edit applies at the next open (resume); no signature compare |
| Version gate (`X-CPA-VERSION` >= 8) | warning notice once per connection |
| Static `x-canopy-*` attribution headers forwarded (`ANTHROPIC_CUSTOM_HEADERS`) | profile `headers` are sent by the gateway; not used for the account proxy |
| Quota waiting (`waitForQuotaRecovery`), management API, local runtime | not built |

The gateway itself (`fleet-gateway`): one listener for all sessions;
loopback-only bind; path traversal and encoded separators rejected; the route
token is never forwarded; a credential over plain http goes only to a loopback
address, never on the strength of a name (`fleet_gateway::loopback_address`,
the one rule the probe and the daemon's management-key URL also use): a
plain-http upstream must be a loopback address; the route keeps its
configured URI and `Host` (so `localhost:<port>` and `127.0.0.1:<port>` are
separate connection pools), and the upstream client's connector
(`loopback::PinnedHttp`) connects a plain-http request for a loopback host to
the address itself (`localhost` is `127.0.0.1`, no lookup), by the same rule
as the probe (`loopback::plain_http_pin`), so a check and a session reach the
same address; https keeps the normal lookup and the TLS name check for both; `allow_insecure_upstream` admits another plain-http host
only for a request that carries no credential (a resolved or prepared route
credential, or static headers), else the request is refused with `403
insecure_upstream` before any connection. Request bodies stream through unless
the route replays or rewrites them. Responses never carry the route's upstream
credential back to the agent in headers or bounded error bodies. The gateway
checks header names without regard to case and drops headers that contain the
credential. It does not relay upstream reason phrases. Credentialed routes
drop trailers. On these routes, a non-2xx body must have no `Content-Encoding`
and no transfer coding other than chunked. The gateway reads for at most
250 ms, 8 KiB, and fewer than 128 frames. It re-serializes JSON only if no
decoded key or string value contains the credential. Otherwise it keeps the
status and omits the body. Success bodies stream uninspected (SSE event by
event) and are outside this boundary. An MCP route replaces an upstream 401
or 403 with a local JSON response. Memory is
bounded globally: bodies held for replay/rewrite reserve their size against a
byte budget (`[gateway] max_buffered_mib`, default 256) before they are read; a
request that cannot reserve **streams through unreplayed** (a route that must
rewrite the body, `strip_cache_control`, answers `503 gateway_busy` with
`Retry-After: 1` instead of forwarding it unrewritten), and a buffered body
that does not arrive within `request_body_timeout_secs` (default 60) gets 408
and returns its reservation. Rewrites reserve four times the body size to
cover the original, parsed JSON, and serialized output. Unknown lengths reserve
the whole per-request limit (four times it for rewrites): to buffer them,
`max_buffered_mib` must be at least `max_request_mib` (or four times it for
rewrites), within the shared cap of `u32::MAX` bytes (just under 4 GiB). A smaller budget intentionally
makes retry-only requests stream once. A rewrite reservation above the total
budget still returns 503, with a configuration-specific message pointing to
`max_buffered_mib` and a `rewrite_budget_too_small` warning; waiting alone
cannot make it fit. The per-request replay/rewrite limit is
`[gateway] max_request_mib` (default 8): a declared length above it streams
immediately without a reservation; an unknown/chunked body stops collecting
on the first frame crossing it and chains those original frames to the unread
stream without copying the prefix. It holds at most the limit plus one incoming
frame, against the prefix reservation until the exchange ends, never the whole
upload. These requests get one upstream attempt, with no replay. This avoids
killing long Codex/Claude sessions whose histories exceed 8 MiB.
`strip_cache_control` routes keep a clear `413 rewrite_request_too_large` above
the limit (both declared and chunked): those routes remove cache fields for
upstreams that do not support them, so forwarding unrewritten would break the
route contract. The response points to `max_request_mib`; a structured
`rewrite_over_limit` warning carries no body contents. `GatewayStats` reports
`buffered_bytes` and `unbuffered_requests` (budget or per-request fallback);
route/global totals expose `streamed_over_limit` separately, also logged as a
structured reason. Shutdown: `EndpointService::shutdown` (called when the
kernel stops) revokes every route (new requests get 404) and the gateway is then
dropped with the daemon, which aborts connections still open **without a grace
period**; `Gateway::shutdown` (grace for in-flight requests,
`GatewayConfig::shutdown_grace`) exists for embedders and tests but the daemon
does not call it, because sessions are already stopped by then.

## 9. Cross-agent communication and cross-provider subagents

Native provider subagents are opaque and provider-locked, so fleet provides a
**host-owned delegation tool family**, defined once (JSON Schema in
`fleet-core`/`fleet-daemon`) and projected into each harness:

| Tool | Purpose |
|---|---|
| `fleet_delegate` | start a child session on **any** harness/model (inherit worktree, new worktree, or none) with a prompt; returns delegate id |
| `fleet_delegate_output` | paged result/transcript of a delegate (page size ≤ 64 KiB) |
| `fleet_delegates` | list my delegates + status |
| `fleet_delegate_message` | follow-up / steer a delegate |
| `fleet_delegate_stop` | stop a delegate; `scope: session` (default) or `tree` to also stop its descendants |
| `fleet_send_message` | send a message to a peer session in my project (acceptance receipt); refused for a recipient with more autonomy than the sender, wakes a parked top-level session unless `wake: false` (then held for its next turn; a parked delegate is held too), rate limited per sender |
| `fleet_sessions` | discover sessions in my project (scoped) |
| `fleet_session_usage` | read durable token totals and paged turns for my session, project or delegation tree |
| `fleet_get_base_branch` | read the caller's worktree tracked choice and resolved diff base |
| `fleet_set_base_branch` | set an existing comparison ref or explicitly clear the caller's worktree choice |
| `fleet_send_focused_response` | show the person a focused response (Markdown, 1 to 32 KiB) in the caller's own session; what the person sees in Focus Mode |

- **One rule for tools and socket.** An agent is held to "no more autonomy
  than the caller" through broker tools, CLI and stdio MCP (§4 "Callers",
  *Reach*). Live broker calls use `Reach::session_authority_from`, with the
  harness identities captured for that call: the lowest of the session's
  own autonomy floor, each process's sticky floor and its served sessions'
  floors. A claimed identity that is gone or cannot be confirmed is `plan`.
  `fleet_delegate` caps the child's planned mode; `fleet_send_message` and
  `fleet_delegate_message` refuse a target whose autonomy ceiling exceeds
  the caller's floor, before settings or queue changes, again after model
  discovery and right before the settings or queued plan are written (a
  refusal changes neither), and again after retuning. A rowless delegate counts at its planned mode. Live sends and
  steers carry an actor guard checked after preparation waits. A broker
  steer (`fleet_delegate_message`, a peer message to a busy target) is
  labelled `Provenance::Agent { from }`, not as the person: the target's
  open questions and plan stay for the person.

  The daemon checks an agent's authority when it admits an interrupt, stop,
  or park request for one live session. The target ceiling must be within the
  caller floor. The check uses applied state.
  The check reads the caller that the daemon authenticates for the connection.
  A caller with conflicting session evidence is checked with the plan floor.
  A refused request sends no interrupt or close to the actor that failed
  admission. A refused stop may already have cancelled a queued reopen.
  A caller that the daemon authenticates as a session is checked, whether or
  not the daemon knows its harness.
  Other lifecycle routes (tree requests, cold requests, delegate tools, mode
  reports) keep their existing rules.

  Queued spawns, follow-ups and mail retain the accepted floor and captured
  identities. All use `Reach::queued_sender_floor`: start at that recorded
  cap, lower by the sender's current row/autonomy floor (including cold
  settings edits), or `plan` if the row cannot be read. Unresolved identities
  or unknown process liveness mean `plan`; a current process lowers the cap
  by its sticky floor; a proven exited process is ignored because it can no
  longer act. Live guards (`Reach::session_authority_from`: the steer
  guard, peer delivery guards and the spawn plan) are stricter: any captured
  process that is gone, or cannot be confirmed, means `plan`. Both fail
  closed. They differ for a sender whose process exits between capture and
  check (a Claude session that parks): its live peer message to an idle
  target is refused, while the same message queued as mail is delivered at
  the sender's current row floor. Merging queued text from several senders keeps the lower cap,
  unions the identities and keeps every sender, so each sender's current row
  floor counts: any one of them narrowed refuses the merged item.
  Queued sends check this rule in their delivery guard. Spawns check before
  launch and guard the child's initial turn after admission and opening; a
  refused first turn stops the child and settles its delegation `failed`.
  Fleet retries a delegate open when the permission check moves, but only
  before a launch, a native request or a durable ACP reservation. A
  permission lowering after ACP initialization, or after a reservation,
  ends the attempt. For a delegate with a session row, Fleet records
  `Failed` and gives the parent the reason. The first-turn permission check
  still applies.
  Mail merged into another turn first passes a cheap synchronous filter
  (recorded process floors only, with no OS probe under the broker lock),
  then travels as separate text blocks with independent queued guards. The
  actor runs the turn's own guard and every rider's guard together, after
  preparation and any restart-claim write. Running them together does not
  make them simultaneous: a verdict reached early can age while another
  check still awaits. So the actor reads the daemon-wide authority
  generation (`Credentials::authority_generation`) before the checks and
  acts only if it is settled after them (`authority_settled`); otherwise all
  the checks run again, up to three times, and then the turn is refused.
  The generation moves on every lowering of authority: a lowered process
  sticky floor, a process observed gone and pruned (its captured identity
  then reads `plan`), and a lowered session mode. A live mode is lowered
  under its row lock, which moves the generation as the change is made. A
  cold mode is lowered in a store write, so it is marked in progress (the
  counter's low bits) from before the write until after it: a snapshot taken
  while one is in progress never settles, and the end moves the generation,
  so no guard can read the row from before the write and still settle.
  `DeleteSession` lowers authority the same way (a deleted row reads as
  `plan`), and its caller must mark it as a cold lowering; no daemon path
  deletes a session today. Limits: a cold lowering ends when its value is
  dropped, which also happens when the task that holds it is cancelled; a
  store write that never returns keeps its lowering in progress, and so no
  guarded check settles until it ends (fail closed: guarded inputs are
  refused after their reruns). A value that is leaked, never dropped, would
  keep the count up for the daemon's life. At most 65,535 cold lowerings can
  be in progress at once; one more is refused (`unavailable`) before
  anything changes. Retunes (a guarded settings edit, live or cold,
  and a queued delegate's plan) check their guard until settled too, right
  before they apply. A refused turn guard refuses
  the turn (and releases the claim), a refused rider only drops its block,
  and the refused blocks are removed with no await. From the compare to the
  dispatch there is no await, and `Actor::drive` polls the harness call
  before any event or flush. A guarded steer reruns its guard the same way.
  The window inside the harness adapter, between that dispatch and the
  adapter's final submission to its agent, is closed by the authority epoch
: the settled snapshot goes to the adapter as a
  `fleet_harness::AuthorityEpoch` (`Credentials::authority_epoch`), through
  `HarnessSession::start_turn_checked` and `steer_checked`. Each adapter
  checks it at the point where the input leaves for the agent, after its
  last await, with none between the check and the submission: it reserves
  the outbound room first, then checks and submits synchronously, and it
  answers the daemon only after that decision. Claude: the engine reserves
  room on its writer queue, then checks (after the busy check) and queues
  the line, and emits the turn's events after it. Codex: the handle
  reserves room on the connection's writer, then checks and sends
  `turn/start` under its state lock; a steer that waits in the actor for
  the Codex turn id carries its epoch and is checked in its own task when
  it would be sent. That task reserves the writer, then, under the state
  lock (as for `turn/start`) and with no await until the steer is sent: if the caller stopped waiting it sends nothing
  (the daemon may have queued the text as mail); if the epoch moved it
  refuses; else it tells the caller "accepted" and then sends `turn/steer`.
  The whole handle call takes at most `HANDLE_CALL_BUDGET` (5 s), under
  the daemon's 8 s `CALL_TIMEOUT` (budget plus a 3 s margin). At that
  deadline the handle closes the answer, so the task can no longer accept
  the steer, and reports a steer accepted just before as sent. A request
  whose wait is dropped is removed from the connection's pending table.
  The fake checks before it marks itself busy. A refusal,
  `HarnessError::AuthorityChanged`, means that nothing was sent: the actor
  undoes the dispatch state and runs the last checks again and dispatches
  again, within the same recheck budget, so an unrelated lowering only
  delays an input; when the budget runs out, the input is refused with
  `authority_unsettled`. A guarded steer reruns the same way, and its
  guard reruns and adapter refusals share one budget
  (`Credentials::settled_check_within`): at most `AUTHORITY_RECHECKS` (3)
  reruns, so at most 4 guard runs per steer.
  **The commit point is the adapter's outbound byte queue.** An input is
  committed when the adapter puts its bytes on the queue to its agent's
  writer: Claude's writer queue, or the Codex connection writer.
  ACP checks authority and cancellation before adding a new turn prompt to the writer queue.
  A successful enqueue confirms that the writer queue accepted the prompt.
  A timeout alone leaves queue acceptance unknown.
  For an ACP steer, Fleet reserves writer capacity, then rechecks authority,
  the caller's deadline and continued interest, and the steer reservation
  for the same open route and active turn. The turn must be free of
  cancellation and compaction, and the original prompt must still await a
  reply. Fleet performs these checks synchronously with enqueue. Enqueue
  commits the request to the writer queue. The matching peer receipt
  confirms acceptance into the turn.
  Writers never drop queued bytes. The residual:
  bytes queued before a lowering are still
  written when the writer is back-pressured (the agent does not read), so
  a floor lowered after the commit does not recall them. The epoch closes
  the window up to the commit only. A queued mail that is finally refused
  at delivery is logged on `fleet::audit`.
  A refused rider is removed and consumed, even if the surrounding turn fails;
  other input still runs.
  Dropped mail logs at `warn` on `fleet::audit`, without message text:
  mail outside its sender's reach logs sender, target and the floor and
  ceiling modes; mail refused at delivery logs sender, target and the
  refusal (no modes). Restart continuations are daemon automation, but any
  agent mail riding them still carries these guards.
- **Identity comes from the transport, never from model args**: Claude
  in-band SDK MCP is per-process; Codex dynamic tools are per-thread; HTTP MCP
  uses a per-session bearer token.
- **Broker** (in `fleet-daemon`): depth/fan-out/lifetime caps, run
  generations, stop-tree, idempotent completion notices. On child completion
  the parent gets a compact notice (pushed as a provenance=`agent` turn input
  when idle, or queued until its turn ends); the payload is pulled via
  `fleet_delegate_output`.
- **Endpoint routing.** A delegate inherits a compatible endpoint from a
  parent in its harness family, or uses its own harness default. An explicit
  native sign-in choice on any ancestor takes precedence for Antigravity
  descendants, regardless of the ancestor's harness. A legacy ancestor with
  no endpoint and no recorded choice also keeps Antigravity descendants native.
  The broker refuses an explicit `endpoint` request for such a delegate with
  `invalid_request`. It plans and validates effort for the native route and
  records the native choice when it creates the session. At driver open,
  Fleet checks lineage again for a delegate with a resolved proxy endpoint.
  It also checks a new delegate's explicit endpoint request when no endpoint
  resolves. Fleet orders these checks with endpoint choice commits. A delegate
  does not hold a daemon-wide starting slot while it waits for its tree's
  route permit. A stop cancels a new delegate's wait. Fleet checks for a stop
  again before driver open. ACP orders its first prompt publication with a
  broker stop, after attachment preparation and model confirmation. If the
  lineage requires native sign-in, Fleet records that choice for an accepted
  delegate and refuses any explicit endpoint request before driver open.
  The broker still refuses a conflicting request during planning without
  creating a row.
  When a queued delegate switches to native, Fleet drops the model and effort
  it inherited on the proxy route.
  It keeps explicit settings, including queued edits, and uses native defaults
  for omitted settings. It validates explicit effort on the native route.
  If a cold session already has a conflicting proxy route, Fleet refuses to
  reopen it. If the caller disconnects or the daemon shuts down while a cold
  reopen waits for the route permit, the error reports that nothing was sent.
  A scheduled send cut short this way by shutdown stays pending. A later ancestor
  opt-out does not move a live descendant: it keeps its route until it ends
  or the person stops it. Routing for other harnesses is unchanged.
- **Model and thinking effort.** `fleet_delegate` takes `model` and
  `reasoning_effort` (aliases `effort`, `thinking_effort`), and
  `fleet_delegate_message` takes both to change a delegate from its next run
  on. The effort goes through the same validation as `create_session` and
  `update_session_settings` (`SessionManager::validate_reasoning_effort`: the
  harness's fixed levels, else the chosen model's catalog `efforts`; see
  "Model and effort"), during planning, so a bad level answers
  `invalid_request` naming the accepted levels before any slot, worktree or
  session exists, and a message with a bad level sends and changes nothing.
  Inheritance mirrors the model's: an omitted effort is the parent's only when
  the delegate runs on the parent's family **and** agent **and** model
  (inherited or named identically); otherwise the model's default. An
  inherited level the delegate's catalog no longer accepts is dropped, not an
  error. For a message, the new values are written to the delegate's session
  row through `update_session_settings` before the message is accepted, so
  `settle_settings` applies them before the turn that follows (the one it
  starts, or the next after the run in progress; a steer never changes the
  run in progress); a delegate still queued for its first slot has no session
  yet, so its queued launch plan is changed instead. If another edit changed
  the plan during validation, the tool returns a retryable `conflict` and
  applies neither the settings nor the message. If a capacity limit refuses
  a message after its settings were applied, the settings stay changed. The
  `fleet_delegate` reply reports the created session's effective `model` and
  `reasoning_effort` once it starts (absent = the agent's default). A `queued`
  or `starting` reply marks settings from the launch plan with
  `settings_provisional: true`; a `running` reply omits that flag.
  `fleet_delegates` rows and `fleet_delegate_output` mark model and effort
  `settings_provisional: true` while the session row is `Starting`. After it
  opens, they report the effective session settings.
- Approvals: one policy engine consulted for every depth. A delegate's
  `permission_mode` can only narrow the parent's, and nothing a delegate can
  do widens it: `fleet_send_message` is refused when the recipient's
  `permission_mode` ranks above the sender's (a message makes the recipient
  act on its own authority, so a narrowed child could otherwise steer its
  `full_access` parent). Fleet checks a new delegate child's sender authority
  at admission and dispatch. For a peer wake or a guarded reopen of an existing
  session, Fleet rechecks sender authority before opening the driver. Fleet also
  checks sender authority at dispatch on those paths. A peer message wakes an
  eligible parked top-level session by default. With `wake: false`, or when the
  recipient is a parked delegate, the tool holds the message for the
  recipient’s next turn. If a wake is in progress and the recipient still
  shows as parked, the tool holds the message and gives the reason in `note`.
  If the recipient shows as starting, the tool can return `queued` without a
  `note`. For a definite unsent refusal unrelated to policy, the tool can
  hold the message for an eligible parked recipient.
  The `note` gives the error code. The tool returns an error and holds
  nothing if the recipient is stopped, failed, or removed, if authority or
  launch policy blocks the request, or if the outcome is unknown. Each
  sender may send a burst of `send_message_burst` (10) messages and then one per
  `send_message_interval` (3 s; see "Limits"). There is no per-recipient wake
  rate: each wake by `fleet_send_message` is a cold start, bounded by the
  per-sender rate limit and by live-session admission. A named worktree for a
  delegate must be the parent's own or one fleet created (never a checkout the
  user attached from their own repository) and caps the delegate at `ask` when
  it differs from the parent's (`new` is a fresh checkout nobody else uses, so
  it does not).
- **Deep nesting** (Canopy parity and beyond): any delegate may itself
  delegate, on any harness, to a configurable depth (default 10, hard
  ceiling 32; Canopy: 1–10). Guardrails that keep deep trees bounded:
  per-root-tree concurrency limit (default 64, 1 to 1024; see "Limits"
  below) with **queued
  admission** — over-limit spawns wait in a per-tree FIFO and start when a
  slot frees (`if_busy: "reject"` opts into fail-fast) — then a place in the
  daemon's queue for live sessions when every one is in use (never a failure;
  see "Slots"); a per-tree lifetime cap on delegations created
  (default 4,096). **Stopping is per-session by default**: stopping (or
  interrupting, or parking) a parent never stops its children — they keep
  running, and their completion notices are recorded on the delegation and
  delivered when the parent next runs (or shown in interfaces). Stopping a
  whole subtree is a separate, explicit action: `StopSession { id, scope:
  Session | Tree }` (default `Session`) and the agent tool
  `fleet_delegate_stop { delegate, scope }`; a tree stop walks the subtree
  O(subtree) via the parent index and descendants settle `ancestor_stopped`.
  Spawns that are still waiting for the daemon's session admission are
  cancelled by the same stop (they have no session row for the walk to find),
  and a child is never created under a parent that was stopped while the child
  waited. `fleet_delegate_stop` cancels such a spawn the same way (it settles
  `stopped_by_parent`), and any stop of a parked delegate whose resume waits
  for a live session abandons that wait (`Env::cancel_queued_open`) instead of
  finding the session "starting". The same `scope` applies to interrupt. Completion
  notices travel one level up (each parent hears only from its direct
  children), so fan-in is bounded per node; identity, depth and root come
  from the transport, never from tool arguments; the tree is acyclic by
  construction (a child is always a new session).
- **Broker semantics** (`fleet-daemon::broker`, slice 5.1):
  - *Logical running.* A delegate that started delegates of its own is still
    `running` (phase `idle`) when its turn ends; each completion notice wakes
    it (a `DelegateNotice` turn), and only when it has no active delegates
    and nothing pending does its generation settle and its own parent hear
    about it. That is what makes notices travel exactly one level per hop.
    A completed turn with live harness background tasks also keeps its generation
    `running` (phase `idle`): no finished notice is sent, and it still counts in
    its parent's "delegates still running" footer. Clearing the task set alone
    does not settle the run: the harness may be about to start its follow-up
    turn, whose end settles it only when no background work or delegates remain.
    The deadline for each idle wait for a background follow-up is one hour.
    An owned follow-up cancels the timer. A native turn can delay expiry.
    The session actor keeps a delegate awaiting this follow-up non-parkable
    even after its live task set clears, so eviction cannot lose the wake-up.
    This guard is set at turn end before broker processing and released by
    the next turn start or session close; the row still reports only live tasks.
    Expiry stops the session and fails the generation with
    `background_wait_timeout`, through the same exactly-once settlement path.
    After the one-hour deadline, a confirmed timeout replaces an uncommitted
    saved success. It does not replace a committed result, an owned follow-up
    that won, or a Stop that won.
    A committed live expiry or a settled timeout with a matching close receipt
    prevents resume, send, and parent follow-up. The request tells the caller to
    start a new delegate. If the check fails, the request tells the caller to retry.
    A proof refusal does not change the interruption record. If the proof check
    refuses a person send, the send does not wait for wake restoration.
    Timers are cancelled on settlement and reject stale generation/wait epochs.
    The periodic idle scan protects up to eight timed waits across the daemon.
    The protection applies only to the exact wait and its live session actor.
    The expiry attempt uses the original one-hour deadline.
    The protection does not apply to capacity eviction or explicit Park.
    A person send without steering returns `Conflict` while a protected delegate
    runs a native turn.
    Stopping the delegate can end it sooner; interrupt still applies to a running
    follow-up turn. Only Claude currently reports background tasks (§7); Codex
    and ACP keep their existing turn-end behavior.
    The broker keeps a live top-level tab available while it has active
    delegates or a completion notice still needs its own turn. An explicit
    `ParkSession` still works. Reports held for the person's next turn do not
    pin it (see "Missed delegate reports"). A **delegate** waiting only on
    delegates is not pinned at all: it is an idle session like any other, evicted
    (LRU) or idle-parked when the daemon needs room, and a notice for a parked
    delegate **resumes** it (a `DelegateNotice` turn; retried with a backoff
    while the daemon is full, and the delegation fails `resume_failed` if it
    never can, so the parent hears instead of waiting forever). This is what
    lets a deep or wide tree run in a small `max_live_sessions`: a tree pins its
    root and the (at most `max_tree_concurrency`) turns it is running, not one
    session per waiting parent. A delegate holding its own background tasks
    still cannot be parked or evicted (§7); the background timeout bounds that hold.
  - *Retry wait.* The daemon can retry a delegate turn after a short wait if a
    retryable failure includes a provider retry hint. It allows up to five
    retries. A new turn from the person in the delegate session ends the wait.
    The wait holds no tree slot.

    Automatic delegate retries are off by default. To enable them, set `[daemon].delegate_retries` to `true`. Fleet tracks the known limits of automatic delegate retries as follow-up work.

    When the option is off, the daemon reports the failure without a retry.
    Stopping only the parent ends its delegates' pending retry waits. Other
    delegate work continues. Reopening the parent does not restore a cancelled
    retry. If the daemon cannot tell whether a competing turn started, it keeps
    that turn's owner and slot.
    While a delegate waits to retry a failed turn, Fleet refuses new parent
    follow-ups before queueing them. The parent can send a follow-up again after
    the wait ends. If an accepted follow-up is still pending when the wait
    begins, Fleet records the existing failure notice in the parent's transcript.
  - *Slots.* A slot is held from admission until the delegate's turn ends.
    Spawns, follow-ups to idle delegates, and the notice turns of delegate
    parents all take one, in the tree's single FIFO queue; the freed slot goes
    to the head of the queue. Sessions started by humans or peers are not
    metered. A delegate has at most one job in the queue: a follow-up that
    arrives while its follow-up or notice turn is queued is merged into it, and
    one that finds the delegate running already is held for the end of that run
    (a conflict starting a turn never fails the delegate).
  - *The daemon's queue for live sessions.* A turn that needs a session that
    is not live (a spawn's first, a follow-up or notice turn of a parked
    delegate) also needs one of the daemon's `max_live_sessions`. When none is
    free and no idle session can be parked, it **waits queued** for one,
    holding its tree slot, for as long as it takes: the record reads `queued`
    (status `queued` for a run that has not started, phase `queued` for a
    delegate's later turn) with `waiting_on: live_sessions`, the tool answers
    at once with `waiting_on: max_live_sessions`, `queue_position` and the
    `limit`, and nothing fails for want of room (it used to fail
    `capacity_exceeded` after a ten-minute wait). It leaves the queue when it
    is admitted (an idle session is parked for it, a session ends, or the limit
    is raised), cancelled (`fleet_delegate_stop`, a tree stop, any stop of a
    parked delegate; a park of it is refused and leaves it in line) or when
    the daemon shuts down (the next start settles it
    `stopped` / `daemon_restarted`, exactly like work in a tree's queue; it is
    not persisted as queued work). A message to a delegate in this wait is held
    behind the turn it is about to start.
    - *A delegate stopped while a message to it is under way.* A delegate's
      stop (or failure) is recorded in the broker when the session announces
      it (`Inner::left`, under the broker's lock, before anything can reopen
      it); any reopen clears the record (`hold_undelivered`, which a person's
      message, `resume_session` and a tree resume's parked rows all run), and
      it lapses after two minutes. A `fleet_delegate_message` that read the
      delegate as parked before the stop is refused if the record is there
      when it takes the lock; otherwise its new run exists before the end is
      handled, and the end settles it. A run whose turn finds its session
      being reopened by a person (its row may read `stopped` until the
      harness is up) waits for that reopen and then starts its turn on the
      reopened session. A run whose turn finds its session ended settles from
      the record (read, not taken: a second message racing the same stop is
      still refused); without one it waits for the end's own event while the
      session still holds its index slot, and settles `stopped` once it does
      not (the record lapsed).
    - *Order and fairness.* Delegates are granted live sessions FIFO by the
      time they entered the queue, across every tree. That cannot starve a
      tree: a tree enters this queue only with work that holds one of its slots,
      so it has at most `max_tree_concurrency` places in it, everything ahead of
      a waiter is finite, and each grant takes the head. Round-robin per tree
      would add per-tree bookkeeping for no guarantee FIFO lacks at these
      bounds.
    - *People first.* Starts a person or a client asked for (a new tab, a
      message to a parked session, a resume; anything without the broker's
      queue mark, `RequestCtx::queue`) are granted before any queued delegate,
      oldest first, and keep their request's deadline, both for a live
      session and for one of the `max_starting` slots that opening it takes
      next. A person's start waits for a session to free (a turn to end, an
      idle one to park) and for an opening slot, but never behind queued
      delegates. Delegates cannot be starved by this in practice: people's
      starts arrive at human pace and each has a deadline.
    - *Pinned tabs.* A person's tab is kept live while it waits for its
      delegates. When such idle tabs hold every live session and nothing else
      will free one (see SessionManager, §7, for exactly when), they would
      wait for ever for delegates that wait for them (with a failure after ten
      minutes, the old wait at least released them). After a second of that,
      the reclaimer parks one such tab, preferring the one its person was at
      least recently; its reports are held for its person's next turn, exactly as
      for a tab parked any other way. The trade-off: that tab no longer
      continues by itself when its delegates report, and its person's next
      message must reopen it, ahead of every queued delegate but behind the
      turns running. If those are delegates in the middle of long turns, the
      message can wait out its request deadline (30 s by default) and is
      refused with `ResourceExhausted` naming what holds the sessions (how
      many run a turn, how many are idle but kept) and what frees one; it is
      not sent, and the person retries or raises `max_live_sessions`. A
      daemon whose live sessions are all running turns holds queued
      delegates until a turn ends or a person raises `max_live_sessions`;
      the queue makes that visible.
    - *Cost.* Grants are O(log n) (two `BTreeMap`s by ticket); waiters do not
      scan for victims (one reclaimer does, O(live) per eviction as before);
      the record changes twice per wait. A place in line is counted when a
      tool asks, up to 1,000 places (`queue_position_over: 1000` beyond); the
      broker keeps the waiting delegations in a sorted index, so
      `list_queued_delegations` costs O(log n + page) per page.

    Queued prompts and messages (spawns,
    follow-ups, follow-ups held behind a run, agent mail) are bounded
    daemon-wide by `max_queued_bytes` (64 MiB, see "Limits"); work beyond it is
    refused with a retryable `capacity_exceeded`. That bound and the tree's
    `max_tree_queue` stay refusal points on purpose: they bound the memory a
    flood of accepted work can hold, which waiting longer cannot.
  - *Notices* are batched `Limits.notice_quiet` (750 ms) after the latest,
    `notice_cap` (2.5 s) after the first. Idle parent: a turn with
    `Provenance::DelegateNotice{child}`; busy: normally delivered when its turn ends,
    except while the turn sits in its harness's **native wait** for its own
    sub-agents (`NATIVE_WAIT_TOOL`, Codex's `collab_wait`, which no fleet
    notice ends, so that turn end never comes): then the notice is steered
    into the running turn (headed `[delegate update]`, not as the person:
    their open questions and plan stay open). A harness only queues a steer,
    so it is marked delivered when the turn echoes it as a user message
    (`SessionHooks::user_echoed`, matched to the steer by its text; Codex
    echoes once the agent reads it). Each steer names the turn it goes into
    (the actor refuses it if another runs), and that turn's end hands back
    whatever it never echoed; a refused steer asks
    for delivery again, so either way a notice turn delivers it. The actor tracks
    the wait from the running turn's tool items (`Live::native_wait`) and
    calls `SessionHooks::native_wait_started` when one begins, so a notice
    already due is steered then;
    **parked top-level session: held** (never resumed for a notice) and
    prepended to the next turn a person starts (marked `[delegate update]`,
    in the same turn, claimed atomically so a notice-only turn and the
    person's turn cannot both take them; an agent's message to it does not
    take them); parked delegate: resumed (above); stopped, failed or hidden:
    undeliverable, the record stays `notified: false` until the session is
    resumed (see "Missed delegate reports"). Held notices survive a restart (`delegations.notified`;
    recovery pages through all of them).
  - *Completion notice wake model.* Applies at every depth.
    The batching-timer deadline race and durable claims are handled by the durable-notice change.
    - **Wake.** A due batch starts an idle parent or reopens a parked
      delegate through normal admission. A native wait is steered at once.
      For ordinary busy Codex, the same wake owns a fallback 30 s past the
      oldest eligible report's original batch deadline. Each report gets
      its fallback deadline when it becomes eligible; later reports and
      limit changes cannot postpone it. Before sending, recheck the life,
      receiving generation, target turn and hold state. If the turn ends
      first, use ordinary delivery.
    - **Steer.** Send only broker-generated completion status and report
      references, never the child's text. Scope the steer to that turn; it
      cannot change permissions or plans, or interrupt a tool. Event-gated
      test: `busy_codex_notice_while_fleet_tool_call_is_in_flight`.
    - **Acceptance.** Per the durable-notice change, ordinary notices count at durable
      turn-input acceptance. A steer counts only on an echo matched by life,
      turn and a one-use steer ID; RPC success is not an echo. Apply
      the durable-notice change's finite echo deadline and fence. A timeout is not a
      refusal: fence that turn against resend and keep the reports
      pending until acceptance or non-delivery is confirmed. A confirmed
      refusal can get one bounded retry if no lifecycle wake is available.
      Acknowledge only exact report IDs, never
      through the child-only mark. Test: `late_steer_echo_after_turn_end_or_reopen`.
      The wake, steer and these acceptance guarantees ship only after the
      durable-notice cutover.
    - **Pre-cutover overdue diagnostic.** Expose a separate field on the
      receiving delegate's row in `fleet_delegates` and `fleet session
      delegates`, under the existing list permissions. Recompute it on read
      for the active receiving life and generation; do not persist it. The
      broker observes each owed report by child and report generation from
      enqueue through an in-flight send. A child follow-up does not hide its
      earlier report. A live batch uses the earlier of its quiet deadline
      and its first report time plus the current cap, even during a send.
      If delivery drops a batch as undeliverable, keep its report keys and
      timing as diagnostic watches for that receiving life only. On reopen
      (including from parked), retire the old watches before rebuilding the
      diagnostic from durable unread results. Restart also rebuilds from
      unread results. If the original deadline is unavailable, use the
      result time plus the current cap. The diagnostic never adds work to
      delivery. Five minutes past the deadline, it points to
      `fleet_delegate_output`. Expiry does not change status, settle a run,
      cancel a ticket, release a slot, or acknowledge a report. Durable
      recovery of an older generation's owed status still depends on the
      durable-notice cutover.

      A report ID is the child session ID plus its report generation. The
      receiving generation is the receiver's run number, not the child's.

      | Evidence source | Key for this receiver | Life fence | What clears it | Lookup failure |
      | --- | --- | --- | --- | --- |
      | In-memory batch | Receiving life, receiving generation, report ID | Count only for the active receiving life and generation. | A claim transfers evidence to the in-flight send. Acceptance or life retirement clears it; a reopen cannot reuse an old-life watch. | No store lookup is needed. Keep the page and this evidence if the store lookup fails. |
      | In-flight send, including a claim made when preparing a regular turn or a steer awaiting echo | Receiving life, receiving generation, report ID | Count only while the claim belongs to the active receiving life and generation. | Turn-input acceptance clears the report. A matching steer echo clears it before the store mark; an unconfirmed steer is not acceptance. If undo, cancellation, refusal, or a turn end without an echo restores the report, move its evidence back to the queue without resetting its age. Life retirement or reopen invalidates the old claim's evidence. | No store lookup is needed. Keep the page and this evidence if the store lookup fails. |
      | Store unread row for a dropped watch or recovery | Receiving life, receiving generation, exact report ID | Require the same unread report generation in the store. Recheck the receiving life and generation after the read, and require that the exact watch is still current at projection. A recovery read that began before acceptance cannot restore the accepted report, even in the same life. | A notified row no longer counts. Broker acceptance clears the watch even if the row is still unread. Life retirement or reopen clears old watches; reopen reads unread results afresh. | Mark only this evidence unavailable for the read. Do not fail the list, clear a watch, or suppress live evidence. |

      Event-gated tests cover acceptance while the store row is still
      unread, undo of a regular turn claim, and turn end without a steer
      echo.
  - *Reasons.* A stop by the parent's tool settles `stopped_by_parent`;
    descendants of a tree stop `ancestor_stopped`; a client's plain stop
    `stopped`; an interrupted turn `interrupted`; work left running by a
    previous daemon, or a delegate cut off by the shutdown, `daemon_restarted`
    (status `stopped` for interrupted turns); a child that could not
    start `launch_failed: …`. The stopper's own parent is not sent a notice,
    unless it is a delegate waiting for its delegates (its turn over) and this
    was its last one: nothing else would ever wake it to end its run, so it
    gets that notice turn like any other. A tree stop's settlement
    (`ancestor_stopped`) stays silent: that parent is going away too.
  - *What is left.* Every notice (a turn of its own or a `[delegate update]`
    lead) ends with how many of the recipient's delegates are still running
    or queued (`(2 of your delegates are still running; …)`, or `(none of your
    delegates is still running)`). The count is read with the batch it ends:
    a delegate that settles while the notice is sent is still counted. A zero
    count describes active work, not reports outside the batch.
  - *Daemon restarts.* A shutdown parks the delegate (resumable) and leaves its
    delegation `running`. Recovery reports an interrupted turn as `stopped`
    with reason `daemon_restarted` and `notified: false`. A crash uses the same
    recovery. The parent's next turn is prefixed with a notice that says so
    ("The daemon restarted; N delegates were interrupted before they
    finished", or "N delegates reported (K interrupted because the daemon
    restarted)" when mixed) and that the delegate's session is kept: a
    `fleet_delegate_message` starts its next generation on the same
    conversation. A delegate that had to be stopped at shutdown (it could not
    resume) settles with the same reason. Before it closes the store, shutdown
    drains queued session hooks and commits their settlements. When recovery
    settles a retry wait, it reports `failed` with reason `daemon_restarted`.
  - *Slot reservation identity.* A reservation ID names one grant of an
    existing tree slot. It does not name a child, generation, or turn.

    **Grant lifecycle**

    | Stage | Rule | What stays the same |
    | --- | --- | --- |
    | Issued | Only one broker can hold the grant issuer for a database. There is no public issuer constructor. Read-only and ordinary store opens still work. Edit broker-owned data directly or replace the database only while offline. | At admission the broker assigns a random ID. Caps and queue order do not change. |
    | Bound | The grant binds the child, parent, root, and generation. The broker carries proof with the admitted job, and the store checks all four fields at start. | Legacy delivery does not write delivery records. |
    | Consumed | The start commit consumes the grant exactly once. The store records consumption durably even if the child is deleted and the same session ID is restored. It retains only the consumed ID, not deleted-child data. A read-only replay does not consume a grant again. | Settlement retains the start ID. Older and imported records can omit it. Restart does not restore occupied slots from these IDs. |
    | Released | The broker revokes an unused grant at the existing release point. If commit holds the grant, release waits for that commit. A release that wins before commit prevents the start. | Slot counts and the legacy release path do not change. |

  - *Delivery records (store only).* Migration 0021 adds a record per child
    generation. The store commits the settlement and its report in one
    write. Acceptance records the parent turn or steer, the input, and the
    exact report IDs in one write. A retry with the same operation ID reads
    the same receipt. The generation query shows the current acceptance
    mark. Reports for a hidden parent stay unread until it is visible again.
    Deleting the parent removes its inputs, reports and delivery marks in
    the same transaction and keeps child settlements. The broker still uses
    legacy delivery and does not call these operations.

    **Child ownership.** The store-writer guard is the only path to mutate
    child-owned delivery data. It checks every named child in the write
    transaction before proof insertion, proof-triggered snapshot refresh,
    `ImportLegacy`, activation reconciliation, repair, start, settlement,
    `Quarantine`, a settlement projection, or fresh acceptance marks. An acceptance with any missing
    child refuses the whole write, including its input and other marks.
    The only cleanup bypass is migration 0021's
    `broker_delivery_session_deleted` trigger: session deletion removes the
    child's generations, reports, marks and proof atomically. An identical
    retry of a committed acceptance reads its original receipt without a
    write, even after a child is deleted; different input under the same
    operation ID is refused.

    **Legacy import.** Under exclusive store ownership, fence legacy dispatch,
    drain its accepted writes and bar older writers with a cutover schema
    version. The store goes from inactive to importing under one import ID.
    Only the current import writer may finish legacy settlements or submit
    proof. Activation seals those writes in writer order, reconciles the final
    snapshot in the marker transaction, and makes the new sender authoritative.
    Before the marker neither sender can dispatch; after it the import writer
    cannot change the legacy snapshot. Ordinary `UpsertDelegation` cannot
    write a terminal result after activation. `ProjectSettlement` can update
    the legacy view from a matching committed settlement receipt; it cannot
    change the report, receipt, or acceptance. The additive schema alone
    enables none of this in the broker.

    **Broker cutover.** Run the switch on `fleetd` startup, before publishing
    routes or starting broker recovery, scheduled sends, or restart
    continuations. The activation marker is the only ownership transition.
    `fleet_delegates` with `status: "delivery"` and `fleet session delegates
    <session> --delivery` page the same outcomes by child and generation.
    The MCP tool is scoped to the caller's tree. The CLI view is for the owner.
    Reading an outcome does not accept its report or arm a wake.

    | Step | Rule | Restart or crash |
    | --- | --- | --- |
    | Fence | Take the exclusive daemon instance lock before opening the store. The old daemon must drain its writer on shutdown or be gone with only committed transactions surviving. Verify that legacy dispatch is fenced; refuse if that cannot be established within the startup budget. Commit the next schema version to bar older writers, then persist `BeginImport` with one import ID. Neither step authorizes sends. | If the schema transaction did not commit, retry it. If the schema is fenced but import has not begun, begin it. Otherwise reuse the committed import ID. |
    | Import in-flight delegates | Page the stable snapshot under the import ID. In the activation transaction persist one cutover disposition per retired `(parent, child, generation)`: name the interrupted generation and say `delivery_unknown` if unproven. Expose that disposition in delegation inspection to the parent and the owner. Remove the retired generation from active queries and reconcile the parent's wait; apply that reconciliation only to the current parent life and run. The disposition is not a completion notice. Do not restart the legacy turn or say all reports arrived while an outcome is unknown. | Resume the idempotent import if interrupted. After activation, rebuild the disposition and wait view from the same committed keys; do not emit a second outcome. |
    | Import queued resumes | Queue tickets, reservations and prompts do not survive. Keep the record as pending admission but show it as **requires a new request**, not active or queued. It has no delivery generation or parent wait. Keep older results separate by generation. A fresh request can admit work on an existing child; without a session, the person can submit a new spawn. | Do not rebuild or dispatch the old queue. |
    | Import held reports | Import **zero runnable legacy reports**. Cutover does not attest settlements or record proof; a legacy row never creates proof, including during late repair. Imported results and repaired legacy snapshots are inspection only. Keep the store's pending-proof, mismatch and orphan refusals. | Neither sender runs while importing. Do not replay a legacy send of unknown outcome afterward. |
    | Activate and serve | After the scan, `Activate` reconciles the final snapshot and commits the **one-way** marker in the writer transaction. Only then may the new broker own delivery. Commit `StartReserved` with the admitted job's grant before its first dispatch. A continuation of the same active generation claims its live reservation in the writer without replacing the recorded start. Publish a report and reconcile its wake only from the committed `Settle` receipt; `ProjectSettlement` updates the legacy view in a later transaction. The sole wake claims committed unread IDs. Actor acceptance marks those IDs durably. A native-wait steer counts only on a committed echo matched by life, turn and steer ID; neither RPC success nor timeout alone resolves the claim. | If the marker reply is lost, read the committed state. `Importing` resumes the scan; `Active` never reopens it. Complete new-path recovery before serving. |
    | Wake and repair | On first activation, page committed unread IDs and reconcile one wake per eligible parent life under the broker lock. Hidden or person-held reports remain held. Resume durable `repair_pending` entries by exact generation with a bounded recovery budget. After repair commits, reconcile from committed unread IDs without making the imported result runnable. Exclude accepted and fenced IDs from wake candidates. | Repeat the unread scan after restart, including after a repair commit that preceded wake registration. Resume only pending repairs; do not recreate accepted results. |
    | Steer recovery | Before a native-wait or busy-Codex steer, commit a fence with operation, parent life, turn, one-use steer ID and exact report IDs. An acceptance receipt keeps them on the original turn. For native wait, non-delivery requires the actor or adapter to record durably that this exact steer never crossed submission. For busy Codex, require a durable record that the exact command never reached the transport. Once submitted, an absent echo is unresolved unless the adapter guarantees it was never enqueued. Timeout, turn end or daemon death alone is no such guarantee. Show the exact IDs to parent and owner in `fleet_delegates` or `fleet session delegates` as **delivery unresolved; not retried**. | Resolve the durable fence before seeding a wake. If the verdict is unresolved, keep those IDs fenced without blocking other reports. |
    | Unresolved wait | Unresolved IDs are not pending work for a wait and are not acknowledged. The broker collects the IDs of every unresolved batch for the generation. Turn-end reconciliation fails the wait visibly with `resume_failed`. If that turn stays live after the bounded recovery window, the actor closes only the exact matching turn; only a matching confirmed turn end or confirmed exit can return its reservation. Do not discard the IDs, claim that all reports arrived, or block unrelated reports. | Bind each steer to the owner generation at reservation. Recover an interrupted wait with the exact unresolved IDs from that generation as `resume_failed`, without reopening the wait or resending the reports. |
    | Restart after activation | Settle interrupted new-schema active generations with bounded `daemon_restarted` recovery where needed. Repair an incomplete projection from its receipt. Use the durable verdict and wake rules above before serving. | Repeat recovery by generation and operation ID. In-memory claims, timers and reservations were volatile; durable submission fences survive. |
    | Rollback | Before the schema fence commits there is no persistent cutover to undo. After it commits, recover forward only: no downgrade, marker reset, or fallback to legacy delivery, even if delegation is disabled. | Retry with a compatible daemon from the persisted phase. |
    | Refusal | Bound fence, page, writer and verdict waits. An import or activation refusal stops startup before readiness. Report the phase, safe reason, and available import-class counts to the owner through the startup error and logs, without report text. Do not discard unknown rows or treat a failed read as empty. If a generation cannot settle, record `storage_error` separately from its settlement or quarantine. Expose the exact generation in delivery inspection, exclude it from active queries and waits, and let unrelated trees proceed. | Retry the same durable phase after the owner resolves a startup refusal. A committed storage outcome suppresses further automatic settlement of that generation. If storage refuses even the outcome, log the exact generation and continue the bounded per-generation scan. |
    | Crash test plan | `steer_submission_crash_before_echo_commit`: gate both native-wait and busy-Codex steers after submission and before the echo commits. Restart on the same store. Assert that only the exact unresolved IDs stay fenced and visible, with no retry. | Also gate the durable verdict edges: a committed echo keeps its original turn; proven non-delivery allows exactly one eligible wake. Use commit and submission events, not sleeps. |

    **Settlement and wake ownership.** Match the session life, run identity
    token and generation before transferring ownership under the broker lock.
    For a parent turn, also match the turn ID. Commit the selected settlement
    by operation ID outside the lock. Publish its unread report before clearing
    the parent's last-child wait. No competing event can replace that outcome.

    The store projects acceptance to `delegations.notified` only when the
    projected record names the exact accepted generation. Settlement and
    acceptance can both offer the same terminal projection after commit.
    The bus never announces the same terminal notified `DelegationUpserted`
    twice while the generation is current in a live daemon. Under the
    journal lock it checks and records the announcement before appending
    the event. This costs at most one small in-memory entry per child that
    has a notified terminal event. A newer generation clears or replaces
    the mark. Session deletion does not clear it; otherwise the mark stays
    for the life of the daemon. New children get new UUIDs, so a retained
    mark cannot hide a new child's event. Reclaiming marks without involving
    the store writer is an open follow-up. This does not change when
    the broker acknowledges a settlement, arms a notice, or accepts a report.

    Zero-event and ordering cases, including a stale generation after a
    newer one, lost events, retry bounds, and per-row batch reads, are
    tracked as an open follow-up. Startup projection replay
    (`crates/fleet-store/src/broker_delivery/cutover/recovery.rs:884`) and
    acceptance of a superseded report are outside this live event rule.
    After a restart the GUI re-lists and applies the snapshot before buffered
    events (`crates/fleet-gui/src/bridge/live.rs:192`,
    `crates/fleet-gui/src/bridge/live.rs:236`,
    `crates/fleet-gui/src/bridge/live.rs:675`); reconnect to the same live daemon
    can replay from the cursor (`crates/fleet-client/src/resumable.rs:37`).
    CLI watch (which tells the person to re-list) and the delegation benchmark
    (which runs for one daemon life) are best-effort live views.

    Work that finishes before its first dispatch closes only its current
    pending admission. With a child session, the terminal generation commits
    with its report decision. Without a child session, the exact pending
    launch closes with a durable verdict, not a delivery generation.
    Recovery pages these pending records as well as active generations, but
    does not revive work retired at activation. A parked parent's first
    personal turn gives the unread scan an initial budget before preparing
    its input. The scan keeps any remaining pages held for a later turn.

    | Event | Owner and required result |
    | --- | --- |
    | End arrives from an earlier life or another generation | The matching run's End handler owns settlement. Ignore and log the stale event once; it cannot change the current run or return its reservation. |
    | End arrives after its run was removed and replaced at the same generation | The broker allocates run identity tokens independently of the `Run` entry, so removal cannot reset or reuse a token for that session. Hold an End across removal and replacement in the test. Only an event with the replacement's token can settle it or return its reservation. |
    | Stopped run reopens to Parked | The row-only reopen takes ownership of the recorded End under the old life before it clears the end marker. It commits the stopped outcome, publishes the report and returns the old reservation before exposing Parked. |
    | Idle park follows a completed turn | Parking returns the live-session permit. The matching turn end retains settlement ownership and returns its tree reservation; an idle park does not claim that outcome. The completion report becomes visible after the settlement commits. |
    | Stopped run reopens live, with or without a first turn | After the harness opens and the reopen is authorized, the live reopen takes the same ownership before publishing the actor or submitting its first turn. It waits for the stopped run's receipt even if the new life never submits a turn. |
    | Reopen fails | Preparing held reports does not clear a stopped run's End. If the harness fails to open, the matching End or `RunEnded` retains ownership. If reopen already took ownership, that operation still completes. Publish one parent report and return only the old reservation. |
    | Follow-up races a row-only reopen | The stopped run's owner keeps its recorded result. Keep an accepted follow-up separate until settlement hands it to admission for a new generation. If the old run has already retired, build the next generation from the committed settlement, not from the snapshot read before reopen. |
    | `RunEnded` arrives after an end marker clears while an opening slot exists | The follow-up carries the stopped-row snapshot to look up matching durable evidence. Neither a stopped row nor an opening slot proves that the old turn ended. |
    | A reopen crosses a follow-up's stopped-row read or settlement decision | Every live or row-only reopen advances the stored revision, even if it fails. Retry a changed revision only for the same attempt; do not settle from the stale read. |
    | Follow-up retries after a conflict | Use one deadline through every pre-acceptance retry. After acceptance commits, the adapter's actual outcome governs the turn. |
    | Report acceptance or submission arrives after reservation replacement | The writer orders acceptance against replacement. A replacement that wins refuses the old acceptance; acceptance that wins keeps the original turn owner until its outcome is known. |
    | Accepted follow-up meets Busy during settlement | Hold the follow-up without giving it ownership of the busy turn. The matching end or settlement completion admits the held request once. |
    | Follow-up's run settles or is replaced during the Busy conflict read | A stale attempt cannot hold, retry or dispatch. Gate the read, settle the run, reopen and confirm neither retry nor send. |
    | Report extends a batch while its old timer fires | The batch timer owns the wake through the atomic deadline check and claim. If it observes a later deadline, the same timer waits for it; there is no wake gap or second claimant. |
    | Settlement write fails or commits late | The exact operation retains ownership while its verdict is unknown. Only a committed receipt publishes the report or returns its charge. On budget exhaustion, retain the owed report and expose `storage_error`; reconcile the parent's wait to a visible failure if the report remains unavailable. A late receipt reconciles the exact unread ID with bounded backoff, checking the current batch life and acceptance revision. |
    | One report commits while another settlement is in flight | The acceptance owner selects committed unread IDs independently. A live or reopening turn can accept one without waiting for the other. Each settlement still owns its own receipt. |
    | Stopped parent has only held reports | The store retains the unread IDs; no timer owns them. The reopen scan advances only after applying each unread page. After the initial wait budget it continues in the same batch life, keeping those reports held and skipping IDs already claimed or accepted. A replacement reopen owns a fresh scan. Startup pages all eligible unread IDs before arming the live parent's wake. |
    | Confirmed turn end during report-wait close | The matching end owns settlement as `resume_failed` with the unresolved IDs and returns only its own reservation. An unconfirmed exit cleans up its actor, not its run, and leaves the matching end eligible to settle. A local end or timeout is not release proof. |
    | Turn rolls back before acceptance | The claim owner restores the exact unread IDs and reconciles eligibility under the same lock. An eligible batch leaves with one wake owner. |
    | Idle notice acceptance or steer is definitely rejected before submission | The notice owner keeps the exact unread IDs and arms one batch-life timer. The timer checks a bounded retry deadline and claims delivery under the broker lock. A steer without proof of non-submission remains fenced instead. |
    | Adapter refuses a committed turn input | The actor may retry a proven refusal once, with the same input and turn ID and with authority rechecked. The actor owns the reservation throughout. Exhaustion ends the original turn visibly as failed; that matching end returns the reservation. The handoff context stays owed on a definitely unsent turn. The actor clears the sent marker only after a durable write, or keeps refusal evidence if that write fails. An ambiguous dispatch is never retried and is not proof that the reservation can be returned. The report IDs stay accepted on the original turn in every case. |
    | Notice has overflow or reports outside its batch | The store is the inspection owner. The delivery view pages one row per exact child and generation, including unread and accepted reports that were omitted from text. Inspection neither accepts reports nor arms a wake. The footer counts active delegates only. `cutover_inspects_exact_overflow_generations_across_split_batches` checks cursor order, retained history, the footer, and a later turn accepting the report outside the first batch. |
    | Batch retires | The broker removes the batch's wake ownership under the lock and cancels or reuses its sleeper. A retired timer cannot send or stay asleep to its old deadline. |

    **Turn ownership at the writer (design rev 2).** SQLite is the only
    authority for reservation ownership. Broker locks still order the queue
    and notice claims, but cannot authorize a store write or transport send
    across an await. The following design does not change legacy import or
    authorize any legacy send.

    Add the owner tables in unshipped migration `0028_broker_cutover`, after
    the shipped fork and checkpoint migrations through `0027_fork_inputs`.
    Keep the original `broker_delivery_generations.reservation_id` and
    consumed-grant rows as admission history, not current ownership.

    - `broker_delivery_turn_owners`: `session_id` (primary key and session
      foreign key with delete cascade), `session_incarnation`, `parent_id`,
      `parent_incarnation`, `root_id`, `root_incarnation`, `generation`,
      `reservation_id`, `revision`,
      `life_id`, `turn_life_id`, `turn_id`, `turn_revision`, `dispatch_attempt`,
      `provider_fence_id`, `wait_id`, `phase`, `reopening`, `slot_held`.
      Charges are scoped to the original root incarnation, even after a
      parent is deleted. The generation and parent are paired;
      a reservation requires a generation. An unreserved ordinary turn has a
      life and turn but no reservation or generation. An idle owner has no
      turn. Phases are `idle`, `reserved`, `input_committed`, `submitting`,
      `running`, `waiting`, `unresolved`, and `recovery_only`; `reopening`
      is a separate flag.
      `slot_held` records the charge: an ended turn can release the
      charge while its exact owner remains for parent-wait settlement. Keep
      an idle row until session deletion so a new owner never resets the
      revision. An actor life ID is its session incarnation and the revision
      that installed it. `life_id` is the current actor life. A turn keeps
      its original `turn_life_id` across reopen, independently of `life_id`.
      A row with a turn ID requires a turn life and turn revision; a row
      without a turn has neither.
    - `broker_delivery_owner_operations`: `sequence` (monotone SQLite
      `AUTOINCREMENT` primary key), unique `operation_id`, `session_id`,
      `session_incarnation`, `reservation_id`, `kind`,
      `request_fingerprint`, `outcome`, `pending_effects`, and the nullable
      lineage columns `parent_id`, `parent_incarnation`, `root_id`,
      `root_incarnation`, and `generation`. Launch grants require all five
      lineage values. Session ID is
      not a foreign key: a launch grant can predate its session, and its
      cancellation or a deletion verdict must remain replayable. The
      fingerprint binds the canonical request, exact IDs, target, and
      input. Keep only IDs and verdicts in rowless or deleted receipts, no
      prompt, transcript or report text. Index by session incarnation and
      reservation. Link the existing input, steer and settlement receipts
      by operation ID; do not rewrite historical receipts. Use the sequence
      of an allocation entry as the new incarnation; no third table or
      reset on deletion is needed.

    **CAS and verdicts.** `K` is `(session_id, session_incarnation, parent_id,
    parent_incarnation, reservation_id, generation, revision)`.
    `T` is `(turn_life_id, turn_id, turn_revision)`, the
    immutable turn stamp. Each ownership write carries an exact expected
    `K`, and, when it acts on a turn, `T` and the expected phase. Inside
    `BEGIN IMMEDIATE`, check operation replay first, then perform a guarded
    update of this shape:

    ```sql
    UPDATE broker_delivery_turn_owners SET phase = :next_phase
    WHERE session_id = :session AND session_incarnation = :incarnation
      AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
      AND reservation_id IS :reservation AND generation IS :generation
      AND revision = :revision AND life_id IS :life
      AND turn_life_id IS :turn_life AND turn_id IS :turn
      AND turn_revision IS :turn_revision AND phase = :expected_phase
      AND reopening = :expected_reopening AND slot_held = :expected_charge
      AND dispatch_attempt IS :expected_attempt
      AND provider_fence_id IS :expected_provider_fence
      AND wait_id IS :expected_wait
    RETURNING revision;
    ```

    Increment incarnations and revisions with checked integer arithmetic in
    the writer: overflow fails closed as `owner_epoch_exhausted`, with no
    wrap, reset or reuse. A committed incarnation is allocated once, even
    if a launch never creates a session. Revision increases within that
    incarnation; a recreated session with the same ID gets a different one.
    Epoch creation checks the expected session or pending grant and uses a
    guarded insert. Zero matched rows changes no ownership,
    reports, or slots: `receiver_deleted` for a confirmed missing session,
    `reservation_stale` for a different owner, `reopen_revision_changed`
    for a different revision of the same owner, `turn_owner_mismatch` for a
    stale turn event, `receiver_busy` or `reopen_in_progress` when the current
    owner cannot admit input. The writer checks and mutates the generation,
    owner, exact acceptance marks or settlement, and operation receipt in
    the same transaction. Run ownership operations in isolated writer
    transactions so grouping cannot substitute a successor's key or bypass
    a deadline. If a check refuses a write, roll back its effects before
    recording the refusal. No slot release, report publication or dispatch
    permission is exposed before commit. Projection still requires a prior
    committed settlement receipt and never changes the owner. A stopped or
    failed row is only a lookup hint. Release requires an exact durable
    end, confirmed cessation, or proved non-submission, except for the
    exact, audited person Stop in the stale-owner row below. An adapter-local
    end, timeout, unconfirmed exit, or missing receipt is not that proof.

    Continuation claims, reopen transitions, turn claims and stamps,
    `Write::Accept`, steer transitions, `SettleBroker`, quarantine, storage
    error isolation, and slot release or replacement all use this path.
    After activation, `StartOwned` replaces legacy `StartReserved`, and
    non-steer acceptance without an exact owner is refused. No memory-only
    slot return or ownerless fallback can stand in for a writer verdict.
    Ordinary session and legacy projection writes cannot change the owner.
    A grant's charge belongs to the exact pending grant until the writer
    consumes it into an owner or records its cancellation.
    The in-memory reopen revision is the last
    committed `revision`, not an independent counter. Each reopen begin
    advances it before any row read or publication, and a failed reopen
    does not roll it back. Installing or replacing an owner also advances
    it. A delayed read never gets relabeled with the newer revision. When
    reopen bumps the revision, the writer keeps any original `T` until that
    turn is resolved: only direct proof for that exact retained `T` can
    resolve it under the new `K`, never a stopped-row inference from the old
    revision. A proof for a retired `T` cannot affect the successor.

    Exact replay of a committed operation returns its recorded outcome
    without checking or changing the successor. Reuse with different
    input, report IDs, or target is `operation_mismatch`. A definitive
    refusal (including a proven rollback) stays definitive if a receipt read
    fails. Only a lost verdict with no proof of commit or rollback is
    ambiguous. Keep that operation fenced and retry its receipt; a read
    error, timeout or missing receipt while the writer can still commit is
    not refusal evidence. Reconcile definite refusal against the current
    batch: restore only still-unread, unfenced IDs, preserve holds, and arm
    one eligible wake. If the receiver is gone, leave unread IDs durable.

    **Reports committed during a wake.** The settlement
    commits the report to the store. Reconcile that exact unread report
    and update the child count under the same broker lock.
    Delivery selects the batch and computes its count under the same
    lock. A report loaded before its receipt handler updates the live
    projection removes only the matching child generation from the count,
    and only if no queued follow-up will keep the child active. An older
    report does not remove a newer generation.
    Do not gate enqueue on a live receiver or the phase of its run. A report
    that commits while the parent is opening joins the batch for delivery
    once the actor can accept it. Keep normal reopen and person holds. If
    shutdown interrupts acceptance, the reports stay durably unread for the
    next open. Startup does not reconstruct a cold parked receiver's wait.

    An orphan recheck can commit its proof and enqueue a report at startup,
    but cannot dispatch a notice before release. Kernel open binds the Codex
    gateway environment removal set. After fleetd publishes the per-session
    MCP route, it starts the release task. The task waits for the worktree
    lease index without delaying the server. Embedded hosts without HTTP
    explicitly call the same release after kernel open.

    <details>
    <summary>Report-debt settlement design (not implemented)</summary>

    This matrix is a design note, not the settlement contract.
    The follow-up tracks the store guard, its proposed exceptions, and the
    remaining design review. Deletion, unconfirmed exits and receivers without a
    run are separate follow-ups.

    **Parent report debt and settlement.** No parent
    completes or leaves the active count with blocking unread debt. The
    writer checks every unaccepted report in the settlement transaction,
    including steer-fenced IDs, not just the live batch or wake candidates.
    The two exceptions are exact recorded exhaustion (`resume_failed`) and
    proved or audited release with only unresolved steer debt
    (`report_delivery_unknown`). Both keep the reports unread and unnotified.
    Record the disposition of the exact IDs, the terminal outcome, and its
    unread count together. Expose the count in delegate output and listing
    and tell the waiter (the receiver's parent or the person) the reason and
    count once from the committed receipt. Already disposed IDs remain
    visible but do not block a later generation. Settlement is not a send
    or acknowledgement of any report retained by either exception.

    **Report-debt matrix.** Read each cell as *receiver; generation; debt;
    recipient*. Apply the current owner, life, turn and wait checks before
    applying a cell. A success End is an exact End requesting `Completed`;
    the exact End column also covers other matched End or cessation proof.
    Neither applies to an adapter-local end. A timeout or failed open ends
    only the proved-unused attempt, or leaves an unproved owner fenced. A
    plain Stop (agent, internal, or a person request without override) is
    not proof: use the exact End rule if cessation is confirmed. An audited
    person Stop is the existing exact-owner override, not confirmation of
    cessation or of non-submission. Thus the general non-success rule is to
    release only the proved-unused or proved-ended charge, or that exact
    audited charge, and retain blocking debt and its active generation
    except as explicitly shown. Never release a successor's charge.

    In the matrix, **Ready** means `Idle` with a live actor or reopenable
    `Parked` without one (unless the person explicitly stopped it).
    **Unchanged** retains the exact receiver state, generation or debt in
    that field, not an authorization to reopen or resend. **Normal** means
    the existing no-blocking-debt transition for that column, including its
    normal waiter or request reply rules; it never changes a prior receipt.
    **Open** means the admitted attempt may go through `Starting` to a live
    actor; it does not accept input or create a generation merely by opening.
    **Held** means no terminal waiter outcome; report debt remains visible
    and an initiating caller still gets the ordinary refusal or wait reply.
    **Select** means eligible for the existing delivery path; only committed
    exact input acceptance or steer echo removes debt. In all columns a
    failure before that commit preserves the debt.

    | Debt kind | Success End | Exact End | Timeout | Failed open | Stop | Person Stop (audited) | Exhaustion | Crash and restart | Person reopen | Wake | Conditional send |
    | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
    | Accepted | Ready; `Completed` when otherwise eligible; stays accepted; normal waiter outcome. | Ready after proved End (or `Stopped` for Stop); normal end outcome; stays accepted; normal waiter outcome. | Normal timeout state and generation; stays accepted; normal timeout reply. | Normal failed-open state and generation; stays accepted; normal failure reply. | Unchanged until proof, then `Stopped`; normal Stop generation; stays accepted; normal Stop reply. | `Stopped`; normal audited Stop generation; stays accepted; normal Stop reply. | Normal exact exhaustion state and generation; stays accepted; normal outcome if applicable. | Normal recovery state and generation under exact proof rules; stays accepted; normal recovery outcome. | Open; unchanged until admission; no selection; normal reopen reply. | No wake for these IDs; unchanged generation; no selection; no notice for them. | Normal guard and state; unchanged until admission; no selection; normal reply. |
    | Unread, selectable when eligible | Ready; active; keep unread and schedule eligible delivery; held. | Ready or explicitly `Stopped`; active; keep unread; held. | Ready or unchanged if fenced; active; keep unread; held and caller sees timeout. | `Parked` with reason or still explicitly `Stopped`; active; keep unread; held and caller sees open failure. | `Stopped` on confirmed Stop, otherwise unchanged; active; keep unread; held. | `Stopped`; active; keep unread; held and acknowledge the audited Stop. | `Failed`; settle `resume_failed` only on exact recorded exhaustion; retain never-delivered IDs; waiter gets reason and count. Without proof, keep receiver reopenable or fenced, generation active and debt held. | `Parked` with reason, including non-resumable harnesses; active; keep unread, seed eligible wakes without bypassing owner fences; held. | Open; active generation retained; select on eligible input, never on open alone; person gets reopen reply and reports on acceptance. | Open or live eligible actor; active; select on exact acceptance; receiver gets accepted notice, otherwise held. | Guard against persisted state before open; active; mismatch keeps all unread, match can select after admission; requester gets refusal or normal send reply. |
    | Steer-fenced, not accepted | Ready; active while proof or an unresolved-only verdict is missing; keep fenced and held. With only unresolved steer debt, settle `report_delivery_unknown`; exclude exact IDs; waiter gets reason and count. | Ready or explicitly `Stopped`; same unresolved-only rule as success End; no resend, held or waiter gets reason and count. | Ready or unchanged if fenced; active; keep steer fence; held and caller sees timeout, not proof. | `Parked` with reason or still explicitly `Stopped`; active; keep steer fence; held and caller sees open failure. | Unchanged until confirmed, then `Stopped`; active until proof; with proof use Exact End; no resend, held or waiter gets reason and count. | `Stopped`; settle `report_delivery_unknown` only for unresolved-only debt, otherwise active; exclude on settlement, otherwise retain fences; waiter gets reason and count only on settlement. | Exhaustion alone does not resolve a steer. Use Exact End for only unresolved steer debt when proved; mixed debt on exhaustion needs a ruling. Otherwise unchanged receiver and active generation; keep fences; held. | `Parked` with reason while active, without bypassing execution fences; reconcile exact steer and owner evidence; exact proof plus unresolved-only debt uses Exact End; otherwise keep fenced and held. | Open only if exact owner permits it; active unless already settled; do not select fenced IDs; person gets reopen reply, not a resend. | No wake for fenced IDs; unchanged receiver and generation unless other IDs can wake; no selection or notice for these IDs. | Guard before open; unchanged on mismatch, normal admitted send on match; no selection of fenced IDs; normal requester reply. |
    | Kept at exact exhaustion (`resume_failed`) | Ready for a later turn; prior generation stays terminal, normal outcome for a later one; keep unaccepted IDs; no repeat waiter outcome. | Normal end state for current owner; prior generation stays terminal, normal outcome for a later one; keep unaccepted IDs; no repeat waiter outcome. | Normal timeout state for later attempt; prior generation stays terminal; keep unread, no automatic selection; reply to caller only. | Keep cold state or restore it on definite failure; prior generation stays terminal; keep unread; caller sees open failure. | Normal Stop state and current-generation outcome; prior generation stays terminal; keep unread; no repeat waiter outcome. | `Stopped`; prior generation stays terminal; keep unread; acknowledge Stop without repeating exhaustion outcome. | Unchanged receiver; prior settlement is replay only; keep unread; no second waiter outcome. | `Parked` with reason when recovered cold; prior generation stays terminal; keep unread and do not seed a wake for these IDs; count visible, no repeat waiter outcome. | Person may open; prior generation stays terminal; select only in person-authorized delivery after reopen, with exact acceptance; receiver gets a real report, not a repeat outcome for the waiter. | No wake for these IDs; unchanged receiver and terminal generation; keep unread; no notice. | Guard before open; mismatch changes nothing; matched admitted person reopen can select as in Person reopen; prior generation stays terminal; normal requester reply. |
    | Delivery-unknown (durably excluded) | Ready; prior generation stays terminal, normal outcome for a later one; still excluded and unread; no repeat waiter outcome. | Normal end state for current owner; prior generation stays terminal, normal outcome for a later one; still excluded and unread; no repeat waiter outcome. | Normal timeout state and generation for later attempt; still excluded and unread; normal timeout reply. | Normal failed-open state and generation for later attempt; still excluded and unread; normal failure reply. | Normal Stop state and current-generation outcome; prior generation stays terminal; still excluded and unread; no repeat waiter outcome. | `Stopped`; prior generation stays terminal; still excluded and unread; acknowledge Stop without repeating unknown outcome. | Unchanged for the prior terminal generation; still excluded and unread; no second waiter outcome. | Normal recovery state for current owner; prior generation stays terminal; keep exclusions, no wake for these IDs; count visible, no repeat waiter outcome. | Open if otherwise eligible; prior generation stays terminal; never select even for a person; normal reopen reply. | No wake for these IDs; unchanged receiver and generation; never select; no notice. | Guard before open; normal generation on match, unchanged on mismatch; never select; normal requester reply. |

    **(a) Exact steer verdicts.** Reserved and submitted steers
    still count as unread. The exact echo accepts the IDs; durable proof
    that the steer never crossed submission removes its fence and returns
    the IDs to ordinary unread debt. An unresolved verdict permits neither.
    Check all blocking debt under the same writer snapshot: a mixture of
    unresolved steer IDs and ordinary unread IDs cannot settle as
    `report_delivery_unknown`. Neither a live submission still awaiting its
    verdict nor a failed read qualifies. The terminal status tag for this
    new reason, and the treatment of mixed debt at recorded exhaustion,
    need a ruling; do not infer permission to settle or resend mixed debt.

    **(b) Completion retry and recovery.** Save the
    completion against its exact generation and turn when the writer refuses
    for unread debt. Rearm it only after a durable change to that receiver's
    blocking IDs or steer state; a scan returning no eligible IDs is not
    such evidence and cannot resubmit it. Back off on read errors with a
    bounded delay; keep the operation and its last known evidence. For a
    refused exhaustion CAS, recheck the exact current owner and clear or
    rearm only the matching latch. Restore an active receiver with retained
    unread debt as `Parked`, never `Failed`, at startup even for a
    non-resumable harness. Show the reason in session detail and listing;
    a parked row cannot override an unresolved owner. The choice of fresh
    conversation versus native-resume refusal for a non-resumable harness
    is not specified by the parked-state rule. A conditional send checks
    `if_state` against the persisted `Stopped` row under the reopen claim,
    before adapter open. A mismatch leaves it `Stopped` and queues nothing;
    the reachability probe is read-only. A match still requires admission,
    correct ownership and an exact acceptance commit.

    **(c) Reports kept at terminal settlement.** Record the exact
    exhausted, never-delivered IDs separately from delivery-unknown IDs.
    A later person reopen may deliver the former as real reports; a wake or
    agent open cannot claim them. Reopening alone is not acceptance. Persist
    the latter as excluded by exact ID, independent of the current actor
    and generation. Every selection, including a person's reopen, skips
    them: the steer may already have been seen. Both counts remain visible
    without implying that either set was accepted or notified.

    </details>

    | Event | Writer check and mismatch | Outcome |
    | --- | --- | --- |
    | Session creation and actor open, park, or exit (i21, i25) | Create the session and its owner in one transaction, using a fresh or pending launch incarnation. Installing a new life checks `K` and the old owner. New actors and reopens, including from `Failed`, commit their writer life before opening the adapter, except for the checked rowless ACP New described in the ACP lifecycle table. Installation increments the revision without changing the launch reservation. A park or unconfirmed exit checks exact life for route cleanup. Classify adapter-local end as `end_unconfirmed`, even if the adapter also wrote a stopped or failed row. | Publish the actor only after the owner commits. An old actor cannot clear a new route or release its charge. Keep a confirmed end eligible even after route cleanup. |
    | Writes after owner activation | `StartOwned` checks `K` before charging or replacing a reservation. Non-steer `Write::Accept` requires exact `K` and the expected `T` or empty turn; an actor without writer life cannot claim or accept input. End and settlement verify exact durable proof and ownership before returning any charge. | No legacy `StartReserved`, ownerless acceptance or memory-only release. Retry an unavailable owner read; never fall back to broker state. A definite ownership mismatch refuses without changing the new owner or its reports. |
    | Initial launch or follow-up admission | The writer consumes the grant and checks the idle `K` and exact predecessor generation. For a cold follow-up, `StartOwned` uses a single snapshot of the parked or stopped row, `K` and lineage. The row is a lookup hint; only the owner's idle phase and unchanged key permit admission. Install a new life on that reservation before accepting input. A replacement of an unused charged grant checks `K`, the active generation and ancestor incarnations. It transfers the charge only while there is no turn, wait, dispatch attempt or provider fence, without rewriting the admission receipt. A busy or reopening receiver refuses the claim. | Commit one owner before dispatch. A blocked follow-up stays held without a slot. If input committed first, wait for that turn's exact outcome. After prior settlement, build a newer generation from its committed history. |
    | Launch grant, cancellation or failure before the session exists (i22, i24; ruling 16) | Commit a pending grant in the journal with exact launch operation, allocated incarnation, reservation ID, parent incarnation and generation. Materializing the session and transferring that grant revalidates the grant and parent incarnation in the same transaction. To cancel or fail before creation, `FinishRowlessLaunch` compares the journaled grant and reservation, CASes it to consumed, and checks the intended session is still absent in the same transaction. | Record a durable `launch_cancelled_before_session` or `launch_failed_before_session` receipt, not an end, generation or report. Replace the exact unfinished row with a read-only terminal listing derived from the receipt. Keep the stop or failure reason; a restart cancellation lists `Stopped/daemon_restarted` and `notified: false`. The listing never authorizes work, charges a slot or creates a report. The restart witness must use a journaled listing payload and real parent and root lineage, then assert the actual `Stopped/daemon_restarted` listing with `notified: false` and no work authority, charge or report. Retry an unavailable verdict without returning the charge. The receipt returns the provisional charge once and survives row absence. If creation won, resolve the actual owner instead; a cancelled grant cannot create a later session. |
    | Ordinary turn with a run | Claim input and `T` against the current `K`, authorized for this attempt and not owned by another turn. `receiver_busy` or `reservation_stale` cannot attach it to a different run. | If admitted, that turn is owned by the exact run, including when there are no reports. |
    | Person sends to an idle delegate whose run is waiting | Use the charged continuation path, checking the same waiting `K`, `T` and `wait_id` as a report wake. If there is no slot at the head of the existing FIFO, a keyed send queues there without a charge or input acceptance. Use `meta.idempotency_key`, not the connection's request ID or the prompt text: the same key joins the existing send, and distinct keys do not coalesce. `SendTurn.if_busy` defaults to `queue`. `if_busy: reject`, or an unkeyed send that would need to queue, returns retryable `receiver_busy` before making a queue entry. Tell the unkeyed client to update. A free slot still admits an unkeyed send. On admission, claim once before attempting input acceptance. If the waiting receiver is parked and a slot is free, the first request claims, reopens and sends without requiring another request. Preserve `interactive_person` through admission and reopen so the request can establish or consume PR 217’s protected fork retry reservation. A changed owner cannot transfer the prompt to a replacement run. | Updated CLI and MCP always supply a key. Only clients that announce queued replies in `Hello` get `queued` and the queue position immediately. An older keyed client waits in the same FIFO and receives `TurnStarted` after dispatch. Neither a reply timeout nor a disconnect cancels the queued send; an explicit stop or cancel removes it before dispatch. When admitted, send once through the committed-turn path, or undo the unused charge and reconcile the predecessor's wait if acceptance is definitively refused. |
    | Ordinary turn with no run | Claim the idle, unreserved `K` and life, with no active generation; commit `T` with a null reservation and null generation. `StartOwned` cannot claim a receiver with that `T`. For a person turn on a delegate, an unknown-delivery timeout retains `T`. The next person send may replace that stamp by checking the exact unresolved predecessor in the same acceptance transaction. The superseded end cannot clear the successor's claim. | The person sees `delivery_unknown` and can send again, as in an ordinary session. A broker follow-up stays queued without a slot behind the current exact `T`, including after a timeout. Its confirmed exact End settles the retained owner and makes the follow-up eligible once, even with no preceding Start and when checkpoint history is processed first; a confirmed stop clears the stamp and cancels the held follow-up without sending it. An ordinary turn does not settle a delegation. |
    | Provider-originated start and collision (i22) | An echo can advance only its exact local `K`, `T` and submission attempt. Otherwise serialize provider-start observation against admission to transport at the actor/adapter boundary and install `provider_fence_id` for the exact life and provider turn. The start receipt records that turn's transport identity when known. `turn_submitting` refuses `provider_turn_busy` if that fence is present; a start observed after that CAS but before enqueue blocks the send at the same boundary. | Do not stamp a provider start onto a local reservation or charge it as a local turn. Clear the provider fence only on its exact End or confirmed cessation. During startup, compare the exact provider start receipt, current `K` and provider turn before clearing it. The instance fence proves in-process cessation. A process requires its own proven-gone identity. If that proof is absent, keep the fence. The recovery witness must cover a surviving process as well as exact cessation. Undo a local claim only with its own non-submission or terminal proof; never resend a possibly enqueued input. |
    | Charged report wake and unused-grant undo (i22) | A wake for an active delegate claims a continuation grant under `K`, the exact batch life and current wait; charge it before accepting input. Keep the predecessor's `T` and `wait_id` until acceptance commits, including when the wake installs a new actor life. A queued wake without a grant owns no slot. On cancellation or refusal before any input commitment, CAS the exact unused grant or reserved owner and prove no submission. A writer-confirmed rollback of `ClaimWake`, including `DiskFull`, proves that the claim did not commit; undo only its provisional charge. A lost verdict does not prove rollback. Do not undo a committed turn’s charge by rolling back a batch. | Undo returns just that charge once. Restore the predecessor's waiting phase, `wait_id` and `T`, without changing the current actor life or restoring the old charge, then rerun wait reconciliation. Keep exact unread IDs held or eligible for one wake. A root or settled receiver uses the unreserved input path; a competing follow-up keeps its own claim. |
    | Report-only wake or reports attached to a turn | `Write::Accept` carries `K`, the expected turn state and target `T`, plus the exact unread IDs. Commit the owner claim, input receipt, report marks, handoff echo and sent marker in the same transaction. Any mismatch refuses the entire write. | If replacement wins first, none of those effects commit. If acceptance wins first, the committed turn owns dispatch; replacement must wait for its outcome. A no-report send uses the same commitment without report marks. |
    | Reopen deadline or conflict retry before acceptance | Spend one deadline across retries, reads and waits. Check it immediately before acceptance and at the writer's acceptance commit check. If expired, refuse with `reopen_timeout`; a separate exact `K` check is required to settle that attempt. | No acceptance or send. Release only the attempt's own charge and keep the unread reports. A revision change may retry within the same deadline; a replaced attempt is terminal. |
    | Stamp submitting, dispatch, or adapter outcome (i23) | `turn_submitting` checks committed input under `K` and `T`, an empty provider fence, and CASes a new checked `dispatch_attempt` before enqueue. Only the acknowledgement of a new submission claim grants permission to enqueue. Replay and receipt reads give evidence, not another permission. Only the exact attempt's verdict may advance it. A same-turn retry needs durable definite refusal of the previous attempt and a new attempt number under the same `T` and echo ID; at most one retry, with authority rechecked. An ordinary person send that times out before a start is seen records `submission_unknown` and retires the stamp with a checked revision advance in the same CAS, only if there is no generation, charge or wait. A charged delegate timeout keeps the exact owner and slot until confirmed cessation. A non-timeout start error on an ordinary non-delegated session must not block the next person send: record the outcome and, if not definitely refused, retire only the exact uncharged stamp under the same checked revision rule. Retirement is not proof of non-submission and never authorizes a retry of the old input. Keep the separate delegate-with-no-run rule above. | After acceptance there is no `reopen_timeout` path. Keep accepted reports on the original turn. A proved-unsent `EndOwner` clears the handoff sent marker in its transaction only if the accepted-input receipt matches the session incarnation, reservation, turn, debt and echo. Keep the debt owed. A failed transaction leaves the marker, debt and evidence intact. Do not resend an ambiguous input or treat it as definitely unsent. Warn the person of unknown delivery; an ordinary session can accept a new send, but a charged receiver refuses with `receiver_busy` and tells the person to stop the session or wait for the confirmed end. |
    | Restart continuation retries | Claim the continuation's turn ID in the writer only if no earlier continuation owns the session's restart marker. Release the exact restart claim on every non-ambiguous failure, including a definite input-commit refusal, `handoff_debt_changed` or a busy response before commitment. Releasing a marker is not permission to mint a new retry turn ID. An exact definitely-unsent End clears only its own marker in the End transaction. | Only that committed End permits an automatic retry with a fresh turn ID. A lost or ambiguous verdict keeps the original claim; repeat recovery does not replace the ID or dispatch again. A caller-pinned turn ID is never replaced. |
    | Compaction starts, refuses, or ends (i22) | Top-level compaction claims an unreserved `T` with a `compact_input` journal entry, then claims its attempt with the same dispatch CAS as a turn. Refuse a delegated target or a busy receiver. Match an end to the compaction turn and its own hold. | No report acceptance, steer or broker slot. Keep pending questions and plans. The matching outcome ends compaction and clears only its hold; an adapter-local end is not proof that the receiver can take new work. |
    | Definitive writer refusal or lost acceptance verdict | A definitive refusal needs no positive receipt read. On `Unresolved`, keep the claim and retain the exact acceptance operation, expected owner, input and report IDs for reconciliation; do not treat the claim as consumed or acquire a replacement. Receipt errors keep that exact operation pending. | Restore the live batch on refusal, or keep reports durable if held or gone. On a late commit, reconcile the original committed turn through its normal dispatch claim, never a second acceptance. On proved rollback, restore only still-unread eligible IDs and arm one wake. Keep only the affected IDs and owner fenced while the verdict is unknown; unrelated work can proceed. |
    | Native-wait or busy-Codex steer reservation and submission (ruling 18) | A provider-originated start proves the turn exists, not that Fleet may deliver into it. While the provider fence is live, the actor holds the batch before any steer reservation or transport call. For a local turn, reserve and submit compare the actor’s exact `K` and `T` with the writer’s current local turn and store that binding in the steer receipt with the operation, one-use steer ID and exact report IDs. Commit the fence and the submitting transition before the adapter or transport can enqueue. A stale owner or turn cannot submit on a successor. | A wrong End cannot release a provider-held batch. Its exact End makes the batch eligible once, with no steer retry charged. For a local turn, the exact steer owns these report IDs until an echo, durable non-submission proof, or an unresolved verdict. |
    | Steer echo, refusal or expiry | Echo checks the exact steer fence and its retained `K` and `T`, then marks its exact reports accepted in the same write. The first echo refuses `turn_owner_mismatch` if the local owner moved. Exact committed echo replay needs no current owner. Non-submission proof or an unresolved verdict addresses the retained fence, not a successor. | A wrong or missing echo does not accept. The native-wait witness tests a present echo with the wrong identity, not just a missing echo. Proven non-submission permits one eligible wake. Otherwise show the exact IDs as unresolved; end the wait within its budget with `resume_failed`, without acknowledging those IDs. |
    | Confirmed turn end, proved-unsent end, or parent-wait reconciliation (i21) | Check `K`, retained `T`, the dispatch attempt when applicable and exact outcome evidence. Commit the confirmed durable End, cessation or non-submission proof with the resulting transition, or refer to its prior committed receipt. A matching confirmed End remains eligible after actor cleanup. For a failed End-to-wait write, retain the exact End operation and proof for retry; if the verdict is unknown, reconcile it before any new transition. Resolve only the matching settling latch on a definitive outcome, without blocking the retained retry after rollback. | Commit end and release only the exact charge. Do not publish the wait or return the charge before the matching commit. If the parent is waiting for reports, retain its settlement stamp until wait reconciliation can settle it; publish only from its committed settlement receipt. An unreserved end wakes admission without settling a delegation. |
    | `RunEnded`, session End, or stopped-row conflict result (i21) | Read the session row, `K`, actor life and `reopening` in one SQLite snapshot. Bind the hint to that snapshot. The decision and writer must match it, and the writer must also check exact durable proof independently of the row. Retry a changed revision only for the same reservation and generation. | A stopped or failed row can find proof, never substitute for it. Keep the charge while proof is absent. Ignore stale events once; no old hint or adapter-local end settles or releases the replacement. |
    | Background-wait expiry or wake-resume exhaustion (i22) | CAS the exact `wait_id`, `K` and retained `T`; bind any wake to that wait and batch life. The actor requests the expiry decision in order with input, provider events and Stop; a broker timer probe does not reserve settlement. An expiry only wins against a waiting owner with no provider fence or reopen. The writer advances `K` and journals `background_wait_timeout` and the exact actor's transport before requesting close. `wait_expiring` blocks new input, wake, reopen and provider claims. A confirmed close commits `wait_closed` for that exact owner. On restart, only the instance fence for its recorded in-process actor or its own proven-gone process identity can substitute for the close. On resume exhaustion, hold the same unread batch while the writer checks the retained, ended wait. | After exact proof, settle as `background_wait_timeout` or `resume_failed` and wake the parent once. A stale expiry does not close the current actor or suppress a continuation's End. A timeout, failed stop, unconfirmed exit, missing transport identity or exhausted resume budget is not cessation proof. Keep any charge, the named failure and exact unresolved or unread IDs before proof. A failed resume does not accept or drop its unread reports. |
    | Begin, complete, or fail live or row-only reopen | For both live and row-only reopen, `Begin` checks `K`, advances `revision` and sets `reopening` in a standalone transaction before the asynchronous row read, life install or publication. A committed input still awaiting dispatch or an ambiguous send refuses begin as `receiver_busy` until resolved. Finish checks the exact post-Begin owner; `Abort` checks only the marker identity below. A failed install or publication cannot undo Begin. The broker mirrors only the committed revision. Preserve the old turn and its direct proof; finish takes a stopped run's exact settlement before publishing Parked or the new life. | A busy request has not begun a reopen and cannot invalidate a committed send. On failed reopen, clear only the matching marker, keep the revision and let the old matching End settle. Reopen without a first turn still settles the stopped run. |
    | Release, replace, settle, or quarantine (i21) | CAS `K` and phase; replacement requires a proved unused claim or resolved turn. Cancel an unused reservation only with a matching reserved owner and no turn, wait or submission attempt. A held provider fence is not affected by this cancellation. Settlement or quarantine checks exact ownership and proof. Recording `storage_error` alone is not an end or release. | Free capacity only after the matching commit. Keep one terminal generation receipt. A late receipt reconciles the exact unread report, not the successor's settlement. |
    | Receiver lookup, wake scan, or persister reconciliation fails (i21) | A read error or timeout never proves absence, stopped state, an empty page or non-commit. Retry receiver lookup and scans with the same life, batch and last applied cursor, or re-read for the successor without dropping durable IDs. If an activation read prevents submission, retain the exact command and retry submission with bounded backoff, even after repeated read errors; do not poll for a receipt for a command that was never submitted. For a submitted write with unknown verdict, reconcile the exact operation and receipt; a missing receipt cannot decide an in-flight write. Keep the verdict unknown, without finalizing settlement or releasing the slot. | Keep the batch, scan, report debt and exact owner or charge. On budget exhaustion expose `storage_error` and reconcile the affected wait; retry until the exact outcome is known or ownership ends with proof. A definitive refusal stays definitive on read failure. Only a successful, matching terminal verdict permits effects. |
    | Post-commit effect replay (i23) | Commit the effect keys with the owner transition and receipt. Key release, projection, report publication, wake and follow-up admission by `(operation_id, effect_kind)` and the exact target stamp. Reconcile until acknowledged; consumers apply each key idempotently and revalidate the current owner or batch before changing live state. A settlement projection consumes its pending key in the same transaction as the exact-generation update, including after a person releases a stale owner. A normal acknowledgement can arrive late too: both normal and recovered receipts check the exact unread ID against the current batch life and read revision before publishing. | Replay may repeat reconciliation, never an effect: derive charges from committed state, upsert reports by generation, use one wake claim and consume a held request under its own admission CAS. Publish projection events from the committed projection, including its current `notified` value, not from the pre-projection receipt snapshot. A failed projection retries independently of settlement and unrelated trees; a newer generation retires the old projection without overwriting it. Preserve a held-only batch for a stopped receiver when the child continues, without arming a wake. Late or duplicate receipts do not return a successor's slot, launch work twice, or present a second report. |
    | Held follow-up at restart (ruling 17) | Before adding a follow-up to live work, journal only its request ID, sender incarnation and target. Input acceptance consumes the exact target's pending request in the same transaction; a message merged into a pending spawn is consumed by that grant's materialization. A refusal cannot consume the request. | Before readiness, a held request with no committed admission becomes `requires_new_request`. Write one sender transcript notice keyed by its request ID, naming the ID and target, in the same transaction. If the sender incarnation is gone, record `sender_deleted` instead. Closing a session with an unadmitted queued follow-up on shutdown does not create a report. Do not persist the prompt or recover its authority. A new request is required; restart dispatches nothing from this journal. |
    | Session deletion, including a parent with live children (i22, i24) | `DeleteOwnedSession` checks the exact session incarnation and `K`. The low-level `DeleteSession` names the current row by ID and takes `K` inside the same writer transaction; there is no daemon deletion request. If deletion wins before any input commitment and the charge is already resolved, later acceptance refuses. If the owner has committed input, an unresolved submission or a live provider turn, refuse or defer deletion as `dispatch_in_flight` until an independent end, confirmed cessation or non-submission resolves it. Find unmaterialized grants by the pending-only journal index on `(parent_id, parent_incarnation)` and cancel each with its exact grant CAS in the deletion transaction. A grant requires non-null `parent_id`, `parent_incarnation`, `root_id`, `root_incarnation` and `generation` in the journal; other operations can omit these fields. | Deletion cleans up only the exact incarnation and records a minimal receipt; it is not End, settlement or release proof. Exact replay never touches a recreated row. Each cancelled grant releases once through its own receipt. Existing child owners and charges remain until their own exact outcomes. Each child settles normally but writes no report if its recorded parent incarnation is gone. Do not reparent, admit new grants to the deleted incarnation or deliver its reports to a recreated parent with the same ID. |
    | Fork open, publication and retirement (ruling #21) | Before opening the adapter, the writer journals one `provisional_fork_life` for the exact private fork reservation. Migration `0028` adds the nullable `fork_reservation_id` to the operations journal, requires it for that kind, and links it to the reservation's private child ID. The journal sequence is the incarnation; revision and initial life are both one. Publication checks the exact operation and the committed copy, then registers the session, materializes that incarnation and life, publishes the copied inputs and removes the reservation in one transaction. | Before publication there is no session row, owner, send or report authority, or slot charge. A repeat publication cannot install a second life. Cancellation and restart retire the provisional life with the reservation; if native cleanup still needs the reservation, it remains private and grants no authority. |
    | Upgrade and first activation (i25) | `0028` seeds a fresh incarnation at revision zero for every existing session, without inventing a life, turn or grant. For each unambiguous legacy active generation, capture `legacy_harness_session` once: harness family and agent, endpoint ID, and native session ID. Never copy a URL, credential, or provider extra data. The snapshot is immutable. A generation-bound `recovery_only` owner must have it; a missing native ID is not proof. Treat a `session_history_pending` checkpoint that can represent submitted work as potentially executing, even if the session row is `Idle` and there is no open turn. Bind potentially executing admitted work by exact child, parent and active generation, never by an admission-history grant. Preserve its charge when one was held. Keep orphan refusals and refuse ambiguous ownership such as multiple active generations for one child. | Retire legacy work for inspection and reconcile each parent's wait. Do not replay prompts or import runnable legacy reports. An owner without a potentially executing legacy turn stays idle. Ordinary turns and compactions without a generation stay uncharged in `recovery_only` and have no generation snapshot. An ordinary `recovery_only` owner may block resume or automatic restart continuation until exact proof or a person Stop. After activation, rebuild from durable owners, not from legacy rows. |
    | Restart or recovery (i23, i25) | Acquire the instance fence; use the stored incarnation, `K`, `T`, attempt and receipts. Reconcile journal-only grants and both reserved-owner windows below before admitting work. `input_committed` without a submission claim proves no enqueue. `submitting` proves only that it might have enqueued. Receipt read failure proves neither. Match cessation **per turn**: the submission journal records the process `(pid, start_time)` or explicit in-process execution. The read-only orphan sweep returns the set of proven-gone identities. Keep each proved-gone identity durable until recovery commits for every matching owner and provider fence that needs it; a crash between sweep and recovery must not erase that evidence. A later sweep recheck feeds exact recovery as well as leftover status. Compare only, never signal. Only the turn's own identity in this set proves process cessation; an unrelated survivor fences no other turn. For an explicitly in-process turn, the instance fence proves the old execution ended. The registry write window after spawn and an empty or missing registry after power loss can leave children unrecorded; absence is not proof. For a legacy owner, provider-confirmed cessation must match the exact stored harness session, incarnation, generation, revision and null turn stamp. | Resume import before activation. Resolve `input_committed` as definitely unsent, preserving accepted reports and handoff debt. Never resend `submitting`. With exact cessation proof, settle an ordinary interrupted delegate once as `Stopped/daemon_restarted`. Settle an unresolved report wait once as `Failed/resume_failed` with every exact unresolved report ID. A surviving child or missing identity leaves its turn fenced without changing any charge. Witness unresolved-wait recovery with actual sweep evidence; a surviving or mismatched identity must not release the wait or drop its exact IDs. Show stale owners in session detail and let unrelated work proceed. Rebuild charges and reconcile pending effects before admitting work, then seed wakes from committed eligible unread IDs. |
    | Restart of a reserved owner before input commitment | Use the exact owner, phase and journal receipts after the instance fence, not a missing read. Window A: a launch or `StartOwned` committed but there is no input commitment or submission; CAS `SettleUnused` for the exact unused reservation. Window B: a charged `ClaimWake` committed but its input did not; CAS `UndoWake` for that exact claim and its recorded predecessor `T` and `wait_id`. A committed input or unknown verdict does not qualify. | In A settle only the unused reservation and return its charge once. In B return only the wake charge and restore the predecessor waiting phase, `T`, `wait_id` and exact unread report eligibility; rerun wait reconciliation without the old charge. Witness both crash windows. |
    | Stale fenced owner, later proof, or person Stop | Reevaluate a stale owner after later exact proof using its current `K`, and applicable `T`, attempt or provider fence. The existing Stop request can override lack of proof only for an authenticated person stopping the named stale owner, charged or uncharged. CAS the exact fence and audit who released it and why in the same transaction. Agent and internal stops cannot override it. | Show the stale state even with no charge. A mismatched proof or replay cannot release a successor; a successful release clears only the matching fence and returns any charge once. An audited override is not evidence that input was unsent and cannot authorize a resend. |
    | Terminal delegation inspection and lifetime count | Listing and output resolve the same committed terminal projection, including retired legacy dispositions. Count terminal descendants by the original root lineage independently of parent visibility. | Never promise a completion notice for retired work. Listing and output are read-only; deletion of a middle parent does not reduce the original root’s lifetime count. |

    **Dispatch and shutdown.** A lost submitting acknowledgement is not a
    second submission opportunity. Reconcile the exact dispatch operation. If
    the claim committed and this actor never reached the adapter, commit the
    matching attempt's definite refusal before ending the turn as unsent. If
    the claim did not commit, end the previously committed input using its
    unchanged attempt. An unavailable receipt is neither result. During daemon
    shutdown, a still-claimed input verdict returns `Unresolved`, not refusal;
    restart reconciles the same durable owner and report IDs before replay or
    release decisions.

    **Cold uncharged owner.** The live person supersession rule cannot open a
    new actor over an unresolved parked turn. `Begin` refuses with
    `receiver_busy`. Keep the exact stamp and charge no slot. The authenticated
    person's Stop may explicitly release that stale stamp with an audit receipt;
    neither the parked row nor Stop by an agent supplies release proof.

    **Durable reopen marker.** A committed `Begin` owns the marker
    `(session_id, session_incarnation, begin_revision)` while `reopening = 1`.
    A revision is never reused. A marker is not a reservation, turn, or
    proof of cessation. The following transitions are part of the reopen row:

    | Event while the marker is set | Writer rule and outcome |
    | --- | --- |
    | `InstallLife` or `FinishRow` | Compare the complete post-Begin snapshot, including the marker. In that transaction clear the marker and install the life or publish Parked. A changed snapshot refuses; it cannot install over a newer owner or a provider fence. |
    | Failed, cancelled, or abandoned live open | Starting publication, stop or shutdown, guards, endpoint and admission checks, preflight, model choice, and life install can all exit before installation. Hold the cleanup obligation from the successful Begin until installation commits. A live early return or dropped future runs `Abort`. If the caller drops while Begin is in flight, the writer task still takes that obligation if Begin commits. |
    | Failed, cancelled, or abandoned row-only open | A fresh row, interruption or guard check, the broker announcement, or the Parked write can fail before FinishRow commits. The same cleanup obligation applies. A rolled-back FinishRow and Parked publication leave the marker for Abort, not a partial Parked state. |
    | `Abort` | Compare the session, incarnation, Begin revision and set bit, not the mutable phase, reservation, life, turn, wait or provider observation. Clear **only** the bit. A marker already cleared or replaced is a terminal no-op for this cleanup; a writer/read error is not proof of cleanup. Never clear a newer Begin or undo the revision. |
    | `SettleUnused` or `EndOwner` | Exact unused-reservation, End-to-wait, or terminal settlement may win, including an exact person Stop. A transition that advances the owner revision clears the marker in the same transaction; wait-expiry transitions that cannot run during reopen refuse. An old key still cannot settle a new owner. The losing install refuses, and its Abort cannot affect the winning transition or a later Begin. |
    | Other owner writes | A second Begin, fresh-life install, admission/replacement, acceptance, new dispatch or steer, wake/undo, legacy release and deletion refuse or cannot match the marked phase. A dispatch outcome needs a pre-existing exact attempt, which Begin excludes. An exact provider observation may change its own fence without advancing the Begin revision: finish revalidates the snapshot, and Abort leaves that observation intact. Ordinary row and journal writes do not own the marker. |
    | Crash, shutdown before cleanup, or lost cleanup acknowledgement | After the daemon instance fence and before readiness, page all persisted markers and reconcile each exact incarnation and Begin revision, including idle unreserved owners without a turn. Retry a failed write/read; do not start admitting work across an unresolved startup cleanup. Keep the revision, charge and all turn/wait/provider evidence. Then apply the independent restart proof rules, including unused-reservation settlement and wake rollback. Repeating startup must not release or replay anything merely because a marker existed. |

    Gate the writer on both sides of acceptance versus replacement. If
    replacement wins, the old input and marks are absent; if acceptance
    wins, the original turn still sends once and the replacement waits.
    Force a definite deadline refusal followed by a failed receipt read;
    the exact reports stay unread and the live batch keeps its wake. Also
    run an ordinary turn with no run, queue a follow-up, then deliver the
    ordinary turn's exact end. The follow-up sends once, its settlement
    releases its own slot, and a duplicate ordinary end cannot settle it.
    Fault the receiver and receipt reads, gate provider-start collision at
    enqueue, and crash on both sides of the submission stamp. Also race
    rowless cancellation against creation and deletion against dispatch;
    replay the receipts after recreating the session ID. Assert the exact
    charge, report, wake and handoff outcomes, not just the final row state.

    Codex carries the one-use steer ID in its input text. Its connection
    routes the echo to the addressed thread and the adapter requires the
    explicit native turn ID before emitting the private echo event. The
    Fleet transcript omits the marker, including when it renders history.
    `cutover_native_wait_commits_the_exact_echo_or_fences_the_report` checks
    the original turn's receipt when the actor sees an echo and the exact
    unread fence when it sees only a turn end.

    `cutover_publishes_the_last_child_report_before_clearing_the_wait` gates
    settlement at the writer. It checks that the parent still waits before the
    receipt commits and that the exact report is visible when the wait clears.
    An End carries its observed life, run identity token and generation. A
    reopen must first account for a terminal End of the old life; once it
    advances the life, the queued event cannot settle the reopened run.
    `cutover_end_matches_the_generation_that_queued_it` exercises this fence.
    `cutover_notice_timer_delivers_at_the_deadline_extended_by_a_report` adds
    a report after the original expiry wakes the timer but before its atomic
    claim, and checks that the same timer delivers both reports at the
    updated deadline.
    `cutover_stopped_held_only_batch_has_no_timer` checks that a held batch
    does not wake a stopped parent and survives for its next turn.
    `cutover_retiring_notice_batch_cancels_its_sleep` checks that retiring
    a batch cancels its wake before a replacement can be armed.

    The actor commits the final filtered input and its exact report IDs
    before dispatch. The notice-only path, a live turn with attached reports,
    and the first turn after a cold reopen all use this boundary. The tests
    `cutover_commits_notice_only_reports_before_dispatch` and
    `cutover_commits_attached_reports_before_live_and_reopened_dispatch`
    read the receipt while dispatch waits at the actor. Cancellation that
    wins before acceptance restores the reports. The restore and its wake
    update share the broker lock, as checked by
    `cutover_cancelled_acceptance_restores_and_arms_one_wake`.
    `cutover_committed_report_does_not_wait_for_another_report_to_commit`
    gates one child's write and checks that a distinct committed report
    can still enter both a live turn and the first turn after reopen.
    An admitted wake must match its live reservation. If a different claim
    owns the batch, the wake returns its own slot and transfers the next
    wake to that claim under the same lock. The release reconciles one
    timer rather than queuing a competitor. The test
    `cutover_queued_wake_defers_to_the_claim_owner` checks the grant return
    and the successor's committed acceptance.
    A completed turn may wait for its reports, children, a follow-up or a
    broker background wait. Clear the wait and reserve settlement in one
    broker decision after matching the life, generation and turn. A claim
    release and a committed child settlement both recheck that decision. A
    newer submitted turn fences the earlier completion; the harness task
    list alone does not clear the broker background wait. The test
    `cutover_parent_wait_settles_after_turn_end_and_claim_release` exercises
    both orders and a terminal outcome from the newer turn.
    On reopen, a bounded read loads an unread page by generation into the
    current life. `cutover_reopen_loads_unread_generations_without_reloading_acceptances`
    keeps the newer accepted generation on its original turn while the
    older unread generation leads the reopened turn.
    After activation and steer recovery, startup seeds a bounded unread
    page only for a visible parent with a live actor. A recovered parked or
    stopped parent keeps its reports on disk for a later reopen.
    `cutover_startup_seeds_wakes_for_eligible_unread_reports` checks the
    single wake, the original acceptance, the fence and the held report.

    While importing, an import-ID-scoped `UpsertLegacy` reconciles committed
    proof in its own transaction; a proof write reconciles an existing terminal
    result in its own transaction. Both use the exact `(parent, child, generation)`.
    Eligibility uses only that generation's terminal result and independent
    proof that it settled after the fence and owed a report that could not
    have been sent. Never borrow a later generation's `notified` flag. A
    match commits the terminal payload and report together, visible to the
    unread query only after activation. A hidden parent can hold the report;
    a deleted parent cannot.

    **Generation states.** For one parent and child, only admission can
    create an active generation, and only one generation can be active.

    | State | Allowed transition | Legacy import rule |
    | --- | --- | --- |
    | Absent / pending admission | `Start` creates an active generation for an existing child when no other generation is active. | A queued row stays queued, with or without a session. The final queue state replaces any provisional running snapshot for that generation. Import older results separately when the session exists. |
    | Absent / never admitted | No delivery transition. | A terminal row without a child session or admission evidence stays terminal in the legacy view, with no generation or report. A terminal row with admission evidence but no child session refuses activation. A running row without a child session also refuses activation. |
    | Active | Identical `Start` replays; `Settle` or `Quarantine` retires it. | An admitted legacy row does not become active at import. |
    | Delivery unknown | Exact proof reconciles during import; after activation only `unproven` can enter `repair_pending`. | Retire legacy running and unproven terminal rows; classify each older result independently. |
    | Repair pending | `RepairLegacy` promotes the frozen payload to settled. | No direct import. |
    | Settled | A report can be marked accepted once; settlement and exact projection can replay without changing delivery. | Exact terminal result plus matching proof becomes settled. |
    | Quarantined | Identical quarantine can replay; no delivery. | No direct import. |

    A retired generation cannot start again. Admission may start a newer
    generation after settlement or quarantine. After activation ordinary
    writes cannot move the legacy view to a stale generation or change a
    terminal generation back to nonterminal. A newer generation can update
    the view but does not become active until `Start`.

    Admission evidence is a session row, a recorded child turn or transcript
    item, child output in a retained result, a durable delivery generation or
    proof, or a matching `acp_session_operations.session_id` that can outlive
    its session. The broker allocates the legacy `child` ID before it creates
    the session. The ID, status reason, and `notified` flag do not prove admission.
    `activation_refuses_legacy_rewrite_after_acp_child_deletion` covers the ACP
    evidence path.

    | Terminal legacy writer | Import class | Store test |
    | --- | --- | --- |
    | `control.rs::tool_stop`, `settle.rs::tree_stopping`, `spawn.rs::abandon_spawn` → `settle` | Queued or launch cancellation: never admitted without evidence; otherwise use the admitted rule. | `generation_model_missing_child_keeps_only_never_admitted_cancellation` |
    | `settle.rs::recover` | Startup settlement: never admitted without evidence; otherwise use the admitted rule. | `activation_keeps_terminal_startup_recovery_without_admission` |
    | `spawn.rs::run_spawn` → `settle` | Launch failure: never admitted without evidence; otherwise use the admitted rule. | `activation_keeps_terminal_launch_failure_without_admission` |
    | `settle.rs::{on_turn_end,on_session_end,run_ended,background_expired}`, `spawn.rs::run_resume`, `notice.rs::give_up_resuming` → `settle` | Admitted settlement: retire the generation unless exact proof makes its report unread; refuse a missing child with admission evidence. | `import_reconciles_terminal_write_before_proof`, `activation_refuses_running_and_terminal_children_without_sessions`, `activation_refuses_terminal_missing_child_with_a_recorded_turn` |
    | `persist.rs::mark_notified` | Rewrite of a terminal row, not a settlement. Keep its admission class. The flag does not carry proof to another generation. | `import_keeps_proven_report_after_silent_generation` |
    | `legacy.rs::upsert_legacy` (`UpsertLegacy`) | Import-only write for an existing child. Reconcile the terminal payload with exact same-generation proof; an unproven result does not become unread. | `import_reconciles_proof_before_terminal_write`, `activation_fences_late_import_writes` |
    | `legacy.rs::project_settlement` (`ProjectSettlement`) | Post-activation projection for an existing child, not an import. Copy a matching receipt from a prior committed transaction into the legacy view without changing delivery state. | `active_projection_requires_the_exact_settlement_receipt`, `projection_requires_settlement_to_commit_in_an_earlier_transaction` |

    `persist.rs::flush` writes the settlements and startup records. When
    `settle` advances to a queued follow-up, it retains the terminal result in
    history instead of writing a terminal latest row. Import the earlier
    result on its own evidence. `generation_model_projection_refuses_stale_ordinary_writes`
    also checks a newer generation present only in the legacy view.

    Pending proof whose exact terminal result has not arrived refuses activation;
    a retained terminal result that disagrees with proof also refuses it.
    The retention floor is the oldest generation in the full, ordered
    `delegations.data.results` array of that child's persisted legacy row for
    the same parent (`MAX_RESULT_HISTORY` entries). Only a missing result
    below that floor counts as evicted. Without that evidence a missing result
    is unproven, not pruned. A committed matching payload and report survive
    later eviction before activation. Proof received after eviction, before
    activation, must match the exact terminal result in the delivery snapshot
    to promote it. Other unknown snapshots carry a reason,
    `pruned` or `unproven`, and stay outside unread pages, active queries and
    parent wait counts. Do not reconstruct a missing result from proof.

    **Repair.** After activation, a recovery-only write may record late proof
    of the same pre-activation facts for one `delivery_unknown` generation
    with an `unproven` reason and a matching frozen terminal result. The store
    commits that proof with `repair_pending`, durable across restart. A pruned
    row never enters repair. The same import ID and generation key authorize
    one bounded transaction to promote that payload and report. Both sessions
    must still exist. Repair cannot
    reopen import, recreate a row, overwrite a live settlement, or reset an
    acceptance. Repeating it after a commit does not create another report.

    **Store tests.** Order writes by their commit receipts, without sleeps:
    `all_delivery_writes_respect_child_deletion` checks write-then-delete and
    delete-then-write for every child-bearing path;
    `mixed_acceptance_rolls_back_and_receipt_replays_after_delete` checks atomic
    refusal and read-only replay; `import_reconciles_proof_before_terminal_write`
    and `import_reconciles_terminal_write_before_proof` check both orders;
    `activation_distinguishes_pending_mismatched_and_pruned_proof` checks both
    refusals and the pruned disposition; `activation_skips_queued_child_without_session`
    checks the legacy queue and empty delivery state;
    `import_keeps_proven_report_after_silent_generation` checks both snapshot
    orders; `active_import_repairs_proven_snapshot_once` activates without proof,
    stages valid late proof for one frozen result, restarts, and repairs across
    acceptance and retry without repeating delivery.
    `activation_keeps_matched_report_after_eviction`,
    `pruned_snapshot_refuses_repair`, `activation_fences_late_import_writes`, and
    `acceptance_replay_checks_target_and_report_ids` cover retention, the repair
    boundary, the activation fence, and receipt identity.
    `activation_refuses_running_and_terminal_children_without_sessions`,
    `proof_after_eviction_checks_the_retained_snapshot`, and
    `active_projection_requires_the_exact_settlement_receipt` check admission,
    retained proof, and projection. `guarded_import_writes_refuse_a_missing_child_with_retained_rows`
    and `guarded_active_writes_refuse_a_missing_child_with_retained_rows`
    check the same child guard when the target records are still present.
  - *Tools* are defined in `broker/catalog.rs` (schemars); both Claude
    (`prompt`, `description`) and Codex (`message`, `task_name`) spellings
    are accepted and `mcp__fleet__`-style namespaces are stripped. Errors are
    `{ok:false,error:{code,message,retryable}}` with codes `invalid_request`,
    `not_found`, `conflict`, `capability_unavailable`, `route_unavailable`,
    `policy_blocked`, `capacity_exceeded`, `lifetime_limit_reached`,
    `depth_limit_reached`, `parent_unavailable`, `launch_failed`,
    `runtime_error`. Output pages are ≤ 64 KiB including the envelope.
  - *Injection.* The daemon gives every session whose harness reports
    `in_band_tools` a host bound to its id (`[daemon] delegation = true`, the
    default; `false` injects nothing and records nothing). A harness that can
    reach HTTP MCP (`mcp_http`) additionally gets the **per-session HTTP route**
    (`InjectedTools.http`): that is the only projection for ACP agents and the
    one that adds tools to a resumed/forked Codex thread (see §11).
  - *Codex resume.* `thread/start` declares the tools as dynamic tools;
    `thread/resume` and `thread/fork` accept no `dynamicTools`, but Codex
    persists the definitions and keeps offering them to the model on resume.
    So a Codex session always attaches the host (whatever the open kind) and
    serves any `item/tool/call` for a **current** fleet tool name; one for a
    name fleet no longer has, or with no host at all, is answered with a
    specific "fleet tool `X` is not available in this session" failure plus a
    `tool_unavailable` warning notice (never the misleading "no active
    session", which is only for a thread/session that is gone). The thread's
    `NativeRef.extra` records `dynamic_tools` (the declared names) beside the
    plugin fingerprint; a resume of a thread that has them adds no HTTP route
    (the route would offer every tool twice). A fork, and a row from before
    the record, cannot say whether the thread has them (unverified whether
    Codex carries them into a fork), so those keep the route, and the new
    thread's record starts empty. Limitation: tools fleet gains after a
    thread started are not visible to a resumed thread until a new thread
    starts (a plugin-driven rebuild or a session started afresh); adding them
    through the route would duplicate every existing name, because the route
    serves the full set.

### Limits

Everything that bounds what agents, delegation and sessions may do is an
**agent limit** (`fleet_core::limits::LimitKey`), adjustable while the daemon
runs and managed by a person from Settings > Limits in the app or `fleet daemon
limits` (§11). Each has one name everywhere (the `[daemon.limits]` key in
`config.toml`, the wire key, the CLI flag with `-`), a default and inclusive
bounds:

| Limit | Default | Bounds | Enforced in | Applies |
|---|---|---|---|---|
| `max_delegation_depth` | 10 | 0-32 (0: no delegation) | `broker/spawn.rs`, `sessions/create.rs` | at once |
| `max_tree_concurrency` | 64 | 1-1024 | broker admission (`State::pump`) | at once |
| `max_tree_delegations` | 4096 | 1-1,000,000 | `broker/spawn.rs` | at once |
| `max_tree_queue` | 512 | 1-65,536 | `broker/spawn.rs`, `broker/control.rs` | at once |
| `max_prompt_bytes` | 64 KiB | 1 KiB-1 MiB | `broker/args.rs` (`prompt_text`), merged follow-ups | at once |
| `max_queued_bytes` | 64 MiB | 1 MiB-1 GiB | broker byte budget (`State::queued_bytes`) | at once |
| `send_message_burst` | 10 | 1-1000 | `State::take_send_token` | at once |
| `send_message_interval` | 3 s | 100 ms-10 min | `State::take_send_token` | at once |
| `max_queued_messages` | 16 | 1-1024 | `State::push_mail` | at once |
| `notice_quiet` | 750 ms | 0-60 s | `broker/notice.rs` batching | at once |
| `notice_cap` | 2.5 s | 0-10 min | `broker/notice.rs` batching | at once |
| `max_live_sessions` | 256 | 1-8192 | `sessions/pool.rs` live-session pool | at once |
| `max_starting` | 16 | 1-1024 | `sessions/pool.rs` starting pool | next start |
| `idle_park_after` | 15 min | 10 s-7 d | `sessions/lifecycle.rs` idle scan | at once (next scan) |

- *Precedence.* The value in force is the one a client stored (`set_limits`,
  `kv` key `limits`, §5), else `config.toml`'s key, else the default; a reset
  forgets the stored value. fleetd never writes `config.toml`. `get_limits`
  says where each value comes from (`stored`, `config`, `default`) and, for a
  `config.toml` value other than the default, what a reset goes back to. A
  `config.toml` key set to the default reads as `default`: the table is parsed
  with serde defaults, so presence and the default are not told apart.
- *Bounds.* A value becomes a `LimitValue` only through `LimitKey::check` /
  `LimitKey::parse` (unit suffixes such as `64KiB`, `750ms`, `15min`), so
  nothing stores or applies an unchecked number. `set_limits` parses every
  change at the kernel boundary (`limits::LimitChanges`) and refuses the whole
  request, with `invalid_request` naming the limit and its bounds, for an
  unknown name, a repeated one or a value outside the bounds; nothing changes.
- *Who may loosen.* Only the person (§4, "Callers"). `set_limits` is a
  `Change`, so an agent may call it, but `LimitsService::apply` refuses the
  whole request with `unauthorized` when the caller is not the person and any
  change would loosen a limit (`LimitKey::loosens`): a larger count or size, a
  shorter `send_message_interval`, a longer `idle_park_after`, or forgetting
  a stored value when what then applies is looser. It compares what each
  limit is set to before and after (stored over `config.toml`, so
  `max_starting`, which applies at the next start, is judged by its next
  value, not its boot one), under the write lock, so a concurrent change by the
  person cannot turn a lowering into a raise. The notice-batching delays only
  delay notices and are open either way. An agent may always tighten.
  Clients never apply bounds of their own: the CLI and the app parse units
  (`LimitKey::parse_number`) and send a `LimitSetting` (a key and a number,
  unchecked), the app's inline check uses the min and max the daemon reported
  in `get_limits`, so an older client never refuses what a newer daemon
  accepts. A stored value outside a later build's bounds is dropped at boot
  with a warning. fleetd brings a `config.toml` value outside its bounds to the
  nearest bound at start (`LimitsTable::clamp_to_bounds`, one warning per
  value saying what it became), so no value a person wrote disables a limit
  (`send_message_interval = 0`) or overflows a timer (a huge `notice_quiet`);
  the notice timer's arithmetic also saturates. Programmatic configurations
  (tests) are not clamped, so they can use sub-second idle parking or a tiny
  byte budget.
- *Live.* Every reader takes the values in force from `LimitsService::current`
  (a read lock for a copy, at the moment it decides). They cannot read
  `config.toml`'s by mistake: `DaemonConfig::limits` is an opaque
  `LimitsTable` that hands the configured agent limits only to the service
  and exposes the rest as `Tuning`, and readers get `AgentLimits`. Admission
  reads the cap **under the broker's state lock** (`Inner::limits`): a
  `fleet_delegate` or `fleet_delegate_message` call awaits (planning, the
  tree's root) after its first read, and a cap read before those awaits could
  queue it under the old value until the next turn end. A change is written to
  the store before it takes effect, on a task of its own (a caller that goes
  away mid-change cannot leave the row and the values in force disagreeing),
  then reaches the next admission, message or check. Nothing admitted
  is undone: a lower tree concurrency stops no delegate (a tree may run above
  the new limit until its runs end; the pump admits only while `running <
  cap`), a lower live-session cap stops nothing and interrupts no turn (the
  pool grants again only once fewer than the new cap are held; idle sessions
  are parked only for a start that waits, as at any cap, so a much lower cap
  with a start waiting parks idle sessions, at most 16 at a time, until it
  fits), a lower queue or prompt limit keeps what is already queued. After every change the kernel resizes the live-session pool
  (`SessionManager::limits_changed`) and then pumps each tree's queue once
  (`Broker::limits_changed`, one pass over the trees on a person's action), so
  a higher limit of either kind admits waiting work at once rather than at the
  next turn end. The notice batching timer and the idle scan re-read their windows
  on each pass.
- *Restart.* `max_starting` sizes the starting pool when the daemon starts,
  so it applies at the next start (the pool could be resized live like the
  live cap; not done: nothing waits on it for long). Until then
  `get_limits` reports the chosen `value` and what runs (`running`), and the
  app and CLI say a restart applies it. `max_live_sessions` used to be in the
  same position; it is a counted pool now (`sessions::pool`), whose cap is a
  number compared at each grant, so it applies at once. The live cap still
  sizes the account-proxy tracker (§8) at start only, by one rule
  (`endpoints::tracked_sessions_for`): twice the live cap in force, at least
  4096 when `[gateway] tracked_sessions` is not set; an explicit value is kept
  when it is at least twice the cap and raised to it otherwise, with a warning
  (never shrunk). Known limit: a live cap raised above half the tracker's size
  without a restart lets the tracker's LRU drop the account records of the
  least recently active sessions (their next move lacks prior-account
  attribution) until the next start sizes it again; with the default tracker that needs a cap above
  2048.
- *Ratio to the live budget.* A tree pins at most `max_tree_concurrency`
  busy turns (see "Sharing the daemon"), which only leaves room for everyone
  else while it is well below `max_live_sessions`. The defaults keep a quarter
  (64 of 256; with the old default of 8 it was a thirty-second), so four busy
  trees can now fill the live budget where thirty-two could before; other
  trees' delegations beyond it wait queued for a live session (see "Slots"),
  and people's new sessions wait, ahead of them, for an idle one to park. **No combination of limits is refused** (owner
  decision: fleet does not stop a setting); only each value's own bounds are
  checked. A concurrency above a quarter of the live cap is allowed, and
  `get_limits` / `set_limits` carry an informational note saying what it
  costs (`LimitsInfo::notes`: a few busy trees can use every live session,
  and other trees' delegations then wait queued), which the CLI prints and
  Settings > Limits shows as a warning. The starvation tests in
  `tests/broker.rs` pin the quarter ratio explicitly.
- *Transport.* Both HTTP MCP transports (the endpoint and the per-session
  route) accept bodies of twice the largest `max_prompt_bytes` allowed
  (`fleet_core::limits::MAX_PROMPT_BYTES`), so a prompt at the limit reaches
  the tool and one past it gets the tool's own error, not a 413.
- *Events.* A change that stored or forgot something publishes
  `catalog_changed { kind: limits }` (§4); setting a value already stored, or
  forgetting one that is not, publishes nothing. An open Settings > Limits
  re-reads on it.
- *No MCP tool.* Limits widen what agents may do, so only a person changes
  them; agents learn the values in force from the errors that name them.
- *Not agent limits* (internal tuning, read once at start, `config.toml`
  only): `item_flush_interval` (transcript write coalescing),
  `blob_gc_interval`/`blob_gc_min_age` (storage housekeeping),
  `catalog_quiet`/`catalog_cap` (event coalescing for clients),
  `handoff_context_bytes` (the selected history a harness handoff sends; see
  §3 "Harness handoff records"). Also fixed:
  the hard ceilings of depth (32) and concurrency (1024; owner decision:
  fleet does not hold a setting back, and nothing is sized by the ceiling:
  the pump admits up to the limit in force, one job at a time, with no
  per-slot allocation; both ceilings are `fleet_core::limits` constants the
  daemon's clamps use too); the tool result page
  of `fleet_delegate_output` (64 KiB, Codex's tool result limit), listing pages
  (50 rows) and titles (80 characters), which shape tool output rather than
  limit work; the broker's internal bounds (rate-limit buckets kept, stop
  reasons' lifetime); and the `[daemon] delegation` switch, a feature toggle
  read when a session opens (depth 0 turns delegation off live).

## 10. Plugins (`fleet-plugins`, `fleet-daemon::plugins`)

Modelled on Canopy's capability packages. Plugins *and individual skills* are toggled per session at runtime,
from any provider format, and applied at the next turn boundary.

**Catalog and roots.** `AddPlugin { source: path | git url }` ingests a plugin in
any supported layout (Claude `.claude-plugin/plugin.json`, Codex
`.codex-plugin/plugin.json`, agent-plugins `plugin.yaml`, or Antigravity
`plugin.json` / `.antigravity-plugin/plugin.json`) into a **content-addressed immutable root**
`$FLEET_HOME/plugins/roots/<sha256>/` (read-only, atomic publish) and records
it in the `plugins` table with its inventory (skills, commands, agents, MCP
server names + transports, hook count). `AddMarketplace` ingests the plugins
it discovers in a marketplace repository. The catalog key is the
manifest name; re-adding replaces the entry and marks sessions that enabled it
pending. A new spelling of an existing name is rejected when only the letter
case differs. The stored root is pinned `catalog:<name>`.

The catalog uses the existing Claude, Codex or source layout when a plugin
also has an Antigravity manifest. Native-only Antigravity plugins list skills
that pass the copy projection, including a sole case-variant `SKILL.md`, but do not offer
commands, agents, hooks or MCP servers. Only Antigravity sessions load them;
other harnesses skip them with a warning, without dropping compatible plugins.
Marketplace discovery prefers agent-plugins source roots over generated
copies. An explicit Claude marketplace list supplies the roots when no source
roots exist and limits additional native candidates to listed paths. Without a
list, discovery checks for native roots at the top level and under `plugins/`.
An authored `plugins/` source takes priority over a matching generated Claude
copy that also has a native manifest. Fallback discovery does not treat manifest
directories as plugin roots. A standalone plugin is read from its own root if
there are no marketplace entries. Each candidate is validated independently.
JSON manifest skill discovery reuses one directory index per root.

`PluginEntry` and `PluginPreview` keep `layouts` limited to `claude`, `codex`
and `source`. A root with a native Antigravity layout includes `agy_layout: true`;
the field is omitted when false and defaults to false when absent. A native-only
root has `layouts: []`. Older clients can read the entry and ignore the new
field. Catalog requests accept sources or names, not entry or preview DTOs.
The daemon uses its stored entry to reconstruct the layout for a session.

**Built-in fleet skills (opt-in).** `fleet-tools` bundles `skills/fleet-cli`
and `skills/fleet-mcp`, including reference files, with `include_bytes!` from
those source files; there is no maintained copy. A retained contract compares
the shipped directories byte for byte with `skills/` and checks a default
session receives no roots. The manifest version carries the crate version and
fleet build id (injected from fleetd's binary identity); the root content hash
also changes whenever a skill changes.
An additive `PluginEntry.builtin` flag identifies build-owned entries in the
CLI and GUI catalog; `source` remains the published root path, so older clients
can still decode listings. Startup ingests and pins the embedded payload before
sessions are restored, replacing an older root through the normal catalog path and
bumping the generations of selections that enabled it. Unchanged startup does
not rewrite the entry. Startup writes are part of the initial snapshot and
queue no catalog invalidation before clients connect. Thus resumed sessions use the new effective roots and
Codex capability transitions, without mutating roots a harness still uses.
Updates re-read the embedded payload; removal and external replacement of
`fleet-tools` are refused, regardless of letter case. It remains available but off until selected per
session (`--plugin` or runtime selection) or as a project default. There is
no global default selection. The existing Claude, Codex (`$` skill invocation)
and plugin-capable ACP injection paths apply; the plugin adds no MCP servers.

**Managing the catalog** (`fleet plugins` is the `fleet plugin list` shorthand;
the GUI's Plugins page and `fleet plugin ...` are thin clients of these; each is a separate request, named in the `Welcome`
manifest, so a client only calls what the daemon serves):

- `PreviewMarketplace { source }` reads a marketplace and answers what
  `AddMarketplace` would add, without touching the store or the catalog: per
  plugin the inventory and an effect against the catalog (`new`, `unchanged` —
  same content id, `replaces`), plus the directories that looked like plugins
  but could not be read or share a manifest name, with the reason. All candidates
  with a shared name are shown as skipped, not offered for selection. The content id
  comes from the pure `PluginRef::for_files`, nothing is published. A repository source is
  cloned into the scratch directory and discarded, so preview-then-add fetches
  twice; that is the price of keeping no daemon-side staging state.
- `AddMarketplace { source, only }` adds only the plugins whose manifest names
  are in `only` (empty: all). Atomic: a name the source does not hold fails the
  request, naming it and what the source provides, before anything is
  published. If selected candidates share a manifest name, the request
  reports the conflict and leaves the catalog unchanged. A daemon that lists
  `preview_marketplace` honours `only`; an older one would ignore it and add
  everything, so `Client::add_marketplace_only`
  refuses to send a non-empty `only` to one that does not.
- `UpdatePlugin { name }` re-reads the plugin from the source it was added from
  (a folder again, a repository cloned again; a marketplace's plugin was
  recorded as the marketplace's source joined with its own sub-directory, so
  this works for it too) and replaces the entry. `changed` is "the content id
  differs"; sessions that enabled the plugin are marked pending only then.
  A local add records the canonical path of the chosen directory or marketplace
  root. A refresh requires that root to remain canonical and checks every
  directory below it. For older entries without a root, it checks the recorded
  plugin path instead. If the recorded root or path now resolves elsewhere,
  fleet refuses the refresh before ingestion. The catalog and stored roots stay
  unchanged. Fleet refuses a source that now provides another plugin name
  (adding it would leave this entry stale and create a second one).
  `Client::update_plugin` falls back to add-the-recorded-source
  for daemons without the request.
- `ListPluginUsage` answers, in one pass over the stored selections, where each
  selected plugin is used: project defaults (ids), sessions (newest
  `MAX_USAGE_SESSIONS` ids), and exact session totals including how many have
  a live harness. A switched-off skill of a plugin that is not enabled is not
  usage. It exists so removal can say who is affected before it happens
  (`RemovePlugin` itself is unchanged: live sessions keep their loaded roots
  until their next turn).

Clone failures are reported as `cloning <url without credentials>: <git's own
message>`; the scratch path and the command line never reach a client.

**Selection model.** A selection is *enabled managed MCP servers* + *enabled
plugins* + *per-plugin disabled skills* (`fleet_core::plugins::PluginSelection`;
skills default on when their plugin is on; the `skill` part of `plugin:skill`
names a skill, command or agent, which Codex's layout turns into skills anyway).
Stored in `plugin_selections` per session and per project (the default for new
sessions; `CreateSession.plugins`/`.disabled_skills` and `.mcp_servers` override
their respective parts independently) with a generation that moves on every
change. `GetSessionDetail.plugins` and `session_plugins` events carry it plus
`pending` (a live harness still runs an older generation). Old-shape
`SetSessionPlugins` and `SetProjectPlugins` writes leave managed MCP choices
unchanged; an explicitly present `mcp_servers` list replaces them.

**Effective roots.** What a harness loads is derived per plugin, per selection
(`fleet_plugins::build_effective`): read the stored root in the layout nearest
the target, remove the switched-off members (and prune explicit manifest
lists), strip MCP declarations, project to the target layout (Claude↔Codex↔Source
projections are pure functions over `BTreeMap<RelPath, Bytes>`), publish.
Pruning keeps files and declarations of separately selected nested skills.
Native pruning and Antigravity projection use the same skill discovery rules.
Antigravity validates each plugin before copying it and leaves out MCP
configuration files regardless of the source layout. It collects MCP file
exclusions from the original files before pruning disabled members. It compares
MCP reference paths without regard to ASCII letter case, refuses non-ASCII paths,
and rejects references to skill markers. A selection with conflicting
plugin folder names fails instead of choosing one by order. The
result is content-addressed too, so identical choices share one directory across
thousands of sessions. Plugin MCP servers never enter an effective root or a
harness config file: the daemon hands them to the harness as
`SessionSpec.mcp_servers` (`plugin-<plugin>--<server>` keys; `${CLAUDE_PLUGIN_ROOT}`
is the plugin as authored, i.e. the stored root, so a skill toggle does not look
like a change of the MCP set; secrets only in memory/env as for every other MCP
server). The stored (catalog) root is a verbatim copy of the source, MCP files
included, inside the 0700 data root; harnesses are only ever pointed at
effective roots.

Codex's `features.plugins` follows the effective plugin roots, not the applied
fingerprint. An MCP-only selection therefore does not load the person's own
Codex plugins. A plugin selection that materializes no roots or plugin MCP
servers contributes no plugin fingerprint, at open or at the turn boundary.

**Settle at the boundary.** Changing a selection persists it and bumps the
generation immediately; a running turn is never touched. Right before the next
turn starts, the session actor materializes the stored selection and brings the
harness up to date (`sessions/plugins.rs`): `HarnessSession::apply_plugins`, or,
when the harness answers `Unsupported`, park + resume with the new set in the
`SessionSpec` (restart + resume). A session that is busy with background work
or cannot resume keeps its old plugins and emits `plugins_deferred`. The
managed MCP checks for Claude are described below.
The one thing that does *not* wait for the boundary is the list of skills and
commands the composer offers (§7): it follows the stored selection at once, so
a skill switched off disappears from the `/` menu when it is clicked, not when
the harness catches up. The overlay and namespace ownership consider only
plugins compatible with the harness. Cached reports are keyed by whether the
live harness loaded roots. A parked session looks up that key using its
compatible selection, not just whether it selected any plugin.

| Harness | Mechanism | Verified |
|---|---|---|
| Claude Code | Launched with `--plugin-dir <link>` per enabled plugin, where each link is a symlink in the session's **link farm** (`plugins/live/<digest>/<plugin>` → content-addressed root). A change re-points links (atomic rename; a switched-off plugin points at an empty stub root) and sends the control request `reload_plugins` (`add_plugins` for links the process has not seen). A changed plugin-MCP set needs a restart + `--resume`. | Live against 2.1.316: `reload_plugins` re-reads `--plugin-dir`s (skill removed, link re-pointed, link removed, link re-added), `add_plugins` loads a new directory; end to end in `tests/live_plugins.rs` |
| Codex | `selectedCapabilityRoots` + `features.plugins=true` on `thread/start` (roots are Codex-layout, MCP stripped; the user's own `~/.codex` plugins also load for these threads). `thread/resume` cannot change capabilities, so a changed selection is Canopy's **capability transition** at open: `thread/start` with the new roots, the old thread's model-visible history replayed with `thread/inject_items`, the new thread id becomes the session's native ref. The applied fingerprint lives in `NativeRef.extra`. | `crates/fleet-harness-codex/tests/live.rs` (roots + transition), `crates/fleet-daemon/tests/live_plugins.rs` |
| ACP | `_meta.claudeCode.options.plugins` on `session/new`/`session/load` for `claude-agent-acp` (`AcpAgentConfig::claude_code_plugins`); for `agy` (`AcpAgentConfig::agents_dir_plugins`) a read-only per-selection copy in `.agents/` passed as `additionalDirectories` on `session/new`/`load`/`resume` (§7, Antigravity preset). A change is a new `session/load` or `session/resume`. Other agents: `plugins_unsupported` warning. | mock agent; `agy` 1.5.13 lists the copied skills at `session/new` (live, phase 09) |

Pins and GC: a session's `PluginLease` pins the effective roots it uses
(`session:<id>:<n>`), re-pins on a change (new roots first) and releases them,
and removes its link farm, when its harness is gone (`Admitted::attach`).
`PluginService::start_gc` checks roots every `gc_interval` (10 min by default).
Fleet keeps a root with no pins until its modification time is at least 24 hours old by default.
The `[daemon.plugins] gc_min_age` setting controls this minimum age.
A path in a prompt does not pin the root. Never write
to `~/.claude` or `~/.codex`.

### Importing from another tool (`fleet-import`, `fleet-daemon::import`)

"Import from Canopy" is the first of a family. The flow is **sources → items → plan →
apply**:

1. *Detect* (`DetectImports`): the data roots of a tool on this machine
   (Canopy: `~/.canopy`, `-rc`, `-dev`, `-internal` and the `.unstoppable-code*` names,
   `$CANOPY_DATA_DIR`, plus any root the caller names), each with approximate
   counts from index files. A root is an install only if it holds one of
   Canopy's own files. Electron's `Application Support` directory and the
   `*-secure` directories (encrypted secrets, MCP OAuth tokens) are never read.
2. *Scan* (`ScanImport`): a synchronous, read-only reader (`ImportSource`)
   turns a root into `SourceItem`s, each with a stable id, facts and notes for
   display, and an `Intent` (what fleet must do). The daemon judges every item
   against fleet (new, already imported, conflict, unavailable) and answers an
   `ImportPlan`. Formats are read tolerantly: unknown fields are ignored, a file
   of an unknown `version` or a malformed one becomes a note naming it and
   never a failed scan, and a list drops only the elements that do not parse.
3. *Apply* (`ApplyImport`): the caller names item ids, never data. The daemon
   reads the source again (the reader's result is kept per root, see "Cost"
   below), judges again and executes each item on its own through the
   services every interface uses, answering one result per id in request order
   (`Imported | AlreadyImported | Skipped | Failed | WouldImport`). A failure
   (a clone that cannot be made) is a message on that item; the batch goes on
   and a retry is safe. Applies are serialized, `dry_run` changes nothing and
   the source is never written to. An interface that shows progress applies one
   item per request (`Client::apply_import_stepwise`; skills go together, since
   they share a plugin).

**Cost.** An interface that shows progress sends one `ApplyImport` per item,
so everything an apply does per request is paid once per item. The reader's
result for a root is therefore kept for a short while (`ImportService`: keyed
by source and root, valid while the index files it was read from have the same
size and mtime and it was used in the last two minutes; `ScanImport` always
reads afresh and refreshes it), fleet's own view is indexed once per request
(a project by checkout and by normalised remote in hash maps, not a scan that
allocates per project), and a checkout's `origin` is read from its git config
file directly (`fleet_git::attach::read_origin_url`; a config with includes,
or a layout it does not understand, falls back to `git config`), not by a
35-60 ms process each. Measured numbers: `docs/perf/import.md`.

**Item kinds and how they land in fleet**

| Kind | Becomes | Notes |
|---|---|---|
| Project | `AddProject` (`ProjectService::add`, with an idempotency key) | A checkout the user made is mirrored (`Local`, `local_repo` set). A clone Canopy keeps inside its own data directory becomes a **`Remote` project on its `origin`** instead: mirroring that folder would make the mirror's `origin` a private path that stops updating. The mapping is one function (`import::plan::managed_clone`): the project is added with `AddProject{source: Remote, seed_from: <Canopy's clone>}` (section 6, "Project add from a local clone"), so the mirror is built from Canopy's clone, nothing is downloaded, its `origin` is the real remote and Canopy's clone is only read (the plan says "Seeded from Canopy's clone (no download)"). The clone is **not** kept as the project's `local_repo` (`ProjectService::add_imported`): fleet lists worktrees of, attaches from and runs git in `local_repo`, and none of that may touch a clone that belongs to Canopy. Reading it is all that happens, and the hard-link clone's only trace is the raised link count of its object files (metadata, not content). If the seed cannot be used, whether because it changed since the scan or because it is a partial clone (`--filter=blob:none`, section 6), the repository is cloned from the remote and the item's notes say so. `ImportService::seeding_supported` is the single switch, derived from the `add_project.seed_from` manifest feature, and the plan only promises what the daemon can do (without it: "Will clone from <url>"). Without an `origin` the clone is mirrored, with a warning. A repository whose checkout is gone but whose manifest records a URL is cloned from it. Already in fleet = the same checkout path, or a `Remote` project with the same normalized URL. Credentials in remote URLs are dropped. A multi-repo workspace becomes one project per repository (the synthetic `__workspace_root__` repository and `temporary` combinations are skipped); cowork workspaces have no git and are not imported. |
| Worktrees (option) | `AttachWorktrees` (with each worktree's label) | Canopy's worktrees are **not** attached. They live in its data directory (`workspaces/<id>/worktrees/...`), so a fleet session in one would write into Canopy's data and add commits to Canopy's clone, and Canopy would see its worktree changing under it. The reader recognises them (a worktree whose directory is, or cannot be shown not to be, inside the data root) and the item carries a note saying how many were left out and why; the project is imported without them and the user creates worktrees from fleet. The option and the attach path stay for sources whose worktrees are the user's own. Nothing scans the user's repository and fleet never mutates the checkouts. **Canopy's worktree `label`** (its user's name for a worktree, `WorktreeData.label`) comes along as fleet's `Worktree.label`, fitted to fleet's rules, in two read-only ways. The reader puts it on each worktree it does offer (`ProjectIntent.worktrees: [{path, label}]`: a checkout outside Canopy's data directory), and **attaching any checkout Canopy knows** takes it too, however it was attached (`fleet wt attach`, `attach --all`, the app's scan results, an import): the daemon looks the canonical path up in the labels of Canopy's installs (`fleet_import::ImportSource::worktree_labels`, which opens only the workspace index and the `worktrees.json` files, never the secure directories), kept in memory for ten seconds and after that until a `stat` of those files says they changed, so an attach of a thousand paths costs a hash lookup each and a machine without Canopy a handful of `stat`s now and then (`worktrees/hints.rs`). The lookup is on by default and needs no setting; `[daemon] canopy_roots` names the install directories to read instead of `$HOME/.canopy*` and `$CANOPY_DATA_DIR` (an install elsewhere; tests), and an empty list turns it off. It is **best effort** (an unreadable file, no install or an unfit label is no label, never a failed attach) and **only for a row fleet creates**: an already-attached worktree keeps whatever label it has, so a label the user set in fleet (or cleared on purpose) is never overwritten by Canopy's, on re-attach or re-import. The practical case is a Canopy worktree of the user's own checkout: it appears in that checkout's `git worktree list`, so a scan lists it, and attaching it keeps the name Canopy showed. |
| Marketplace | `AddMarketplace { Git }` | Only `github` marketplaces (every plugin of the repository); never pre-selected. Provider-local (Codex), built-in and curated marketplaces have no portable source and are summarized in one note. |
| Plugin | `AddPlugin { Git { url, rev, subdir } }` | The plugins the user selected in Canopy (globally and as project defaults), resolved through Canopy's plugin cache; unresolvable ones are listed as unavailable. Which plugins are *on* by default is not carried over. |
| Skill | a **wrapper plugin** | Below. |
| MCP server | a **managed MCP server** | Config only; every credential slot starts `unset`, OAuth uses scanned public client settings and needs sign-in. |
| MCP migration | a **managed MCP server**, replacing an importer-owned `canopy-mcp-*` wrapper | Explicit selection; server insertion, project/session selection rewrites and plugin catalog deletion commit in one transaction. |

**Standalone skills are wrapped in local plugins.** The importer synthesizes
skill plugins under
`$FLEET_HOME/imports/<source>/<plugin>/`: `plugin/` is an ordinary
Claude-layout plugin (a manifest and `skills/<name>/` copied byte for byte
from the source), and `import.json` is the importer's
ledger (the item ids the plugin holds). The directory is plain data the user
can read and edit, and the catalog entry's source is the `plugin/` path, so
`fleet plugin list` shows where the plugin came from. fleet **copies
content**: nothing refers to the other tool's files afterwards.

* One wrapper plugin per skill *source* (`canopy-custom-skills`,
  `canopy-skills-<owner>-<repo>`). The name is injective in the source id: the
  plain form is used only when it is lossless (an owner of lower-case letters
  and digits, a repository of those and hyphens), otherwise a hash of the id
  follows (`github:a:b-c` and `github:a-b:c` both slug to `a-b-c`). Skills
  selected later join the same plugin without removing the earlier ones (the
  tree accumulates; a lost tree is restored from the catalog's copy). A skill
  that cannot be read (a symbolic link, whether the skill folder, the folder
  above it or a file inside, or a file over the plugin size caps) fails
  alone; the reader lists a linked skill as unavailable and the staging step
  refuses it again.
* A name already in the catalog that the importer did not create is a
  **conflict**: the item is skipped with a reason and the plugin is never
  replaced. "Already imported" needs the ledger and the catalog entry.
* Enabling is the user's call (`fleet project plugins`, `fleet session new
  --plugin`); an import adds to the catalog only.

**MCP servers are managed records (§10a).** Each Canopy configuration becomes
one server with a bounded, deduplicated fleet slug, a description, transport and
public auth settings. Import uses `McpServerService::put` with
`source: import {tool: canopy, item: <source item id>}`. That provenance identifies
an already imported server; a name occupied by a user server is a conflict and
is never replaced. New imports add catalog entries only; enable them per project
or session afterwards.

**Secrets are never copied.** Every environment value, HTTP header value and
bearer token becomes an unfilled `SecretSlot`, even when the original looks
innocuous. OAuth keeps only its public client id, scopes and a vendor's fixed
loopback callback; the client secret is unfilled and Canopy's sign-in is never
imported. Authorization/token endpoint overrides are omitted with a note. Fleet
owns sign-in and injection for the resulting server. The person supplies values
with `fleet mcp-server secret set` or signs in with `fleet mcp-server login`.

The reader redacts credential-looking arguments before building an item: secret
flags (`--token x`, `--key x`), `--flag=x`, secret assignments (including shell
strings), header flags and known token formats. Short words `key`, `auth`, `pat`,
`cookie` and `session` match whole segments; `--key-file` and `monkey` remain
ordinary config. Such an item is **unavailable** because arguments have no secret
slots: add it manually with credentials in environment slots. URL userinfo,
query and fragment are removed, including URLs in arguments and repository
URLs (an SSH login is retained). Malformed-input diagnostics report positions,
never serde messages that might quote values. Nothing that leaves the reader,
including a plan or debug output, contains a credential value. Canopy's secure
directories and token files are never opened.

**Earlier MCP wrapper plugins migrate explicitly.** A read-only scan of fleet's
`imports/canopy/<plugin>/import.json` ledgers offers an `mcp_migration` item for
each importer-created `canopy-mcp-*` wrapper, paired with the scanned source
configuration named by the ledger. Auth comes from that scan; a missing source
configuration makes the migration unavailable (auth unknown). The wrapper's
`.mcp.json` supplies the transport: a whole-value `${FLEET_MCP_X}` becomes
`ref(env:FLEET_MCP_X)`, and `Authorization: Bearer ${FLEET_MCP_X}` becomes a
bearer slot. Embedded placeholders such as `Basic ${...}` or a placeholder in
an argument are unavailable, leaving the wrapper and selections intact.

Applying a migration rechecks importer ownership, then holds the per-server
lock and shared selection lock for one store transaction: insert the managed
server, replace the enabled plugin with that server in every project default
and session selection (bumping generations), and delete the plugin catalog
entry. Events, pending session marks and catalog unpinning follow the commit.
A failed transaction changes nothing; retries are safe. Live sessions apply
the change at their next turn boundary, and `dry_run` changes nothing.
Unselected wrapper plugins keep working.

*Not imported yet (the item kinds are open):* chats and transcripts,
account-proxy and endpoint settings (`accountProxy*` in Canopy's preferences;
the credentials are in its secure directory), default plugin selections,
automations. A new kind is an `Intent` variant, an `ImportItemKind` and one
executor arm.

## 10a. Managed MCP servers (`fleet-daemon::mcp_servers`)

Managed MCP servers are first-class daemon catalog records, separate from the
plugin catalog. A record is keyed by a lower-case slug of at most 64 bytes
(`fleet` and the `plugin-` namespace are reserved) and stores an optional
description, a `stdio { command, args, env }` or streamable `http { url,
headers }` transport, `none`, `bearer` or `oauth` auth, its `user` or `import`
source, and a revision. A URL with userinfo, a query or a fragment is refused.
A write (`put`, a secret set) also refuses a dot segment or encoded dot in the
URL path, an OAuth client secret without a client id, and, for an OAuth server,
any URL the gateway's MCP route cannot carry (`fleet_gateway::validate_mcp_upstream`,
the check route registration runs). Stored rows are read with the older rules,
so a row saved before a rule existed still loads.
Commands, arguments and URLs are configuration and are shown; credential
values never enter the record.

Each environment variable, HTTP header, bearer credential and OAuth client
secret is a `SecretSlot`: `unset`, a person-managed `ref(SecretRef)` (`env:`,
`file:` or `keychain:`), or `stored`. A stored slot has no caller-chosen id;
fleet derives its vault key from `mcp-value/<server>/<slot>`, sealed like
every vault entry (section 8, "Sealed vault records"), so a stored value needs
the OS keychain; `env:` and `file:` references do not. Secret writes and
clears carry the current server revision and bump it, just like config edits.
`put` can preserve an existing `stored` marker but cannot create one; only
`set_mcp_server_secret` supplies a value. Readiness is derived from slots
(`ready`, `needs_value` or, for OAuth, `needs_sign_in`).
The CLI reads a value for `secret set` from one stdin line and never accepts it
in argv or prints it. `edit` reads then writes with `expected_revision`; a
concurrent edit is returned as a conflict and is not retried.

**Selection and static injection.** Managed server names are part of
the project defaults and per-session selection. `fleet project plugins` and
`fleet session plugins` patch them with `--enable-mcp` and `--disable-mcp`;
`fleet session new --mcp-server` supplies an independent session override, and
without it the project default applies. Fleet configures Claude's managed servers separately from plugin MCP servers.
A running Claude session keeps its managed MCP servers until its next open, also after a catalog removal, a cleared credential, or a per-session disable.
If Claude already inherited a variable, an added `env:` credential reference for it takes effect at the next open.
Fleet reads the selection at open or settlement. For Claude, Fleet refuses the send if it cannot read the selection during settlement. The send fast path skips this read.
For revoked admission, Fleet restarts Claude if teardown succeeds and the session can restart. Otherwise Fleet refuses the send.
Fleet starts each admitted managed stdio server with a minimal safe environment and that server's configured assignments.
Fleet checks a 60-second deadline for managed stdio calls. Managed servers in a session share capacity for calls and cancellations. A stalled pipe write can delay completion in that session, including cancellation on another server, until the write times out and Fleet closes the connection. Other sessions are unaffected.
The Claude help probe and sessions that do not select a server keep their existing environment inheritance.
A process running as the same user may be able to read a server process's environment.
A successful orderly close confirms that the managed server exited. Fleet returns an error if it cannot confirm exit.
If the driver fails to open after managed servers start, Fleet does not record an unconfirmed exit.
After the daemon restarts, Fleet does not remember an unconfirmed managed server exit.
After a hard daemon crash, a server that ignores stdin EOF may survive; the orphan registry reports survivors and does not signal saved PIDs.
For Codex and ACP, the actor appends managed specs to plugin MCP specs at open and at the next-turn boundary. Stdio values
reach the child environment, while HTTP `none`, bearer and other static headers
are sent directly to the configured URL. An unset or unreadable slot, or a
removed catalog entry, is skipped with an `mcp_server_skipped` notice; the turn
still runs. The applied fingerprint includes each server name and revision, so config
or secret readiness changes mark sessions that enable the server pending and
reach them at the next boundary. Removing a server scrubs its name from every
project and session selection in the same store transaction. An empty managed
server selection short-circuits before a catalog read, so unused sessions pay
no per-session cost.

**Injection (Phase 03).** Claude receives admitted stdio server names and MCP messages on the SDK channel.
Claude sessions do not use managed HTTP MCP servers. The following delivery modes apply to Codex and ACP.

| Server | What the harness receives |
|---|---|
| Stdio, any supported slots | MCP stdio config; resolved values in its environment |
| HTTP with no auth, bearer or static headers | MCP HTTP config for the configured URL, with the resolved headers |
| HTTP with OAuth | MCP HTTP config for that harness's loopback gateway route, authenticated by the route token; fleet adds the access token and configured headers |

The configured URL string is the OAuth route's binding and token-set target;
a textual URL change, including a path-only change, signs out and invalidates
routes for the old target. The route details are in §8. A server that needs
sign-in or has an unfilled value is skipped with a session notice.

**OAuth ownership and challenge suppression (D4).** Fleet owns sign-in for managed HTTP servers.
Only harnesses that accept managed HTTP servers receive a session route.
The harness receives only the loopback route and its route bearer, never the provider access or refresh
token, a configured static header, or a credential in its environment/config.
The route never forwards upstream `WWW-Authenticate`, on any status, and
returns a fleet JSON sign-in message for upstream 401/403. It also refuses
route-local `/.well-known/oauth-*` requests, so Codex and ACP cannot
start their own OAuth flow against the proxy. A server is not authenticated a
second time by a harness.

**Shared OAuth component (D5).** `fleet-oauth` is a headless library with no
`fleet-daemon` dependency. It owns PKCE S256, state, the loopback
callback and paste URL parser, protected-resource and authorization-server
discovery, dynamic client registration, code exchange, refresh and revocation.
It requires PKCE S256, validates the issuer and callback issuer when advertised,
and checks/pins discovered endpoint addresses to prevent DNS rebinding. Protected
resource metadata must name a `resource` that equals the server URL or covers
it. Its path has no query, empty (`//`) or dot segment, even for an exact match.
To cover the server URL, it has the same scheme, host and port, and a path that
is a whole-segment prefix of the server URL's path (`/` covers `/mcp`; `/mcp`
does not cover `/mcpx` or `/other`). A covering resource must come from its own
RFC 9728 well-known URL, so a tenant on a shared host cannot widen the token
audience to the origin. Slack's hosted server publishes its bare origin for
`/mcp`, from the root well-known URL. The advertised identifier, verbatim (no
`/` added to a pathless origin, because exact-match servers refuse it), is the
RFC 8707 `resource` sent in the authorization, token and refresh requests, as
the MCP TypeScript SDK and Canopy do. A stored record from before this rule
holds the canonical form and still restores. Canopy accepts any same-origin
path, fleet only a covering one. Scopes follow the MCP authorization spec:
configured scopes, else the challenge's `scope`, else the protected resource's
`scopes_supported`, else the request has no `scope`. The authorization server's
scopes are never a fallback. Advertised scopes must be RFC 6749 scope tokens
(no empty entry, at most 64 and 2 KiB after repeats are removed), else
discovery fails with a value-free reason. A discovery error names the failed
step (server URL, initialize probe, protected resource metadata, authorization
server metadata, OAuth endpoints) with a value-free reason. Token endpoint 5xx responses
are transient even when their body names a terminal OAuth error; malformed or
overflowing expiries are rejected. The TLS trust configuration is cached once
per process. Errors
are typed and do not carry response bodies or tokens. The Canopy-cloud plan's
`fleet-canopy` crate should adopt this shared component for PKCE, callback,
discovery and token operations, and use the fleet vault as its token store,
rather than implementing those pieces again.

**Sign-in and token life (D6).** `fleet mcp-server login <name>` asks the
daemon to start an attempt; the daemon returns an attempt id, authorization
URL, exact redirect URI and expiry, but the CLI opens the browser (or lets a
headless user paste the callback URL). The sign-in methods are the person's
unless `[mcp_servers] agent_sign_in` lets local agent sessions call them
(§4, "Callers"); sign-out stays the person's. There is one attempt per server, it
expires after ten minutes, and a new attempt replaces it. Active and retained
attempts are capped at 256 globally and eight per server; completed results are
pruned oldest first, with one maintenance task enforcing the ten-minute TTL.
A malformed or mismatched callback receives a 400 page without consuming the attempt, and
a malformed or stale pasted callback can be retried. Client disconnection
cancels only its wait. Kernel shutdown cancels uncommitted attempts under the
server commit lock, preserves committed sign-in success, and closes listeners.
It stops admitting refresh jobs using the same shutdown token as the other
services, then drains in-flight exchanges through their existing 15-second
request timeout. A completed refresh retains its replacement in the private
grant record for queued sign-out and persists it during shutdown without
publishing a gateway credential or scheduling more work. Persistence uses the
existing three-write limit inside the drain; exhaustion logs a structured error
naming the server and lets shutdown finish. After active refreshes drain,
shutdown also flushes grants awaiting a delayed persistence retry under their
server locks, using only their remaining write attempts.
A URL or revision
change, server removal or sign-out cancels the attempt. The grant is committed
only when the attempt's revision and exact configured URL string still match.
The registration cache is keyed by authorization-server issuer and exact
redirect URI, so a changed ephemeral redirect registers again. No discovery
or token network call happens at daemon startup. An unreadable or newer-format
token record, corrupt watermark or corrupt catalog row disables only its server;
startup logs the problem and preserves the stored file for repair or upgrade.

The token set, including access/refresh tokens and client registration, is
stored only in the vault under `mcp-oauth/<server>` as 0600 files inside the
private 0700 vault directory, sealed with a key in the OS keychain (section 8,
"Sealed vault records"). A plaintext or `v1` file from an earlier daemon is
sealed as `v2` at its first read. When the keychain is unavailable or locked, sign-in is refused
before its browser step, and a stored grant is not read but kept; both show as
`signed_out` with reason `storage_unavailable` until a pending prompt is
answered, the next sign-in or the next start. OAuth token records have a bounded 1 MiB size allowance, while generic
secret slots retain their 16 KiB cap. The catalog, events, protocol results and
`McpServerEntry.auth_state` contain no token. Unknown auth states and sign-out
reasons decode conservatively for older clients.

The daemon schedules refresh at 80% of a token's lifetime, no sooner than ten
seconds after the previous refresh. Transient failures retry with 30-second to
ten-minute backoff, including after access-token expiry; the refresh grant is
kept while the expired bearer is never served. A restored expired record is
refreshed shortly after startup without doing network work during boot.
Terminal refusal, explicit sign-out, a configured-target change or exhausted
recovery or storage retries invalidate the grant. A terminal refusal attempts
both a durable non-secret denial and vault deletion independently, so either
success prevents that sign-in from returning on restart. Failed denial writes
and their vault cleanup are retried by maintenance. A refreshed grant whose
vault write fails stays in memory during bounded persistence retries.

A token without an expiry is refreshed only after an upstream 401. An upstream
401 (never a 403) schedules at most one refresh for that generation; three
consecutive rejection-triggered refreshes without a successful upstream
response exhaust recovery and require a new sign-in. A successful response for
the current generation resets that streak. The request itself receives the
fleet 401 response. The credential cell holds a prepared sensitive header,
rebuilt only on install or rotation; the gateway reads it synchronously without
cloning the token string, formatting a header or allocating a boxed future.

A session keeps its gateway route while the bound URL, configuration and
sign-in identity are unchanged. A new sign-in forces a harness restart, while
refresh rotation and a retry of sign-in with an installed grant keep the route
available. Committed auth changes announce the catalog even if selection
persistence fails; session propagation is retried. Sign-out stops local use
and best-effort revokes at the provider with a 15-second bound. A rotating
refresh that loses its sign-in is also revoked on a best-effort basis. The CLI reports whether the
provider accepted revocation and tells the person to revoke it there when needed.

**Stored values follow their target.** Replacing an HTTP URL (any textual
change: a spurious clear is harmless, a missed one is a leak), or a stdio
command or arguments, clears all fleet-stored slots for that server and deletes
their vault files once the new record is committed (a failed write never leaves
a `stored` slot without its value; a failed delete leaves only an unreferenced
file, logged). The person-managed `env:`, `file:` and
`keychain:` references stay in the config. A target change also removes the
associated OAuth sign-in. This prevents a value entered for one host or command
from reaching a different target.

**Plugin MCP servers remain plugin-owned.** The manager lists the plugin
inventory returned by `list_plugins` by plugin and server name and labels
each `from plugin <plugin>`. They have no managed-catalog revision or secret
slots and cannot be edited, signed into or toggled through `fleet mcp-server`;
`plugin-` is reserved so the two catalogs cannot collide.

The CLI group is `fleet mcp-server`, distinct from `fleet serve mcp` (which serves
fleet's own MCP tools). It ships `list`, `show`, `add`, `edit`, `rm`,
`secret set|rm`, `login`, `logout` and `status`, all with `--json`; `rm`
reports project defaults and session usage before removing the server. `login`
prints the authorization URL, opens it unless `--no-browser` is set, then
waits concurrently for the callback and a pasted callback URL on stdin. Its
JSON mode prints the start details before waiting and the typed result as a
second JSON line. Ctrl-C cancels the attempt. `logout` reports provider
revocation, and `status [<name>]` shows auth state and readiness. Project
defaults and session selections use `--enable-mcp NAME` / `--disable-mcp NAME`,
and `session new --mcp-server NAME` repeats to override project MCP defaults
for one session. Plugin-only selection replacements preserve managed MCP
choices.
No dedicated MCP catalog, selection or credential tool is added. The existing
`fleet_import_*` tools can create config-only records and apply explicitly
selected wrapper migrations (§10); editing configuration, choosing servers
and managing credentials otherwise use the CLI or desktop app.

## 10b. Canopy cloud and remote control (`fleet-canopy`, `fleet-daemon::canopy`)

Canopy cloud provides the web API and device relay.
Phase 01 adds sign-in, a sealed account key and sign-out with a best-effort revoke.
Phase 02 adds account reads and the app's Settings > Canopy page.
Phase 04 adds the Remote Control host described below.
The CLI manages the account and host. There is no MCP tool for these settings.
Decisions D1-D4 define the service boundaries.

**Where it lives (D1).** `fleet-canopy` is a library with Canopy's HTTP
protocol and no fleet state: the validated origin, the consent URL, and a typed
client for the code exchange and the revoke. It reuses `fleet-oauth`'s PKCE,
`State`, loopback callback server and HTTPS helper, and adds no dependency.
`fleet-daemon::canopy` (`CanopyService`) owns the sign-in, the key and the
account snapshot, and is the only part of fleet that calls Canopy. Clients
never call Canopy and never see a credential.

**The last committed change (`CanopyAccount.last_change`).** The answer of
`get_canopy_account` and `refresh_canopy_account` carries an additive record
of the last committed account change: `{seq, kind: signed_in | replaced |
signed_out, account?, previous?, at}`.
- `account` and `previous` are `{email, organization?}`, where
  `organization` is the personal organization's name, else the first one's.
- It is written only when a change commits: a sign-in, a replace (a sign-in
  over an existing account, whether or not it is the same one), a sign-out
  by request, or one the daemon makes itself (a refused key found by a
  refresh or by telemetry delivery, an unrecoverable credential rollback).
- It is never written for a pending or cancelled attempt, and a later
  pending attempt leaves it in place. So a client can name the account that
  committed even after a new sign-in has moved the state to `SigningIn`.
- It is in memory only, and `seq` starts at 1 in each daemon run. A client
  takes the first value it sees after connecting as its baseline, and shows
  only later increases: the app's account-change toast (plan phase 02b).

The change is announced with the existing `catalog_changed{canopy}`.

**The app's account-change toast.** The app re-reads the account (the cached
`get_canopy_account`, never the network) on every `catalog_changed{canopy}`,
whatever page is open. The first read from a daemon process (by pid and
start time) is its baseline, and so is a lower `seq`. A reconnect to the same
daemon keeps the baseline, so a change made while disconnected still toasts. Each later increase of `seq`
shows one toast, whoever made the change (the person, the CLI, an agent), so
an account change the person did not make is visible:
- "Signed in to Canopy": `{email} · {org}`;
- "Canopy account changed": `{previous} → {email} · {org}`;
- "Signed out of Canopy": `{previous} · {org}`.

A jump of more than one adds "(latest of N changes)". The toasts are fleet's
first `ToastStack` (`docs/design/feedback.md`): top right of the page area,
at most 3 cards, 6 s each, with the clock held while hovered or while no app
window is active.

**Sign-in is run by fleetd (D2).** The daemon holds the PKCE verifier and the
callback listener, exchanges the code and stores the key. The token never
crosses the socket, so a client can quit mid-sign-in. A client only opens the
URL the daemon returns: `fleet canopy login` prints it and opens it unless
`--no-browser` is given. The daemon does not open a browser itself, because a
daemon started by launchd or over SSH may have no GUI session.

**The flow.**
- The daemon listens on `127.0.0.1` at an ephemeral port and takes one callback
  on `/desktop-connect`. The redirect is `http://127.0.0.1:<port>/desktop-connect`,
  which Canopy's redirect rule accepts.
- Each attempt has its own S256 PKCE pair and a random `state`. A callback with
  another path or a different `state` is refused, and the wait goes on.
- An attempt lasts 10 minutes. One runs at a time: a new one replaces the one in
  flight, which answers `replaced`.
- After the code is exchanged, the key is committed to the vault. Only then does
  the browser get the success page.

**The result.** `wait_canopy_sign_in` answers `signed_in`, or one of `denied`,
`state_mismatch`, `expired`, `cancelled`, `replaced`, `exchange_failed` (with
the HTTP status when Canopy answered), `storage_unavailable` and
`storage_failed`. An answer with a usable key whose account facts cannot be read
(no `account.id`, malformed organizations or teams) is `exchange_failed`, and the
key is revoked. `fleet-canopy` hands it back apart from the error, which stays
value-free. A key equal to the one fleet holds is never revoked. Canopy web sends neither `denied` nor a mismatched `state`
today, so a person who cancels in the browser waits until the attempt expires.
While it waits, the CLI says "Ctrl-C to cancel".

**The headless path.** On a host with no browser, `fleet canopy login
--no-browser` prints the URL, and the person approves it in any browser. That
browser then cannot reach `127.0.0.1` on the daemon's host, so the person pastes
the address it failed to load into the waiting CLI. The client sends it with
`finish_canopy_sign_in`, and the daemon checks the path, the host and `state`
before it exchanges the code, exactly as for a real callback. A malformed or
mismatched address is `InvalidRequest` and leaves the attempt open. This needs
no change on Canopy web, which has no device-code flow.

**What the person sees.** Canopy's consent page always says "Connect <Brand>
Desktop", with the client name below it. Only the exact production origin
(`https://app.unstoppable.ai`) is branded Unstoppable Code, so that page reads
"Connect Unstoppable Code Desktop" with "Fleet" underneath. Every other origin
says "Canopy"; the CLI warns that it is not production and names the configured
origin before opening the page. The key Canopy web then lists is named "Fleet
(<host>)".

**Storage (D3).**
- The key is the vault entry `canopy/<origin key>/api-key`. The origin key is
  the host plus any non-default port for an https origin (`app.unstoppable.ai`,
  `127.0.0.1:3000`), and the same with an `http:` prefix for a loopback http
  origin (`http:127.0.0.1:3000`). So a staging key is never read for
  production, and http never shares https's key. The entry is sealed like the
  rest of the vault (§8, "Sealed vault records").
- The entry's value is `{key_id, token}`, and boot restores a sign-in only
  when its `key_id` matches the account snapshot's and the snapshot's origin
  is the configured one. A crash between the two writes therefore never pairs
  one key with another sign-in's account.
- The account snapshot is `kv` `canopy.account/<origin key>`. It holds only
  public facts: the origin, the key's id, the account, its organizations and
  teams, its capabilities, the telemetry policies and the sign-in time. It holds
  no token and no key. Refresh adds the entitlements and the persisted `expired`
  flag to the same public snapshot.
- Fleet's device id is `kv` `canopy.device_id`. Fleet mints it, and it is not
  Canopy desktop's.
- `start_canopy_sign_in` checks that the vault can write before the browser
  opens, and refuses with `storage_unavailable` if it cannot. So no key is
  minted that fleet could not keep.
- With no keychain (a Mac over SSH, Linux without an unlocked Secret Service) the
  vault refuses. Fleet never writes plaintext and never falls back to it.
- The commit is the vault entry, then the `kv` row. If the vault write fails
  after the exchange, fleet revokes the new key at Canopy and answers
  `storage_unavailable` (the keychain refused) or `storage_failed` (any other
  write error). Any failed write is treated as possibly partial: the previous
  record, read from the vault under the commit lock (never from memory), is
  put back byte for byte, or the entry deleted when there was none, and the
  new key revoked. Either way a previous sign-in survives a failed new one.
  Only when that restore itself fails does fleet abandon both records, sign
  out, and revoke both keys.
- A sign-in that replaces an earlier one revokes the replaced key, best
  effort, once the new one is committed. An exchange that finishes after its
  attempt was replaced, cancelled or signed out revokes the key it received.
- **Cleanup is reported.** The revokes of a sign-in's discarded keys (the
  replaced key, a new key fleet could not keep, both keys after a failed
  restore, a key with unreadable account facts) run together under the commit
  lock, before the attempt settles, so the result carries their outcome as
  `cleanup`: whether every revoke succeeded, the first error category, the key
  name "Fleet (<host>)" and the `key_id` of each key that may still be live.
  Each failure is logged at warn with only the `key_id`. The CLI prints the
  instruction to revoke those keys in Canopy web's API keys, under `--json` as
  `cleanup.instructions`. A late exchange's result is already settled, so its
  failed revoke is only logged. Holding the lock means a sign-out, cancel or
  new commit waits for at most one 15-second revoke timeout.
- A stored sign-in that boot cannot read leaves the account `signed_out` with
  the reason `storage_unavailable`. Once the keychain answers, the stored
  sign-in is loaded again with no restart.

**Sign-out.** When fleet holds no key in memory and the keychain is locked,
the stored key can be neither read nor revoked, so `canopy_sign_out` answers
`Unavailable` and changes nothing; with `force` (`fleet canopy logout --force`)
it signs out anyway and reports `storage_unavailable`. Otherwise
`canopy_sign_out` deletes the vault entry, then the `kv` row, then
the copy in memory, and only then revokes the key at Canopy, best effort, with a
15-second timeout, using the copy it took before the delete. A failed delete is
logged and the rest still runs, and a failed revoke still signs out. The answer,
`CanopySignedOut`, carries `revoked: false` and the error, so the person can
revoke "Fleet (<host>)" on the web. If both deletes fail, the session is still
signed out in memory and the key still revoked, but `canopy_sign_out` answers
an error asking the person to sign out again: a maintenance tick keeps
retrying the cleanup while fleetd runs, and a restart before it succeeds would
sign back in.

**The client.** Every Canopy call goes through one request path in
`fleet-canopy`. It sends a `User-Agent` of fleet's version and build, a
15-second timeout, and, when there is a key, the bearer as a sensitive
`Authorization` header. The shared helper in `fleet-oauth` follows no redirects
and caps a body at 256 KiB. Only GET requests retry (`account()` and
`entitlements()`): after 400 ms and then 1.5 s, on a network error (DNS, timeout
or another transport failure), a 5xx or a 429. A `Retry-After` header makes the
wait longer, up to 5 s. The code exchange and the revoke are never retried. A
failed call is one `CanopyError` with no body, bearer or URL query in it:
`Unauthorized` for a 401 with Canopy's JSON error; `Http`, with the status and
a sanitized code, reason and request id; `Network` (`Dns`, `Timeout` or
`Other`); `InvalidResponse` for an answer fleet cannot read; and `Origin`. Any
other 401 (a proxy, a captive portal) is an ordinary `Http` error.

**Refresh and expiry.** `refresh_canopy_account` re-reads the account and the
entitlements, both requests at once. The daemon applies the answer only while
the sign-in the refresh began with is still current, checked before the
requests and again before the save. One refresh runs at a time, and a
signed-out account sends none. Nothing refreshes on a timer: a refresh runs
when a client asks, with `fleet canopy status --refresh` or when the app's
page opens or **Refresh** is pressed. A 401 with Canopy's JSON error on either
read marks the sign-in `expired` and changes nothing else. The key is kept, and
`fleet canopy status` then says Canopy no longer accepts the sign-in. Otherwise,
if one read fails, the other's facts are saved and the failed one's are kept;
if both fail, nothing is saved and the refresh fails. Any other 401 fails the
refresh and changes nothing. A refresh with at least one successful read clears
`expired`. The key stays until the person signs in again (which replaces it) or
signs out. Expiry and accepted account facts are saved to the public row before
memory changes, so expiry survives a restart and a failed save keeps the previous
snapshot. A save that changes the account, including organization policies,
announces `catalog_changed{canopy}`; an unchanged answer does not. `entitlements`
is absent until the first refresh.
Its `remote_control` is the billing capability, not the Remote Control gate,
which is the account's `portal-v1` capability.

**Open Canopy web signed in.** `open_canopy_web { path }` requires an explicitly
signed-in, unexpired account and mints a single-use web credential with
`POST /api/v1/desktop-app/auth-link {redirectPath}`. Paths must be local absolute
paths. The answer is accepted only after parsing it as an absolute web URL and
validating the normalized origin, exact consume pathname and consume query
contract; userinfo and fragments are refused. The daemon captures the account
generation and key before minting and rechecks both before returning a link or
applying a Canopy 401. Stale answers are discarded. A current Canopy 401 expires
the account and persists expiry; a bare proxy 401 does not. Minting is never
retried. The URL goes only to the asking client: it is never stored, logged,
included in events or errors, or exposed by nested `Debug` formatting.

`fleet canopy open [PATH]` defaults to `/` and opens through a credential-aware
platform opener. It checks the opener's exit status, sanitizes errors and prints
only `{opened: true}` under `--json`, never the URL; there is no `--print`.
One exposure remains: the spawned `open`/`xdg-open` process briefly holds the
single-use URL in its argv. The app keeps no copy and opens the link through
`opener::open_secret_url`: on macOS GPUI's `open_url` (`NSWorkspace`, no
process); on Linux it runs `xdg-open` itself with every stream closed, because
GPUI's Linux `open_url` runs the launchers with the app's stdout and stderr and
a failing launcher prints its argument. There, as for the CLI, the URL is
briefly in the launcher's argv.

`open_canopy_web` is person-only account access
(`Authority::Person(PersonOnly::AccountAccess)` in `policy::authority`): it
changes no stored state, but it mints a signed-in link to the person's account,
so fleetd refuses it to agent sessions and to callers it cannot verify. Manifest
support and possession of the daemon socket credential are not person
authorization.

**The turn signal (D5).** While explicitly signed in, unexpired, switched on
and allowed by every organization policy, fleet sends one POST for each
published `TurnStarted` with `Provenance::Human`, including scheduled human
sends. Agent, system and delegate-notice turns are excluded, and steering a
running turn does not create another id. The body sent to
`/api/v1/product-activity/turns` is exactly
`{"turnKey":"<lowercase hex sha256 of the turn id string>"}`. It carries no org
id, `x-canopy-client` header, prompt, code, path, project, model or token count.
Only the shared client's standard bearer, User-Agent, Accept and Content-Type
headers are supplied, alongside transport headers.

The member's `turn_signal` choice is optional (absent means on) in the account's
telemetry snapshot; `set_canopy_telemetry { turn_signal }` saves the authoritative
per-origin choice in `kv` `canopy.telemetry/<origin key>`. `fleet canopy telemetry
[show|on|off]` and the app expose it. Sign-in, refresh and restore overlay the
preference; an unreadable preference is off. Preference writes are daemon-owned
once admitted, so a disconnect cannot separate the durable choice from memory.
Restricting never waits for storage, and relaxing needs saved evidence. Off takes
effect in memory even if its save fails, and holds for that daemon run through
refresh, replacement sign-in and restore; On needs a successful save. Only a
refresh whose account and policy read succeeded and was saved can clear an
organization's prohibition. Limits: after a restart the durable preference wins,
so an Off whose save failed may leave sending on; and while a prohibition is held
only in memory (it was seen but its save failed), sending is off but the account
snapshot, `fleet canopy telemetry` and the app still show the last saved state,
which can read On. The display errs toward claiming more sending, never less.
A missing stored policy, unreadable
or duplicate policy, unavailable enforcement, or any organization's
`activeUseSignal` prohibition disables sending. The preference does not override
a prohibition. The copy explains: "a one-way hash of each turn you start; no
prompt, code, path, project, model or token count".

This is not a bus subscriber: one shared `RwLock<Option<Sender<TurnId>>>` lives
in the session environment. At human turn publication it performs one nonblocking
`try_send` to a 1,024-entry channel; a full channel drops and counts. There is no
sender while ineligible. One background sender uses a 120/minute token bucket
with burst 120, a 10-second request timeout, and one retry after 30–35 seconds
on network errors or 5xx; all 4xx are final. Delayed retries are bounded to 1,024.
Every disabling transition invalidates the eligibility generation, queue and
retries; eligibility is rechecked before each POST. A Canopy 401 expires only
the generation and key used for that POST. Observed rejection or prohibition
closes the gate even when its state cannot be saved. A restriction revision also
prevents an older account refresh from reopening that gate. Signals have no outbox and
never write turn ids to the store; only preference or account/expiry changes
are durable. An idle signed-in daemon makes no connection.

**Telemetry ingest (D5, Phase 10b).** Opt-in and off by default: fleet sends
per-turn metadata to `POST /api/v1/desktop-app/telemetry/ingest` only while
signed in, unexpired, switched on and allowed by every organization policy.
The member's switch is `set_canopy_ingest { ingest }`, saved per origin in
`kv` `canopy.ingest/<origin key>` and overlaid as `CanopyTelemetry.ingest` on
sign-in, refresh and restore, with the turn signal's rules: absent or
unreadable is off, Off applies in memory before its save and also deletes the
origin's queued batches, On needs a successful save, and only a saved,
successful refresh relaxes an observed restriction. `fleet canopy ingest
[show|on|off]` and the app's switch expose it.
- **Policy, fail closed.** Any organization's `telemetry-sync` policy that
  prohibits the `metadata` scope, an unreadable or duplicate policy, a stored
  account without policy material, and unavailable enforcement all stop
  sending and lock the switch: the daemon refuses On while signed in under
  such a policy. Fleet attributes no turn to an organization (O5), so a
  prohibition by any of the account's organizations applies. A `required`
  metadata scope is shown and never turns the switch on. A 403
  `telemetry_scope_prohibited` closes the gate and re-reads the account.
- **What is sent.** Only turns a person started (`Provenance::Human`, as the
  turn signal), on Claude or Codex, directly or through the pinned ACP
  wrappers (`claude-acp` → `claude`, `codex-acp` → `codex`). Other ACP agents
  are skipped: the server refuses a whole request whose `provider` it does not
  know. Every ingested chat turn also becomes a person-activity row on the
  server, keyed by the hash of `clientTurnId`, the same key the turn signal
  sends, so the two collapse to one row. The body is
  `{shareScope: "private", workspace: {clientLocalId: <project id>, name:
  <project name>, workspaceType: "single-repo", worktrees: [{clientLocalId:
  <worktree id>, branchName: "", turns}]}}`. A turn is `clientTurnId` (the
  turn id), `eventType` (`worktree_chat`, or `standalone_chat` for a session
  without a worktree, under the fixed worktree id `cwd` and, without a project,
  the workspace `fleet-cwd`), `status` (`success`, `failure`, `interrupted`, or
  `cancelled` for a fleet limit), `provider`, Canopy's fixed `label`,
  `model` (the one the harness ran when the turn started), `startedAt`, `completedAt`, a plausible `durationMs`, `tokens` and
  `totalCostUsd` from turn-scoped usage only, and `subAgentCount` (the
  delegations the turn started, counted when the broker accepts them). The
  branch name is always redacted to `""`. No prompt, reply, code, path,
  summary, plan, pull request, error text or account field is ever sent.
- **Capture.** The session manager's second shared tap cell, beside the
  turn signal's: at a human turn end the actor builds one text-free record
  (ids, provider enum, clipped model, times, status enum, usage numbers,
  delegation count) and performs one `try_send` to a 1,024-entry channel. No
  sender while ineligible, so the disabled path allocates nothing; a full
  channel drops and counts. Not a bus subscription.
- **Batching and the outbox.** One task per service batches by
  `(project, worktree)`: a batch closes 60 s after its first turn or at 100
  turns, becomes one request body, and is written as one `canopy_outbox` row
  with `try_write_nowait` (a full queue drops it and counts). Rows are bound to
  the origin and account they were recorded under: a sign-in or restore of
  another account deletes them (a failed delete closes the gate until the
  origin is cleared), and sign-out and Off delete the origin's rows. They are
  never sent to another account.
- **Delivery.** From the store only, after the writer barrier
  (`Store::flush`, on the ingest task, never a session's path), one request at
  a time, oldest due first; a row is deleted on 2xx. The server upserts turns
  on `(worktree, clientTurnId)`, so a re-send is harmless. Offline and 429
  pause all delivery on Canopy's ladder (60, 120, 240, 480, 900 s); offline
  never counts toward giving up. A 5xx backs that row off on the ladder and the
  tenth in a row abandons it. Other 403s, 404 and 408 back the row off without
  counting. 400, 409, 413 and 422 drop the row, logged with the status and the
  sanitized server `code` only. A 401 expires the key that request used and
  stops both streams. Nothing pending means no timer, so an idle daemon makes
  no connection.
- **Shutdown.** The kernel cancels the shared shutdown token first, while
  sessions still run, and shuts Canopy down before it closes them. The ingest
  task then saves what it has captured to the outbox, closes the gate (the
  tap's write lock waits for a turn end that is mid-record), and saves what
  arrived meanwhile; the rows are sent after a restart. Turns that the daemon's
  own shutdown interrupts end after the gate is closed, so they are not
  reported. Rows store their own retry state, so the 5xx count survives a
  restart.

**The origin.** `[canopy] origin` in `config.toml` sets the Canopy origin. It
defaults to `https://app.unstoppable.ai`. It must be `https`, or `http` on a
loopback host, with no userinfo, path, query or fragment, and anything else is
refused. Every row and vault entry above is keyed by the origin, so a daemon
whose origin changed boots signed out for the new origin and leaves the old
origin's key and rows untouched. Switching back restores the account.

**Why there is no MCP tool.** Sign-in opens a browser and grants account-wide
credentials. An agent must not start that, and fleetd enforces it: Canopy
sign-in, sign-out, telemetry and ingest are person-only (§4, "Callers"), so an
agent session's `fleet canopy login` is refused. An unattended path must never
open a surprise browser. No phase adds an MCP tool for sign-in. The person signs
in from the CLI or the app, as they do for limits and the account proxy (§11).

**How it is enforced.** No MCP tool is not the same as no agent: fleetd's
socket accepts any same-uid caller holding the token (§4), and every session
fleet runs is one. Without a gate, an agent could run `fleet canopy login
--no-browser`, have someone else approve the URL with their own account, and
paste or fetch the callback, binding the host to that account and revoking the
person's key. fleetd now tells the person from its agents (§4, "Callers"):
`start_canopy_sign_in`, `finish_canopy_sign_in`, `canopy_sign_out` and the MCP
server sign-in methods are person-only, and a session or unverified caller gets
`Unauthorized` before anything starts. The person's own CLI and app still
sign in as before. Beyond that gate, the CLI refuses to replace a signed-in account without a terminal
confirmation or `--replace`, and treats an attempt in flight or a keychain that
hides a stored sign-in the same way. It warns about any origin other than production, and
prints the new account's email and organizations after every sign-in, and the
app shows a toast naming the account on any change (above). The gate covers
the sessions fleetd starts: an agent the person runs outside fleet, in their
own terminal, is the person's own process and passes (§4, "Callers").

**Branding.** Only the exact production origin (`Origin::PRODUCTION`) is
branded Unstoppable Code. For any other origin, the CLI warns and names it, and
the success page says "Fleet is connected to Canopy at <origin>" and that it is
not the production origin.

**Remote Control host.** Phase 04 adds the host below.
Scoped session credentials and the remote caller gate protect its methods (§4).
The CLI is in §11.

### Remote Control: the host (`fleet-remote`)

`fleet-daemon::canopy::remote` owns the settings, identity, devices and live state.
`fleetd` adapts this service to `fleet-remote::HostEnv`.
It starts the in-process host only when Remote Control is enabled and Canopy sign-in is valid.
The host stops on disable, sign-out, sign-in expiry or daemon shutdown.
`Server::run_with_pre_shutdown` awaits the host supervisor before kernel shutdown.
A Shutdown request, a signal and idle exit use this order.
The hook has the server's shutdown grace period to finish (five seconds by default).
A timeout logs a warning and lets kernel shutdown proceed.
The host sends `session.ended{disconnected}` before closing its control sessions and relay.
Disabled Remote Control has no relay socket and no host task.
Each relay connection attempt mints a fresh token through Canopy's device-relay token route.
The host sends its name and platform in relay presence.
It sends a device update when the name changes.

**Stored state.** Each Canopy origin has separate records:

- `remote.settings/<origin key>` stores `{enabled, name}`.
  The default name is `<hostname> (fleet)`.
- `remote.identity/<origin key>` stores a stable install UUID and public identity data.
- `remote.devices/<origin key>` stores public device pins.
  Each pin records its ID, name, platform, kind, public key and pairing time.
- The sealed vault entry `canopy/<origin key>/relay-identity` stores the Ed25519 PKCS#8 identity key.
  The first enable creates the identity. Later enables keep it.

The OS keychain must be available to seal or read the identity key.
If storage is unavailable, `get_remote_control` reports `enabled: false` and
`state: {kind: error, reason: storage_unavailable}`.
The saved enable preference remains. A late keychain answer can start the host.
No private identity key or per-run remote secret appears in a public answer or event.

**Pairing.** This phase accepts `browser` and `hosted` controllers.
The relay supplies the controller kind. A request cannot choose its own kind.
The person runs `fleet remote pair` to open a ten-minute link window.
The CLI prints the secret-bearing link and its expiry on stdout only.
The person opens the link in a browser signed in to Canopy web.
The host verifies the browser's proof against the handshake transcript.
A successful proof consumes the window. Closing the CLI also closes the window.
Canopy web's agents (`hosted`) pair by code only.
The person selects Connect on Canopy web's External agents → Computers page.
The host verifies the signed handshake and presents its six-digit code to the daemon.
The person compares that code in `fleet remote pair` and approves the request.
Pending requests expire after three minutes and remain in memory only.
Approval saves the device pin before the host sends its approval answer.
A later control session must match the pinned device, public key and kind.
Removal epochs stop an in-flight approval from restoring a removed device.
Remove ends the device's sessions with `session.ended{revoked}`.
Disconnect ends one session with `session.ended{disconnected}` and keeps the pin.
`pair.revoke` removes the controlling root and ends all of its sessions.

**Hosted delegation.** A pinned hosted root can read the install ID without a delegation.
Other hosted reads require a delegation signed by that root.
The delegation binds the handshake key and expires within ten minutes.
The host verifies it at both handshake stages and checks it on each request.
Expiry closes the session. Removal closes every session attributed to the root.
Desktop and mobile controllers are refused.

**Public methods and state.** `get_remote_control` is a read.
It returns `enabled`, `name`, `state`, `devices`, `sessions` and `pairing`.
Pairing contains `pending` and an optional `link_expires_at`.
The state never contains the link or its secret.
States are `off`, `signed_out`, `connecting`, `online` and `error`.
An error carries a public `reason` and optional `detail`.
Devices include their kind. Sessions include the device name, kind and start time.
`set_remote_control`, `open_remote_pairing`, `close_remote_pairing`,
`decide_remote_pairing`, `remove_remote_device` and `disconnect_remote_session`
are person-only methods.
Each change emits `catalog_changed{remote_control}` so clients can read the state again.
There is no MCP tool for these methods.

**Served channels and limits.** The host answers protocol version 1022 (O21).
It advertises `controllerProfiles`, `pairingProof`, `hostedDelegation` and `pairRevoke`.
It serves `session.hello`, pairing and `pair.revoke`.
The `remote-control:install-id` channel returns `{installId}`.
Tier 0 serves `desktop:session-snapshot`, snapshot invalidation and the stale push.
The snapshot lists projects and worktrees. Each worktree row has `setupPhase`:
`git-pending` while fleet creates the checkout, `running-teardown` while it
removes it, and `idle` in every other state (Canopy's `PortalWorktreeSetupPhase`).
The host reads fleet through `fleet-client` with a per-run proof in `Auth.remote`.
One mirror serves all eligible controllers.
It subscribes to projects, worktrees and `session_rows`.
It opens this connection only for compatible browser or delegated hosted sessions.
It closes the connection when the last eligible session ends.
The mirror loads paged rows and applies events. A journal gap triggers a reload.
During a reload the mirror serves its last ready view.
An invalidation only marks the mirror dirty. One reload runs at a time, and a
new one starts at most once per second.
The mirror caches each snapshot answer per view and scope, and prices it once.
The scope is the project, the worktree and `includeChatSummaries`. The two
unscoped answers (with and without summaries) always keep their cache places:
the limits of 32 scopes and 32 MiB apply to the scoped answers only.
Snapshots can select one project or worktree.
Session rows supply each worktree's streaming and approval state.
Worktree rows include diff stats and pull request state when fleet has them.

**Chat summaries.** With `includeChatSummaries: true` the snapshot has one
`chatSummaries` entry for each visible top-level session in the scope: the
whole host, one project (`workspaceLocalId`) or one worktree
(`worktreeLocalId`). Hidden rows and delegate children have no entry, and a
session has an entry only while its worktree row is in the scope. Without the
flag `chatSummaries` is `[]`. An entry is Canopy's `PortalChatSummaryEntity`.
From the session row: `scope: "worktree"`, `workspaceLocalId`,
`worktreeLocalId`, `localId` and `chatId` (both the session id), `title`,
`turnActive` (always), `turnPhase` (`foreground` while a turn runs,
`background` while only background work runs, else `idle`),
`awaitingApproval`, `model` (only when the session names one),
`availableModels` and `lastMessageAt` (the row's `last_active_at`). The
`title` is the session's title, which can hold up to 60 characters of the
first line of its first prompt: allowed, because the controller is the
owner's own paired client and later slices send transcripts anyway. From
the detail reader (below): `pendingQuestions` (one entry per open question
request: its `requestId`, `answered: false` and one placeholder question with
no options; the prompt text is not sent),
`lastTurnEnd { userMessageId, outcome, endedAt }` (`Completed` →
`completed`, `Interrupted` → `cancelled`, `Failed` and `LimitReached` →
`failed`) and `chatTurnGroups` (`userMessageId`, empty message id lists,
`complete`). A session whose worktree row is not in the view starts no work
and has no entry. A request with `standaloneChatLocalId` gets no summaries:
fleet has no standalone chats.

**Detail reader.** The row counts open questions but does not name them,
and it does not carry the user item that started a turn. Only
`get_session_detail` gives both (`pending_approvals`, `last_turn_user_item`,
`running_turn_user_item`), so the mirror reads it on the events of the table
below, never per snapshot. `fleet-remote::reader` is a pure core:
`step(&mut SessionDetailState, Event, now) -> Vec<Action>` does no I/O,
reads no clock and takes no lock; the mirror runs its actions under the
mirror's lock (start a read, wake the timer, clear the cached answers and
push, end the epoch). One state lives as long as the mirror, across
subscription restarts, reloads and reconnects; only a new daemon connection
starts a new epoch. Each session has a `row_gen` (up by 1 at every applied
row change, the rows of a reload's install included), its `turn` (`Idle`,
or `Running` / `Ended` with an `item` that is `Unknown`, `Known` or `GaveUp`,
and `tries`), the last ended turn with its outcome and end time, the `questions` of a read with the
`row_gen` it started at, the read in flight with its epoch and view, `again`,
the retry time and the owed push.

| Event | Effect | Actions |
| --- | --- | --- |
| Row: a new running turn | `turn = Running(Unknown)`, or `Running(item)` when it is the last ended turn and already named; the last ended turn stays | Read when unnamed (or `again` during a read); owe the push |
| Row: the running turn ended, or the row names an ended turn the reader never saw | `Ended`, with fresh tries when unnamed; a turn already named keeps its item | Unnamed: read and owe the push. Named: push now |
| Row: the question count changes, or a count above 0 | `questions` cleared | Read (or `again`); owe the push |
| Row: any other change | `row_gen` up | Push now |
| Read done, current epoch and view | Name the turns the row names (an item never changes); keep the questions only when no row change came during the read and the count matches | Push when owed (unless `again` waits for a later read) or when a shown field changed. Unnamed: retry after 250 ms, 1 s, 3 s, then `GaveUp`. `again`: read |
| Read done, old epoch or view, a reload running, or the session left during it | Discarded, also when `row_gen` matches | Read when still needed, but not while a reload runs (the install reads) |
| Read failed | `questions` stay unserved | The push waits for its deadline; retry by the same rule, also for a session with open questions and no entries (the same waits; a row change starts them again) |
| Retry timer | | Read, when unnamed or when open questions have no entries, and no read is in flight |
| Push deadline (the change + 5 s, never moved) | | Push |
| Session gone (by its id) | `Gone`: the queued read and the detail go; a read in flight is ignored when it ends | Push |
| Worktree gone (one scan of the reader's own sessions; a removed project gives its worktrees) | `Gone`, as above | Push |
| Reload start | Every `questions` cleared, and the cached answers; the reader is `reloading` until the install or a new epoch | |
| Reload install | The transitions buffered during the load are applied first, in order; then the view number goes up and the rows of the new view (the page with those transitions applied) are applied as row changes; sessions gone from the view are `Gone` | Read for each session that needs one and has none in flight |
| Watchdog: a read older than 60 s | | End the epoch (reconnect) |
| New epoch | Reads in flight and queued are forgotten; tries stay | Read every unnamed turn and every session with open questions |

Serving rules: `pendingQuestions` lists one entry per open question request,
only from a read whose `row_gen` is the session's current one, else `[]`.
An entry has the daemon's request id as `requestId`, `answered: false` and one
question whose text is the fixed placeholder `A question is waiting. Open Fleet to answer it.`
with no options. No prompt, label or question id is sent. A read result applies
only in its own epoch and view, and never while a reload runs; a reload start
clears the entries. A question entry clears after its question closes.
`chatTurnGroups` holds the last ended turn's group when named (`complete:
true`), then the running turn's when named (`complete: false`): an unnamed
running turn never hides the last ended one. `lastTurnEnd` comes from the
last ended turn when named, with the outcome and end time the row recorded when
that turn ended (the reader keeps them while the next turn runs, and across a reconnect). A turn with no
known user item has no group and no `lastTurnEnd`.

Limits and liveness: at most 1 read in flight per session (`again` queues
one more) and 32 in all (the rest wait in order; a session that leaves and returns waits at the back).
A read holds its place until the daemon answers or the epoch ends. A read's result is applied before
the next queued read starts.
A turn that is never named costs at most 4 reads while it runs and 4 after
it ends. The liveness assumption is that an open daemon connection always
answers a read: when a read is older than 60 s, the watchdog ends the
connection epoch, the mirror reconnects, and the new epoch frees every
place. The reader's sessions are those of the view (plus a gone session only
while its read is in flight), and a worktree or project removal finds its
sessions with one scan of that map, under the mirror's lock (rare events).
A turn that ended while the reader was disconnected shows after a row names it.

**Model catalogs.** `availableModels` is always `[]`: the model catalog
comes with a later slice. An empty list makes Canopy show its disabled
"managed in ..." model chip.

**Push order.** A stale push goes out only after the mirror holds the state
it announces, so a read that the push wakes sees the change. Clearing the
view (a lost daemon connection, or no eligible controller) sends no signal,
and a push that is due while no view is served is dropped; a new view
signals when it is installed, and its push carries every change it holds.
The check for a served view and the send of the push are one step under the
mirror's lock, so a clear cannot come between them. A session row change
whose detail needs a read owes its push to the reader: it goes out when the
read is applied, or at the change's time + 5 s, whichever is first. Another
change's push can still show such a row before its detail.

The remote caller gate refuses every daemon change in this phase.
Transcripts, writes and task creation remain for later phases.
Every other channel returns `remote_channel_unavailable`.
Every request checks the controller's current authorization first. A refusal
answers `remote_controller_refused`, sends `session.ended` (`revoked` for a
removed device, `disconnected` for an expired delegation), and then closes
the session.
One host-wide writer budgets 8 MiB and 2,000 frames per second.
It uses the same budget for requests, answers, pushes, keepalives and refusals.
Its queue holds at most 128 messages and four built or waiting answers.
It refuses a message whose encoded frames exceed 8 MiB.
Stale pushes share the mirror and coalesce under pressure.
Their interval starts at 500 ms and can grow to five seconds.
The relay's session write cap is 32 MiB. Its shared queue holds at most 64 MiB.
A full relay queue returns `Busy`. The host retries non-request writes for at most two seconds.
The stack below defines the wire and memory limits.

### Remote control: the stack (`fleet-relay`)

`fleet-relay` speaks Canopy's direct remote-control protocol at the
transport level, byte for byte (Canopy will not change, so fleet matches
it). It knows no fleet type and no Canopy channel. The host
application (pairing, authorization policy, the channels a browser calls)
is `fleet-remote`'s, and the identity key and paired devices are
`fleet-daemon::canopy`'s.

One outgoing message, from the top:

| Layer | Module | What it does |
|---|---|---|
| RPC | `rpc`, `session` | `request`/`response`/`event`/`close` objects; ids from 1; `rpc.keepalive` every 15 s, idle close after 45 s; 120 s default request timeout; at most 64 served requests (finished ones count until their answer is sent) and 1,024 own pending; Canopy's error codes. `session.hello` negotiation on the host side (exact version, or the restricted-kind rule for browser and mobile), the pair-session hello, `session.ended`. |
| Codec | `codec` | V8 serialization: writes format 15 (the JSON-like subset, `undefined`, byte arrays as `Uint8Array` host objects), reads 13-16 with every tag Canopy's portable reader takes, within bounds (depth 1,024, a produced-node budget, shared references cloned but their expansion capped at the 64 MiB read cap, cycles refused). `read_bounded` also refuses, before materializing anything, a value whose retained size (payload bytes plus twice a decoded entry's size a node) exceeds the caller's budget; `read_reserving` also reserves the materializer's own lists, which are allocated up front at that size. Converts to and from `serde_json::Value`. |
| Message | `message` | Raw DEFLATE from 8 KiB when smaller; 65,470-byte fragments with FINAL and COMPRESSED flags. Fleet reads at most 64 MiB a message (Canopy 256); a larger one ends the session. The writer takes a cap per controller kind (12 MiB for mobile). |
| Channel | `channel` | AES-256-GCM per direction, nonce `00000000‖u64be(counter)`, AAD `0x20‖sessionId`, strict sequencing; any failure ends the session. |
| Envelope, handshake | `envelope`, `handshake` | `[type][sessionId][body]`; the signed X25519 handshake (hello1-4, abort) with the initiator's commitment, the length-prefixed transcript, Ed25519 signatures, HKDF traffic keys and the 6-digit SAS. The responder authorizes twice through an `Authorizer` (after hello1, and after hello3 with the same grant) and refuses with Canopy's exact texts, which controllers read as "re-pair". The math is pure functions of the shared secret and the transcript parts, so Canopy-generated vectors test it. |
| Sessions | `manager` | Routes envelopes by (relay source, session id): admission (4 pending, 8 per peer), the 15 s handshake timer, authorization off the routing loop with a stale-result guard, `unknown_session` aborts (5 s, 256 keys), and teardown when a peer goes offline. Only decryption, the counter check and reassembly run on the routing task; each session's decode task inflates and decodes on a blocking thread. **Memory budgets** cover what a peer holds here (reassembly, messages waiting to be decoded or read, requests whose handlers run): 256 MiB a control session (decoding briefly holds a message about three times: its bytes, the parse and the value), 1 MiB a pair session (open before anyone approves the device), 512 MiB across the manager. A message is charged as it expands (its inflated output chunk by chunk, the reader's own allocations as it parses, then the decoded value's retained size and the materializer's lists before it is materialized), messages waiting to be decoded are limited by the budget rather than a count, and its charge travels with it into the RPC peer until its answer is sent; a session that would go over is closed. For a manager budget of at least 192 MiB, only a control session whose total after an increase is at most 16 MiB can use the final 48 MiB of that budget. A peer's abort or departure closes a session only after what it already sent is delivered. Each session's inbound queue has a slot limit for each kind of message, and no two kinds share slots. Requests have 1,024 slots, and a session whose request slots are full is closed. Replies have 1,024 slots. A request reserves a reply slot when the relay makes room for its frames. If the caller stops waiting or the request times out, the reservation is released. A reply with no reservation is dropped. A message that the RPC parser refuses has 1 slot. `Activity` hints have 32 slots, events 30 and keepalives 1. `session.ended`, the RPC close and the closed event each have a slot of their own, so `session.ended` arrives before the RPC close. A hint or event that finds its limit full is dropped. A session is an `rpc::Transport`: a message's fragments are sealed and sent back to back. A message over 32 MiB is refused whole (`Unencodable`), and the whole message's frames are reserved in the relay socket's shared 64 MiB queue before sealing: when it has no room the send fails `Busy` and the session stays open (an RPC request answers `queue_full`; a keepalive or event is skipped). |
| Relay | `relay` | One WebSocket per identity (`tokio-tungstenite` over the caller's rustls config; no native-tls). The relay URL that comes with each token must be `wss` to public addresses, resolved and pinned; with a loopback Canopy origin, loopback `ws`/`wss` too. Two subprotocols (the token rides in the second; the HTTP upgrade is written by hand, because tungstenite's client handshake traces the whole request), `hello` then `ready` within 15 s (an attempt starts only when its `Ready` and `Disconnected` events both have room, so no socket waits unserviced on a full event channel), the peer map, JSON ping every 10 s and dead after 30 s of silence, `device.update` at most once a second, unknown relay messages and error codes tolerated, and backoff 0.5-30 s ×1.5 with jitter, at the maximum when another process holds the identity (`replaced`, 4409). |

Identity (`identity`, `device`): an Ed25519 key loaded from PKCS#8 (v1 or v2;
the caller stores it), its 43-character base64url public key, and the device
id, base64url of the first 16 bytes of its SHA-256. Pairing (`pairing`): the
`/portal/pair#device=…&secret=…` link, the HMAC proof checked in constant
time.

Behind the `testing` feature: a stub relay (a WebSocket server for the v2
subset that binds a kind to each token and advertises
`features: ["device-kind"]`) and a Rust test controller, for this crate's
tests and the later phases'. Canopy's own TypeScript never runs in tests or
CI: its vectors are committed as fixtures (`tests/fixtures/canopy/`, each
naming its Canopy commit), and an opt-in harness
(`FLEET_CANOPY_INTEROP=<Canopy checkout>`, `#[ignore]`,
`crates/fleet-relay/interop/`) drives a fleet host with Canopy's real
controller code over the stub relay.

## 11. Interfaces

- **CLI `fleet`**: thin client; human and `--json` output. After the fact, a
  turn that failed or was interrupted reads in `session transcript` as `turn
  failed: <message>` / `turn interrupted` (and an error notice as `error:
  <message>`), in `session show` as a `last turn` row, and in `session list` as
  a LAST TURN column (§3 "Normalized events"); `--wait` still prints the
  failure live, on stderr. MCP: `fleet_session_transcript` items of type
  `turn_end` / `notice`, `last_turn` on `fleet_session` / `fleet_sessions` when
  the last turn did not complete, and `fleet_session_wait` on an idle session
  answers with that outcome instead of a bare `idle`. GUI: the same two rows
  in the transcript (an `InlineNote`, so they survive reopening, unlike the
  dismissable banner of the live turn), and an idle session whose last turn
  failed is the `IdleFailed` dot. `fleet harnesses show
  <harness>` details one harness and its daemon-wide settings; `fleet harnesses set
  <harness> --setting-sources SOURCES|none|default` stores the Claude setting
  sources (§7; `default` forgets the stored choice, and any other harness is
  refused). The MCP servers deliberately have no tool for it: it decides which
  hooks and permission rules every later Claude session loads, which an agent should
  not widen for other agents; the person chooses it in the app or the CLI.
  `fleet daemon limits [show]` lists the agent limits (§9 "Limits": value, where it
  comes from, default, range, when a change applies) and `fleet daemon limits set
  --<limit> VALUE|reset ...` changes them (`default` is an alias of
  `reset`), one flag per limit named as its
  `config.toml` key (`--max-tree-concurrency 32`, `--max-prompt-bytes 128KiB`).
  It lives under `fleet daemon` because the limits are the daemon's, daemon-wide,
  like `harnesses set <harness>` names the harness it targets; units are parsed
  locally and fleetd checks the bounds (exit 1 with its message), several
  flags are one all-or-nothing request, and the answer's notes are printed. No MCP tool changes limits, for the same reason as the
  setting sources: an agent must not widen its own, and fleetd refuses an
  agent's `fleet daemon limits set` that would loosen one (tightening is
  allowed; see §9 "Limits").
  `fleet proxy [show]`, `fleet proxy set --url URL [--key-ref REF]`, `fleet proxy
  test` and `fleet proxy rm` manage the one account-proxy connection (§8; protocol
  `get/set/test/remove_account_proxy`). `set` checks the proxy first and saves only
  when the check is ok; the key is a reference, validated before the daemon is
  contacted, and never echoed in an error. `set` and `test` exit 1 on a failed
  check (also with `--json`, which prints the check); `show --json` prints
  `null` when none is saved. No MCP tool sets, tests or removes the connection, for
  the same reason: which proxy an agent's sessions use is the operator's choice.
  `fleet mcp-server list|show|add|edit|rm|secret set|secret rm|login|logout|status`
  manages the catalog and OAuth sign-in (§10a); all commands accept `--json`.
  `secret set` reads one line from stdin, and `edit` reports a revision
  conflict rather than retrying. `login` emits its authorization URL before it
  waits, supports `--no-browser` and a pasted callback URL, and prints only the
  public result; `logout` reports provider revocation and `status` includes
  auth state and readiness.
  `list` includes plugin-declared servers as read-only `from plugin <name>` rows.
  `fleet project plugins <p>` and `fleet session plugins <ses>` patch managed
  server selection with repeatable `--enable-mcp NAME` / `--disable-mcp NAME`;
  `fleet session new --mcp-server NAME` repeats for a per-session override, with
  no flag inheriting the project default. `mcp-server rm` shows project and
  session usage before removal. JSON selection output includes enabled managed
  server names and session `pending` state.
  `fleet import canopy
  [--from DIR] [--list] [--projects|--plugins|--marketplaces|--skills|--mcp
  [NAME...]] [--all] [--attach-worktrees] [--dry-run]` shows the plan (the
  default) or imports the selection, printing each result as it settles
  (`--from`, not `--home`: the global `--home` is fleet's own data root).
  `fleet canopy status [--refresh]`, `fleet canopy login [--no-browser] [--replace]`
  and `fleet canopy logout [--force]` manage the Canopy account (§10b); all accept
  `--json`. `status` prints the origin, the sign-in state and the key id, with
  the reason when the keychain is unavailable. `status --refresh` asks Canopy
  first (`refresh_canopy_account`) and prints that answer; `--json` then includes
  `entitlements`. A Canopy rejection shows the sign-in as expired, and a failed
  refresh fails the command. `login` refuses to replace a signed-in account,
  an attempt in flight or an account hidden by an unavailable keychain unless
  the person confirms on a terminal or passes `--replace`. It checks that the
  authorization URL is the origin's `/desktop-auth` page, prints it, and opens
  it unless `--no-browser` is set. It then waits while it reads a pasted callback
  URL from stdin, and Ctrl-C cancels the attempt, even during a pasted callback's
  exchange, then reads its settled result. After it, `login` prints the account's
  email and organizations and any cleanup to do by hand. `logout` deletes the
  key and reports whether Canopy revoked it; with a locked keychain it needs
  `--force`. No MCP tool does either, for the reason in §10b.
  `fleet remote [status]` shows Remote Control state, device counts and kinds,
  live sessions and pending code requests (§10b).
  `fleet remote enable [--name NAME]` enables the host and can change its name.
  `fleet remote disable` disables it and ends its sessions.
  `fleet remote devices` lists paired devices.
  `fleet remote remove <device>` removes a device and ends its sessions.
  `fleet remote disconnect <session>` ends one session and keeps the device paired.
  `fleet remote pair` opens a ten-minute pairing window.
  It prints the link and its expiry on stdout.
  The person opens the link in a browser signed in to Canopy web.
  It also prompts once for each pending code request.
  It follows `catalog_changed{remote_control}` events and reads answers from stdin.
  Browser requests show `Approve <name> (browser) showing <code>? [y/N]` on stderr.
  Hosted requests show `Approve <name> (agents) showing <code>? Any agent you connect on Canopy web can then start and follow chats on this computer, up to full access. [y/N]`. Controller names are shown with control characters and bidirectional overrides replaced by `?`.
  Only `y` or `yes`, without case sensitivity, approves a request.
  EOF, Ctrl-C or an error closes the link window.
  Pending code requests remain unchanged on EOF or Ctrl-C.
  A request that expires before the decision prints `That request expired.`.
  Status shows `link open until <time>` while the window is open.
  Text status never shows a pairing code.
  Every remote command accepts `--json`.
  Status and changes return the full `RemoteControl` object.
  Devices returns an array.
  Pair first returns `{link, expires_at}` as one JSON line.
  It then returns one JSON line per decision: `{request, approved, result: ok | expired}`.
  Pair still reads stdin and prints prompts on stderr with `--json`.
  Without `--json`, pair requires a terminal on stdin.
  Failures return exit code 1. With `--json`, stdout carries `{error: <message>}`.
  A daemon refusal also carries its `code`.
  An unknown device returns `Remote device not found` with `code: not_found`.
  Enable, disable, pair, remove and disconnect are person-only commands.
  Agents may run only status and devices.
  The CLI preserves the daemon's refusal text.
  `fleet watch` opts into catalog changes (§4) unless `--session` narrows it to
  one session, and prints each as a line naming the list and the command that
  reads it again (`#42 catalog changed: plugins (read it again: fleet plugin
  list)`); `--json` prints the envelope as is.
- **stdio MCP** (`fleet serve mcp`): rmcp server bridging to the daemon via
  `fleet-client`; exposes the fleet management tool surface (projects,
  worktrees, sessions, prompts, approvals, delegation, and the two import
  tools `fleet_import_scan` / `fleet_import_apply`) to any MCP host. It does
  not opt into catalog changes: its resources (`fleet://status`, `projects`,
  `sessions`, a project's worktrees, a session and its transcript) include no
  catalog, and it advertises no resource subscriptions (`resources/subscribe`,
  `notifications/resources/updated`) for any of them, so there is nothing to
  map an event to. Pushing resource updates would mean holding a daemon
  subscription per MCP session and tracking which URIs each host subscribed
  to; it is left for when a host needs it.
- **HTTP MCP**: served by `fleetd` (rmcp streamable HTTP on axum), loopback
  only, bearer token. Opt-in: `[daemon.mcp_http] enabled = true`, `addr`
  (default `127.0.0.1:0`); its own listener, token generated per run into
  `run/mcp.token` (0600) **after** the listener is bound, URL published
  additively in `daemon.json` and `daemon_status`. If the endpoint cannot start
  (port taken, token unwritable) the daemon logs an error, reports it as
  `daemon_status.mcp_http.error` (shown by `fleet status`) and keeps running; a
  non-loopback `addr` is still a fatal config error. `fleet serve mcp --http` runs
  the same server standalone, with a per-process token file
  (`run/mcp-cli-<pid>.token`, or `--token-file`) that is removed when it exits
  (Ctrl-C/SIGTERM). MCP tools that wait (`fleet_session_wait`, `send`/`approve`
  with `wait`) each hold a daemon subscription, so one MCP server uses a small
  pool of daemon connections (default 4, 100 concurrent waits each, least-loaded
  first; waits beyond that queue until a slot frees or their own `timeout_s`
  passes) and the daemon allows MCP bridge connections 256 subscriptions
  (`[mcp] max_subscriptions`) against 64 for other clients.
  Both reject non-loopback `Host`/`Origin` (DNS rebinding) and bind loopback only.
- **Per-session tool route** (`/s/mcp`, one shared loopback listener, on
  whenever delegation is): serves a session's broker `ToolHost` to harnesses
  that cannot take tools in-band. Identity = bearer token → session:
  the broker issues a fresh 256-bit token when it grants tools to a harness
  that is about to open (`SessionHooks::opened`), keeps only its SHA-256 digest
  in the lookup table (a probe key derived from attacker input, so no
  prefix-timing oracle), replaces it on resume, and revokes it when the
  session leaves the live set or its harness fails to open
  (`session_ended`/`open_failed`). Tokens are resolved on **every** request,
  so a revoked token stops working at once, even on an established MCP
  session; unknown/revoked/missing tokens get a bare `401`. The tool
  arguments never name a session. A call's `ToolCallCtx.native_call_id` is the
  MCP request id; the turn/item are not carried by the protocol and stay unset.
- **Live-session facts over the API**: `get_session_detail` (and
  `SessionOpened`) carry the session's pending approval requests and the
  capabilities its harness reported — deliberately not on the persisted
  `Session` row; `list_harnesses` returns registered drivers with their
  agents (ACP ids and display names from config), static capabilities and the
  models each offers (an account proxy's models join the lists of the harnesses
  it routes, §8), for pickers (and each family's fixed effort set). `fleet harnesses` prints it. A session's
  skills and commands are `get_session_commands` / `SessionOpened.commands`
  (§4, §7); `fleet session commands <id>` prints them.
- **License**: fleet-rs is MIT licensed (see the root `LICENSE`). GPUI's
  Apache-2.0 crates (`gpui`, `gpui_platform`, `gpui_tokio`) are compatible with
  MIT; Zed's GPL-3.0+ `ui`, `theme`, `editor`, `markdown`, and `terminal`
  crates remain unused because they are incompatible with distributing
  fleet-rs under MIT.
- **GUI `fleet-gui`**: GPUI (git dep pinned to a Zed rev, `runtime_shaders`
  feature; Apache-2.0 crates only — `gpui`, `gpui_platform`, `gpui_tokio`).
  A tokio runtime on a background thread runs `fleet-client`; updates are
  batched into one `cx.notify()` per frame, and a batch that changed nothing
  shown notifies nothing: an idle window draws no frames
  (`docs/design/motion.md`). Sidebar = `uniform_list` over a
  server-paged session/worktree index; transcript = `list` (`ListState`,
  tail-follow); own lightweight components (no GPL `ui`/`editor` crates).
  **Queued delegates** (§9 "Slots"): the model keeps the delegations waiting
  for admission (`delegation_upserted`, plus one `list_queued_delegations`
  read on every connect and re-list when the daemon advertises
  `delegation.waiting_on`); a waiting delegate without a session is a row of
  its own under its parent (the `Queued` glyph, its task description, no
  actions), one with a session shows `Queued` on its row, and the tooltip
  names the limit (`model/queued.rs`, DESIGN.md "Queued delegates").
  **Pinned section** (§4 "Pins"): the model keeps the pinned session and
  worktree ids in two sets, filled from every listing and kept by every
  upsert and removal, so the section is built in the same `flatten` pass in
  O(pinned items + their siblings), never a scan of every row. A pinned
  copy is its own `NodeKey::Pinned` key, so its expansion and selection are
  apart from the tree's; it is never a drag source, a drop anchor or a
  keyboard-move target. One function (`Model::pin_shows`), from the places
  the last flatten listed, says whether a node is in the section; the
  rebuild rule, the selection rule and the pinned rows' counts all use it. A
  pin-only change, and any structural change under a place the section
  shows, rebuild the rows even when the tree has that place collapsed; a
  content-only change does not (`model/pins.rs`, DESIGN.md "Pinned
  section"). Without the `pins` feature the row menu shows one disabled Pin.
  **Reaching the daemon's limits**: a method the daemon does not advertise
  never leaves the client (`ClientError::Unsupported`). The bridge words it in
  one place (`bridge/error.rs`): the running fleetd is older than the app, and
  `Update::DaemonOutdated` makes the persistent stale-daemon notice (build id
  mismatch, or this refusal) offer **Restart daemon**. Restarting is a bridge
  command that shuts the daemon down and returns to the connect loop, whose
  start-on-demand path launches the `fleetd` next to the app; the GUI asks
  first when a turn is running. Keyboard focus is restored to the sidebar
  whenever it is lost (`Window::on_focus_lost`): with no focus GPUI routes
  actions and shortcuts from the window root, where the workspace's handlers
  are not, so every shortcut and every button that dispatched an action went
  dead until the user clicked the sidebar.
  **Reordering** (when the daemon advertises `reorder`): the sidebar model
  keeps projects and worktrees as `(order_key, id)` lists like sessions'
  `OrderKey`, sorted once on load; an upsert whose key changed is re-placed
  by binary search among its siblings, never a rescan. A row is dragged with
  GPUI's typed `on_drag` (its built-in movement threshold keeps a click a
  click, and it draws the preview); the drop slot is computed from one
  `on_drag_move` on the list (pointer, list bounds, scroll offset, row
  height), not from per-row `drag_over`/`on_drop`, which depend on hover state
  GPUI drops after a key press. The insertion line shows only where
  `model::reorder::drop_target` accepts the drop: a sibling in the same
  visible partition (active rows, or the members of an "Idle Agents" group;
  that group row itself is never a target). Worktree groups (§3) are the
  exception, because their membership is what a drag changes. When the daemon
  advertises `worktree.groups`, a worktree may also drop anywhere among its
  project's top-level blocks and group members:
  - a drop on a group header, or on a collapsed or empty group, joins that
    group, after its last member;
  - a drop between members joins with a position anchored on a member;
  - a drop among top-level rows ungroups at that spot, anchored on a block
    that survives the step (none when the group being left is deleted with
    it and has no other neighbour);
  - a group header itself drags as one block (`move_worktree_group`).

  An origin-nested side worktree can join a group too: an explicit group wins
  over nesting. Escape cancels, a timer that
  exists only during a drag near an edge auto-scrolls, and the new order
  appears when the daemon's event arrives (no optimistic move). Move up /
  Move down in the row menu (⌥↑ / ⌥↓) are the keyboard path
  (`docs/design/interaction.md`).
  **Placement** (a session lives under the place it works in): a delegate
  nests under its parent only when it works in the same place (the same
  worktree, or the same project and directory without one); otherwise it is an
  *elsewhere* delegate, listed under its own worktree, project or directory
  after that place's own sessions, in creation order, and is neither a tab
  (`tabs()` never lists it, so `ReorderTabs` never sees a session with a
  parent) nor draggable. A delegate whose parent has not arrived is placed by
  its own place, and the parent's arrival re-nests the matching children
  (O(its children)). The logical relation is kept apart from the visual one:
  the parent's `Kids` holds elsewhere delegates in an `away` list, out of its
  active and idle lists, its `Idle Agents` membership and failed credits and
  its row's delegate count, but in `children()`, `has_delegates()` (Stop
  tree), the drawer's work tally and the busy and failed tallies of its
  ancestors (the parent really waits on them). One `Model::visual_parent`
  answers "what row is this under" for flattening, disclosure, selection reveal
  and reorder ancestry. An elsewhere delegate is a visual root (its own tab
  root, and its tree auto-collapses by the usual rule). The worktree it works
  in, or the delegate itself, carries the origin glyph in the far-left gutter
  (DESIGN.md "Fleet additions").
  **Side-worktree grouping** (the GUI preference `side_worktrees` in
  `gui.json`: `off`, the default; `nested`; or `flat`. An earlier boolean
  `group_side_worktrees` reads as `flat` or `off`): a worktree created by a
  session (`Worktree.created_by`, §3) resolves its *top-level origin*: follow
  the worktree its creator worked in (`created_by.worktree`; for older rows,
  the creating session's worktree when that row is loaded), that worktree's
  creator, and so on, to the first worktree no session created. Recorded links
  need no session row, so a creator whose tab is closed (the GUI's listing
  leaves closed sessions out) does not break a chain. The listing also fetches
  each creator it left out (`get_session`, at most 16 at a time), so the glyph
  and page can name a closed creator and reopen it; one that cannot be read
  shows as "closed or not loaded". A closed parent is treated as unknown for
  placement, as a listing without it would be: its delegates are listed at
  their own place until it reopens. A resolved worktree is listed, after
  its parent's own sessions and by its own order key, under its first link
  (`nested`: one level per link) or directly under the origin (`flat`); a
  broken chain (an unknown session or worktree, a session without
  a worktree, another project, a cycle, more than `MAX_NESTING` links) lists
  the worktree at the top level. `model/origin.rs` keeps each worktree's root
  with reverse links for resolved and unresolved steps, and recomputes only
  the worktrees whose chain passes through a row that arrived, left or changed
  worktree. It keeps both the per-origin and the per-parent lists in every
  mode, so a change of mode only re-flattens, and a re-list rebuilds them in
  O(worktrees x depth) with one sort per list. A worktree nested by origin
  reorders only among its origin's members (the daemon's per-project rank is
  unchanged by that nesting), and top-level worktrees reorder among top-level
  blocks. A worktree in an explicit worktree group is listed under that group
  instead of its origin, and joins or leaves groups by drag as described under
  **Reordering**.
  **Other Sessions** (sessions with no project or worktree): the model groups
  them by `cwd` under `NodeKey::Unassigned` → `NodeKey::Directory(DirId)`
  (`model/dirs.rs`). `DirId` is interned per model and never reused; a re-list
  builds a new model, so `inherit_view_state` remaps directory expansion and
  selection by path. Membership is kept per event (a hidden flip or a cwd
  change re-places the session: a binary search and a path hash), never
  scanned per frame. **Closed sessions are not members** of a directory or of
  their parent's delegate lists (`Kids::closed`), and their subtree leaves the
  ancestors' busy/failed tallies until reopened, so an emptied directory,
  section or `Idle Agents` row disappears. Worktree tab lists still keep
  closed tabs (`closed_tabs()`).
  **Remove** is GUI-only: there is no daemon delete. `Action::RemoveSession`
  always stops the tree (`StopSession`, scope tree: closed delegates are not
  in the GUI's lists but may still have running children, and a tree stop of
  a lone or already-stopped session is a plain stop or a no-op), awaits it,
  then sends `UpdateSession { hidden: true }`, in one bridge task; a failed
  stop never hides. The daemon's `SessionUpserted` updates every
  client. History is kept; `fleet session reopen` undoes it. Deleting history
  was left out on purpose: closing already cleans every list, and a real delete
  needs a store migration and a wire request for no visible gain.
  **Idle Agents page** (`NodeKey::IdleGroup`, `views/idle_agents.rs`): the
  breakdown is the pure `model::idle_stats`, cached under
  `(parent, Model::generation, AppState::relists)` (a re-list can repeat a
  generation number, so `relists` is the replacement epoch). It is recomputed
  only when an event batch or a re-list changed the model, never per frame, and
  the member list is a `uniform_list`.
  **Background work is visible, not folded into "idle"** (§3 `Session.background`;
  Canopy's composer work drawer is the model).
  An idle session waiting on its own tasks or working delegates draws the
  `Waiting` status glyph (a still purple dot). Its header says `Idle · 2 background
  tasks`, `Idle · waiting on 1 delegate`, or `Idle · 1 background task · 1 delegate`;
  a delegate awaiting approval gives its parent `NeedsYou`, including during a
  parent turn. Otherwise a running turn stays `Running` while background work continues. A collapsed session tree shows a
  quiet clock for activity below it unless its own glyph already shows that
  work. The roll-up reads incremental subtree counters in O(1), including
  delegate-only work, without scanning descendants. Collapsed worktree and
  project clocks and the status bar keep counting sessions with their own tasks
  (`Counts.background`, maintained with the other counters). The
  status bar adds `background N` (sessions) beside `running` while N > 0. The
  session page docks a **work drawer** above the composer: a one-line summary that
  toggles a capped list, in groups `Needs you` (delegates blocked on an approval)
  and `Running` (tasks, then delegates that are starting, running or waiting
  themselves), each row a kind glyph, a name (mono for a command), the agent type
  and the elapsed time; a delegate row opens that session. No work, no drawer. It
  is still: opening is instant and the elapsed times are text refreshed once a
  second only while the list is open. Stop and output views are deferred (§7).
  "Import from Canopy" (app menu, the sidebar's "+" menu, `cmd-shift-i`, and the empty detail pane) is a dialog over
  the workspace driven by a pure model (`model/import.rs`: detecting → installs →
  scanning → checklist grouped by kind → importing → results, with stale-answer
  generations and per-id selection that survives a rescan) and the three import
  requests; progress comes from `Client::apply_import_stepwise`, one mailbox
  batch per step.
  **Chat turns** (`docs/design/chat.md`, "Collapsed turns", "Sticky user message"): the session slot keeps a display
  projection of the transcript, with hidden rows (folded parts of an ended turn)
  not in the `ListState` at all; list operations are emitted in display space, so
  the list's row count is the displayed count. The projection's index and per-family
  counts rebuild only when the transcript or session state changes, cached per ended
  section, never per frame. The sticky user message is an overlay drawn from the
  section heads and the list's scroll top (O(log n) per frame), not a re-layout of
  the list. Expand state is GUI-only and not persisted.
  **Transcript selection** (`docs/design/chat.md`, "Selecting text"): the selection
  is model state (`transcript/selection.rs`: a row's item, the run's index in drawing
  order, a byte offset), so scrolled-out rows stay selected and streamed text leaves
  it alone. Hit-testing is a paint-time registry (`ui/selectable_text.rs`): runs
  register as they paint, so a mouse event searches the visible runs and lays out
  nothing. The highlight is quads from the laid-out text, not a re-shape. Copy renders
  the selected rows once through the row renderer that draws them. While the
  transcript has the keyboard, the composer's input is the window's text input
  handler, so typing and IME reach the composer. Only presses, drags and the
  edge-scroll timer redraw the selection; an idle selection draws no frames.
  **Worktree Open in** is GUI-local: installed macOS bundles and their icons
  are detected off the UI thread, and an argument-vector OS launch opens the
  worktree directory. The last successful target id shares the serialized
  `gui.json` preference writer with General and window geometry. Missing
  remembered apps open the picker; tests/headless install a fake launcher.
  PR details have their own facts section, with no extra GitHub reads.
  **Plugin management** is a first-class GUI surface, not a pointer to the CLI
  (§10 has the daemon operations): a Plugins page over the detail pane (sidebar
  footer row / `cmd-shift-p`) lists the catalog and runs add, add-marketplace
  (preview, tick, add), update and remove; the plugins & skills panel links to
  it. Catalog operations travel as one bridge command each
  (`Command::Plugin { id, request }`), run as their own tokio task so a clone
  never touches the UI thread, are serialized by the page (one at a time; the
  daemon cannot cancel a request, so closing a dialog leaves the operation
  running and the page shows its outcome), and answer with `Update::PluginDone
  { id }`: an answer for any other id is stale and dropped. Choosing a folder
  goes through `picker::FolderPicker` (native dialog in the app, a stub in the
  headless harness and tests). The page is shown while `AppState::plugins_page`
  equals the model's selection epoch, so any selection in the tree (even of the
  selected node) closes it without the page owning navigation state. Demo mode
  answers the same commands from `bridge/demo_plugins.rs`.
  The main window keeps normal outer-frame bounds, presentation (windowed, maximized or
  fullscreen) and a stable display UUID in the GUI's own `gui.json` preferences.
  Bounds observers capture changes without requesting frames; one trailing
  500 ms timer saves through the Settings writer. Close captures final geometry;
  quit drains any older write before flushing the latest snapshot. Startup clamps
  usable saved bounds to a current display's work area; missing/corrupt,
  wholly off-screen or sub-minimum geometry uses the 1360×860 default (clipped
  to the work area). The native minimum is 800×500, capped by smaller displays.
  On macOS, a safe AppKit geometry query measures the native title-bar inset
  once at startup: saved/clamped frame sizes convert to GPUI content sizes on
  open, preventing title-bar growth across restarts. No native window is
  created by that query. Malformed or newer window data is ignored on its
  own, preserving valid General preferences when geometry falls back. Demo
  mode neither reads nor writes preferences.
  **Settings** is a page over the detail pane like the plugin manager (sidebar
  footer row, `cmd-,`, the app menu; shown while `AppState::settings_page`
  equals the model's selection epoch) with eight sections: *General* (theme,
  reduce motion, developer harnesses: the app's own preferences, kept in
  `$FLEET_HOME/gui.json` by `prefs.rs`, written atomically off the UI thread;
  `--theme`, `FLEET_REDUCE_MOTION` and `--dev-harnesses` /
  `FLEET_GUI_DEV_HARNESSES` win over the file and the page says so), *Daemon*
  (`daemon_status`, the restart flow, the data root, socket and `config.toml`
  the app resolved itself, since fleetd reports no configuration), *Account
  proxy* (below), *Canopy* (below), *Harnesses* (`list_harnesses`, read-only), *Limits* (the
  agent limits, §9: `get_limits` when it opens and on `catalog_changed {
  limits }`; one inline editor at a time, owned by the detail view like a
  worktree's label field, checks each keystroke against the limit's unit and
  the bounds the daemon reported, sends one `set_limits` change per save
  (`Command::SetLimit`, answered by `Update::LimitSaved`), and Reset forgets a
  stored value; `model/limits.rs`), *MCP servers* (below) and *Plugins* (a
  link to the plugin manager). **MCP servers** (§10a; only against a daemon
  with `mcp_servers.catalog`, carried as `DaemonSummary.mcp` from the
  manifest, so an older fleetd shows no tab) lists the managed servers
  (`list_mcp_servers` when it opens and on `catalog_changed { mcp_servers }`)
  with a status badge derived from `status` and `auth_state` (ready, needs
  value, needs sign-in, signing in, refresh failing; a neutral "unknown
  state" for an auth state newer than the app) and, read-only under
  "From plugins", the servers the plugin catalog's inventories declare. The
  add/edit form (`model/mcp_form.rs`) edits config as text and every secret
  as a write-only slot: a reference, or a value fleet keeps; a stored value
  is never read back, a typed one moves into the save request on submit
  (`Command::SaveMcpServer`: `put_mcp_server`, then one
  `set_mcp_server_secret` per value with the revision the previous step
  answered) and the form and the masked fields keep none. Removal shows
  `list_mcp_server_usage` first. **Sign in** (`mcp_servers.oauth`) runs
  `start_mcp_sign_in`, hands the authorize URL to the app's opener
  (`opener.rs`; the headless harness and tests install one that only
  records) and waits on `wait_mcp_sign_in` in its own task, with Cancel
  (`cancel_mcp_sign_in`); **Sign out** is `mcp_sign_out`. One operation and
  one sign-in at a time, each numbered, a stale answer (another number, or an
  entry of a lower revision) dropped (`model/mcp_servers.rs`,
  `bridge/mcp_ops.rs`, demo `bridge/demo_mcp.rs`). The plugins & skills
  panel, for a project's defaults and a session alike, gains an "MCP servers"
  section (with `mcp_servers.selection`) whose rows send one-entry
  `PluginPatch { enable_mcp | disable_mcp }` patches and show the same
  `pending` as plugins. The account proxy section has two parts. The **connection card**
  (`model/account_proxy.rs`) connects (`set_account_proxy` with the typed address
  and a key *reference*; saved only when the check is ok), refreshes
  (`test_account_proxy`) and disconnects (`remove_account_proxy`); a `config.toml`
  connection can be refreshed there but not changed or removed. Below it the
  endpoint profiles travel as before: `list_endpoints`, `put_endpoint`,
  `remove_endpoint`, `test_endpoint` and one `get_session_route` per sampled
  live session (at most 24 per profile, summed per profile) travel as bridge
  commands (`bridge/endpoint_ops.rs`), each its own tokio task, answered by
  `Update::{Endpoints, EndpointDone, EndpointTested, Routes}` (an answer for
  an operation or question that is not the current one is stale and dropped);
  a refusal uses the daemon's own words and a missing method the shared
  stale-daemon wording (`bridge/error.rs`). `Session.endpoint` is kept on
  `SessionRow` so the page can say which sessions used a profile (a scan of the
  sessions when the page asks, never per event). The form's rules mirror
  `validate_profile` (`model/endpoint_form.rs`); a credential is only ever a
  reference, a key pasted into its field is refused and dropped, and nothing
  secret is in GUI state, events, logs or fixtures. fleet does not run or
  supervise a proxy and does not use its management API: the user runs it, fleet
  configures and validates the address.
  Demo mode answers the same commands from `bridge/demo_endpoints.rs` and
  `bridge/demo.rs`.
  **Canopy** (§10b; `model/canopy.rs`, `state/canopy.rs`, `views/settings_canopy.rs`,
  `bridge/canopy_ops.rs`) shows the Canopy account as one card per state:
  signed out, signing in, signed in and expired, plus one for an unavailable OS
  keychain and one for an older fleetd. Opening the page and **Refresh** ask
  Canopy (`refresh_canopy_account`). Every `catalog_changed { canopy }` and the
  re-read after a reconnect read fleetd's cached account (`get_canopy_account`,
  never the network), whatever page is open, because the account-change toast
  (§10b) needs it. Sign-in uses
  `start_canopy_sign_in` and `wait_canopy_sign_in`, its **Cancel** uses
  `cancel_canopy_sign_in`, and sign-out uses `canopy_sign_out` after a
  confirmation. The consent address is never shown, only copied on request.
  Every read and action is numbered, and an answer older than the one shown is
  dropped.
  **Catalog changes made elsewhere** (§4 `catalog_changed`; the GUI's
  subscription opts in): the events of one drained batch are folded into one
  plan (`model/catalogs.rs`) against the pages that are open, and each list on
  screen is read again once, by the same command its page sends when it
  opens: the plugin manager and Settings > Plugins re-list the catalog and its
  usage, the plugins & skills panel the catalog and, for the project it edits,
  its defaults (the panel says when it closes, `PluginsModel::end`), Settings
  > Account proxy the connection and the profiles, Settings > Canopy the cached account (`get_canopy_account`, no request to Canopy), Settings > Harnesses Claude's setting sources,
  Settings > Limits the agent limits, Settings > MCP servers and the panel the
  managed servers.
  The manager's "used by" also follows what it counts beyond the catalog: a
  project's defaults, a `session_plugins` change, a project or worktree
  removed (its defaults, its sessions), a session starting or ending (live
  sessions are counted apart). A **re-list** (a lagged or expired subscription,
  a new connection) or a full mailbox may have swallowed catalog changes, so
  it re-reads every open list and the harness list. Reads of a list are
  **single-flight with one trailing re-read** (`bridge/reads.rs`, the pattern
  of the Codex skills refresh): while one is in flight, further requests
  leave only the newest waiting, which starts once the read ends, so a burst
  of any size is at most two reads and the page ends on an answer from after
  it; the usage listing (a scan of every stored selection) is also read at
  most once a second, so a thousand sessions starting with the manager open
  cost about a read a second, not sixty. Every read is numbered and an answer
  older than one already delivered is dropped; the reads of a connection are
  aborted when it drops. The GUI's own changes show with their outcome: the
  answer carries the new state (a plugin entry as stored, a removed name, a
  saved profile, a project's defaults), which is applied at once, and the
  reads of that list that started before it are declared stale so none can
  undo it. Against a daemon that announces catalog changes (its manifest),
  the event then has the page re-read as for any change; against an older one
  the GUI re-reads after its own change itself, as before. A closed page does
  nothing: no request, and the event itself never notifies (only the answer
  does), so an idle window still draws no frame (`headless_idle` sends catalog
  changes in its heartbeat and counts requests too; `headless_catalogs` checks
  each page, a re-list and the usage triggers). The harness list and the Canopy
  account are the exceptions:
  - the harness list is app data (the pickers and the composer's model
    controls), so a `harnesses` change is always read again;
  - every `canopy` change does one cached `get_canopy_account` read for the
    account-change toast (§10b). `headless_idle` counts these apart and allows
    at most one per heartbeat.

  An answer equal to what is held notifies nothing.
  The composer's `/` (and Codex's `$`) typeahead lists the open session's
  skills and commands from the set the daemon pushes (§7): the pure model is
  `model/typeahead/` (trigger rule, a ranker ported from Canopy and checked
  against its shared vectors, the key state machine), the search index is built
  once per set revision and a keystroke searches it without allocating per
  row, and the popover is a `uniform_list` out of the composer's layout flow
  (`docs/design/overlays.md`).

## 12. Observability and performance discipline

- `tracing` everywhere, structured fields, spans per session/turn; no secrets
  in fields.
- Counters: live processes, git spawns, events/s, store batch sizes, queue
  depths, dropped/coalesced deltas, RSS. Exposed via `fleet status --metrics`.
- D5 delivery gauges in `daemon_status.counters`: `canopy.signals_sent`
  (accepted POSTs), `canopy.signals_dropped` (bounded queues or invalidated
  generations), `canopy.signals_failed` (terminal failures), and
  `canopy.signals_rate_limited` (local bucket exhaustion or HTTP 429). They hold
  no identifiers or content and reset at daemon start; older status answers
  without them decode as zero.
- Phase 10b ingest gauges, counted in turns: `canopy.ingest_sent` (accepted by
  Canopy), `canopy.ingest_dropped` (a full tap channel or store queue, or a
  closed eligibility generation) and `canopy.ingest_failed` (rows refused for
  good, refused by policy, or abandoned). `sent` and `failed` count a row only
  once its outbox delete has committed, so neither runs ahead of the outbox,
  and a row whose delete failed counts once, when it is sent again. Same rules
  as the signal gauges.
- `fleet bench` (`sessions`, `subscribers`, `delegation`, `worktrees`, `idle`,
  `procs`): starts its own `fleetd` in a temporary data root, drives N
  fake-harness sessions (scripted event rates; optionally each holding a real
  child process) and M worktrees through `fleet-client`, and reports p50/p99
  event latency (stamped in the harness with each event's *scheduled* emit
  time, so a stall counts against every event it delayed; read at the
  client), daemon
  RSS/CPU/fds (sampled from outside), store throughput, admission and eviction
  counts, as a table and JSON, with a verdict per SLO below. CI runs a small-N
  smoke with ceilings (`crates/fleet/tests/cli.rs`). The numbers, method and
  commands are in `docs/perf/scale.md`; the failure drills are
  `crates/fleet-daemon/tests/drills.rs` and `crates/fleetd/tests/drills.rs`.
- SLO targets (measured in Phase 8, results and method in
  `docs/perf/scale.md`): daemon idle CPU < 0.5%; daemon RSS < 100 MB +
  64 KB/session (excluding child processes; read after the idle window that
  follows streaming, not at the peak, which was within 1.5 MiB of it; measured
  34 KiB/session at 5,000 streaming sessions, 56 before the per-session
  memory work);
  event p99 < 20 ms at 1,000 sessions × 10 events/s; `ListSessions` page
  < 5 ms at 10k sessions; cold start with 1,000 worktrees < 500 ms to accept
  connections.
- **What a live session costs** (heap, fake harness, measured by
  `crates/fleet-daemon/tests/memory.rs` with a counting allocator, from the
  slope between 500 and 1,500 sessions): about 14 KiB, down from about 33 KiB.
  Two task cells (the actor's, 2.2 KiB, and the harness's), three
  tokio channels (a 640-byte `Chan` and one 32-slot block each) and the
  actor itself (0.9 KiB, boxed) are most of it; a parked session keeps about
  0.3 KiB. The rules that keep it there: **a task's future is as big as the
  largest set of locals alive across any one await**, so the actor boxes its
  cold paths (`begin`, commands, exit, fault, turn start/end, approvals) and
  holds itself by `Box`, and keeps the event path inline (no allocation per
  event); **a tokio channel allocates in blocks of 32 slots**, so a channel of
  232-byte `HarnessEvent`s cost 7.5 KiB at creation and 15 KiB once it had
  streamed, and the sink now queues `Box<HarnessEvent>` (288 bytes a block). The
  test fails a live session over 24 KiB of heap or a parked one over 1 KiB.
- **Memory not in the per-session slope.** The event journal holds at most
  64 MiB (shared by all subscribers). Beyond that each *stalled* subscriber can
  pin at most its lifecycle lane's 16 MiB plus 4 MiB of pending deltas: the lane
  stops growing when it overflows, and what it holds goes when the client polls
  again or its connection ends (the 15 s write timeout).
  Typical contents are far smaller (160-500 bytes an event: a full lane is
  2-8 MiB), so the 100 MB fixed part of the RSS budget assumes typical, not
  worst-case, content; a daemon with several simultaneously stalled clients
  can exceed it by their share for those seconds.

### Local verification binary cost

Git-dependent build identity is owned by binary packages (§4), keeping library
artifacts fresh across HEAD moves. Ignored-only live/performance test targets
are gated by non-default `live`/`perf` features; CI clippy opts in to compile
them without running them. Default verification links shared integration
harnesses, retaining separate processes for global allocators, subscribers,
caches and process drills. fleetd retains its binary harness because it covers
private configuration/build-guard internals. The agent test loop selects
`--lib --bins --tests`; CI still runs doctests. CLI stdio contracts exercise
`fleet serve mcp` via Cargo's binary path, without a separately built example fixture.

## 13. Platforms

macOS Apple Silicon first. Linux: daemon + CLI must build and pass tests
(CI). Windows: headless libraries and binaries compile for ARM64 and x64.
`fleet-proc` uses anonymous `KILL_ON_JOB_CLOSE` Job Objects and
`RegisterWaitForSingleObject`. A child is created suspended and resumes
after job assignment. If the supervisor ends between creation and
assignment, the suspended child stays suspended and runs no user code.
Windows does not recover named jobs after a supervisor restart. Daemon IPC
uses local named pipes with owner-only protected DACLs, mutual `TokenUser`
SID checks, file-based startup and instance locks, and fail-closed caller
classification. Windows `FileVault`, attachment storage, git worktrees,
harness adapters, and the GUI follow in later changes.

**Secure storage needs an OS keychain** (owner decision, 2026-11-10).
- The vault's key-encryption key lives in the macOS login Keychain or the
  Linux Secret Service (§8, "Sealed vault records"), and every vault entry is
  sealed: MCP sign-ins and stored MCP values alike.
- A host without a usable one (a Mac over SSH with no GUI session, Linux
  without an unlocked Secret Service) refuses every sealed secret, and never
  falls back to plaintext. That is a supported configuration with fewer
  features, not an error to work around.
- Every feature that stores a secret names that reason in its status output,
  and is listed in the README's "Secure storage and the OS keychain". That
  section is the user-facing record of this limitation.
- Windows gets a Credential Manager backend with the Windows port, specified
  in §8 ("Sealed vault records", *Windows*) and not built yet.
