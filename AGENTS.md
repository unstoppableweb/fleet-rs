# fleet-rs contributor instructions

fleet-rs is a pure-Rust meta-harness: a portable daemon (`fleetd`) that runs and
coordinates coding agents (Claude Code, Codex, ACP agents) across many git
worktrees, with a GPUI desktop app, a CLI, and stdio/HTTP MCP layered on top.
**Performance at scale (1,000s of worktrees/sessions) is the primary mandate.**

## Read first

- `docs/ARCHITECTURE.md` — the design contract. Changes that contradict it
  must update it in the same change, with the reason.
- `docs/agents/rust.md` — Rust posture and the exact verification commands.
- `DESIGN.md` — Before building or changing UI, read `DESIGN.md` (and the `docs/design/` topic files it points to).
- `docs/research/` — findings from Canopy, Zed, T3 Code, ACP, Claude
  stream-json and Codex app-server, with `path:line` citations into
  `references/`.
- `skills/` — agent-facing skills that teach coding agents to *use* fleet
  (`skills/fleet-cli`, `skills/fleet-mcp`). Not to be confused with
  `.claude/skills/` below, which guides agents *working on this repo*.

## References

`references/` (gitignored, read-only) holds shallow checkouts of canopy,
agent-plugins, zed, t3code, agent-client-protocol, claude-agent-sdk-python,
the packed TS Claude Agent SDK, the Codex app-server JSON schema generated from
the installed CLI, and `cli-help/`. Refresh with `scripts/fetch-references.sh`.
Never modify anything under `references/`, and never build Zed.

## Skills

Contributor skills (how to work on this repo) live in `.claude/skills/`.
Commits follow `commit-messages`. The skills that teach agents to use fleet live
in the top-level `skills/` (see the rule below), not here.

## Rules for every change

- **Merge PRs through main's merge queue**, using `gh pr merge --auto --squash`
  or GitHub's queue button; never merge directly or bypass the queue. The queue
  tests the latest `main` plus earlier queued PRs, so a branch does not need
  `main` re-merged just to be current. Resolve actual conflicts when needed.
  Required checks are `lint (fmt, clippy)`, `linux (headless crates)` and
  `deny`.

- **Never open GUI windows.** Agents must not run `fleet-gui` (or anything
  that creates an on-screen window): a person's desktop may be in use. Visual
  checks and GUI perf measurements go through the headless renderer
  (GPUI `HeadlessAppContext` + `gpui_platform::current_headless_renderer()`),
  never a real window.

- **Keep the agent skills current.** A change to the CLI surface (adding,
  removing or renaming a command, flag or argument, or changing what one does)
  or to the MCP tools (adding, removing or renaming a tool or parameter, or
  changing its behavior or limits) updates `skills/fleet-cli` and/or
  `skills/fleet-mcp` in the same change. The drift tests
  (`crates/fleet/tests/cli/skill_drift.rs`,
  `crates/fleet-mcp/tests/integration/skill_drift.rs`
  and, for the delegation tools, `crates/fleet-daemon/src/broker/catalog.rs`)
  fail when a command, flag or tool name is missing from or stale in the
  skills, and name the file to edit. They check names only: re-read the prose
  for anything whose behavior you changed.

- Leave the workspace green: run the commands in `docs/agents/rust.md`
  (fmt, clippy `-D warnings`, tests) before declaring work done, and report
  failures honestly with output.
- **CI checks Linux only.** CI runs on GitHub-hosted Linux runners, and the
  project uses no self-hosted runners. A change that touches `fleet-gui` or
  macOS-only code (`cfg(target_os = "macos")`) runs the macOS commands in
  `docs/agents/rust.md` locally and reports them in the PR.
- Stay within the task you were given. Flag adjacent issues instead of fixing
  them silently.
- Crate boundaries (ARCHITECTURE §2) are enforced by review: harness crates
  never depend on `fleet-daemon`; only `fleet-gui` depends on GPUI; `fleetd`
  must build headless on Linux.
- Tests follow the policy below: prove every change red-green, but commit
  tests only for critical components.
- Never put secrets in logs, fixtures, events, or harness config files.
- Never write to the user's `~/.claude`, `~/.codex`, or the user's own repo
  checkouts from fleet code paths; fleet state lives under `$FLEET_HOME`.

## Test policy

CI time is paid on every push by every agent, so the committed suite is kept
to tests that guard something expensive to get wrong. (Adapted from Canopy's
"retain durable tests, not every development probe", revised for fewer
committed tests and more local red-green proof.)

**Prove every change red-green, locally.** Write the test first, see it fail
for the intended reason, make it pass. For ordinary changes that test is
scratch work and is never committed:

- Put it in the crate's one scratch binary, `crates/<crate>/tests/scratch/main.rs`
  (gitignored), as a module per topic, and run it with
  `cargo test -p <crate> --test scratch <topic>::`. Never one `scratch_*.rs`
  file per topic: each extra test binary links the crate graph again.
- When it needs private items, use an inline `#[cfg(test)] mod scratch { … }`
  in the module and delete it before committing.
- Say in the PR what you proved and how ("red: … / green: …").

**Commit tests only for critical components and contracts:**

- **Wire protocol and compatibility.** `fleet-protocol` frames and serde
  shapes; the recorded-transcript replays of the Claude, Codex and ACP
  adapters (fixtures scrubbed of emails, org names and tokens) and of
  `fleet-github`; MCP tool schemas (`fleet-mcp`, `broker/catalog.rs`); the CLI's
  JSON output and exit codes (`crates/fleet/tests/cli.rs`).
- **Store and migrations.** `fleet-store`, and the daemon's `tests/mcp` migrations.
- **Concurrency and race guards.** The delegation broker and its queue, waits,
  shutdown/resume, interrupted turns, the event-bus journal, and
  `fleet-proc`'s process-group reaping.
- **Security boundaries.** Auth and tokens (`fleet-oauth`, gateway and
  account-proxy auth, session token routes), secrets (vault, keychain),
  permission and approval policy, and plugin isolation (never writing to the
  user's `~/.claude` or `~/.codex`).
- **Skill drift.** `crates/fleet/tests/cli/skill_drift.rs`,
  `crates/fleet-mcp/tests/integration/skill_drift.rs`.
- **A few end-to-end smoke paths.** The CLI end to end, `fleetd` start and
  stop, the daemon's projects/worktrees/sessions path, and the headless
  typeahead check.

**No new committed test per PR by default.** A reviewer may ask for one only
when the change touches a critical area above. A bug fix in a critical area
commits (or extends) a test that fails when the fix is reverted. Prefer extending an existing contract test over adding a new file, and never
add a new integration test binary for one test: put the module in the crate's
`tests/integration/` binary. Don't commit tests that restate the
implementation (constants, defaults, getters, a match copied row for row),
duplicate a retained test, or snapshot output without an independent oracle.
Live-only targets require the `live` Cargo feature, remain `#[ignore]`d, and
require `FLEET_LIVE_TESTS=1`: for example,
`FLEET_LIVE_TESTS=1 cargo test -p fleet-harness-claude --features live --test live -- --ignored`.
Ignored-only performance targets require `--features perf`. CI clippy enables
both feature sets to compile these targets without executing them.
