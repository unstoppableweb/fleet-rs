<p align="center"><img alt="fleet logo" src="docs/assets/fleet.png" width="200"></p>

<h1 align="center">fleet</h1>

<p align="center"><strong>Run hundreds of coding agents across hundreds of worktrees, from one fast native app.</strong></p>

<p align="center">
  <img alt="Rust 1.99" src="https://img.shields.io/badge/rust-1.99-orange?style=flat-square&logo=rust" />
  <img alt="macOS Apple silicon" src="https://img.shields.io/badge/macOS-Apple%20silicon-black?style=flat-square&logo=apple" />
  <img alt="Linux daemon and CLI" src="https://img.shields.io/badge/Linux-daemon%20%2B%20CLI-informational?style=flat-square&logo=linux&logoColor=white" />
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/session-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/images/session-light.png">
    <img alt="The fleet desktop app shows a demo project with worktrees and sessions in the sidebar. A running Claude session shows a subagent, a plan and tool calls." src="docs/images/session-light.png">
  </picture>
</p>

> **Experimental early software.** This project is under active development and is not ready for production use. Interfaces, data formats and behavior can change without notice, and a release can contain bugs that lose data. Use it at your own risk.

---

fleet is a **meta-harness** for coding agents. It doesn't replace Claude Code,
Codex or your favourite ACP agent: it runs them for you, side by side, each in
its own git worktree, and lets them talk to each other.

- **Many agents, many worktrees.** Spin a worktree up in a second, start one
  or several agents in it as tabs, park them when idle, pick them back up
  later. Built to stay smooth at 1,000s of sessions.
- **Cross-provider subagents.** A Claude session can delegate to Codex (and
  the other way round), to any depth, and gets a notice when its delegates
  finish. Stopping a parent never takes its children down unless you ask.
- **Bring your existing checkouts.** Scan a repository for the worktrees you
  already have and track them, without fleet ever moving, rewriting or
  deleting them.
- **One daemon, many front ends.** A small background daemon (`fleetd`) owns
  everything; the desktop app, the `fleet` CLI and an MCP server (stdio or
  HTTP) are thin clients on top of it. Close the app and your agents keep
  working.
- **Account proxy routing.** Route Claude Code and Codex through a
  [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) account pool,
  with each chat kept on one account.
- **Plugins and skills per session.** Install Claude or Codex plugins once,
  then switch plugins and individual skills on or off for any session; fleet
  translates between the provider formats.

## Status

- **Platforms.** macOS on Apple silicon is the first-class target. The daemon
  and CLI also build and test on Linux. Windows is not supported yet.
- **Releases.** There are no release binaries yet: build from source (below).
- **Stability.** There is no stable release. Commands, the config file, the
  wire protocol and the on-disk store can change between commits.

## Getting started

### Prerequisites

- **Rust** via [rustup](https://rustup.rs). The repository pins its toolchain
  (1.99), so rustup fetches the right one on the first build.
- **git**.
- **At least one agent CLI**, installed and logged in:
  [Claude Code](https://docs.anthropic.com/en/docs/claude-code) (`claude`),
  [Codex](https://github.com/openai/codex) (`codex`), or an
  [ACP](https://agentclientprotocol.com) agent (needs Node.js 22+).
- **macOS, for the desktop app:** the Xcode Command Line Tools
  (`xcode-select --install`). The full Xcode is not required.
- **An available OS keychain, for the secrets fleet stores** (MCP sign-ins
  and `fleet mcp-server secret set` values): the macOS Keychain, an
  unlocked Secret Service on Linux, or Windows Credential Manager. Without
  one, fleet refuses to store them rather than keeping them in plaintext. See
  [Secure storage](#secure-storage-and-the-os-keychain).

### Install

```bash
git clone https://github.com/unstoppableweb/fleet-rs.git
cd fleet-rs
scripts/build.sh --install      # builds fleetd, fleet and fleet-gui; copies them to ~/.local/bin
```

That builds everything in release mode, which takes a few minutes the first
time, and installs the three binaries side by side. `scripts/build.sh --help`
lists the options: `--install DIR` for another location, `--no-gui` for the
daemon and CLI only (the default on Linux), and `--debug` for a quicker build.
Without `--install`, the binaries stay in `target/release`.

On Linux and macOS, `scripts/build.sh --ext-host --install` also builds and
installs the experimental `fleet-ext-host` worker beside `fleetd`. Use a
trusted directory and regular files, not symbolic links. The worker is off
by default. With `ext-host`, a local user or Claude agent can use
`fleet run ext` to call the approved `probe` extension in a live Claude
session with full access, a dedicated process and a Fleet tool grant.

<details>
<summary>Prefer plain <code>cargo install</code>?</summary>

```bash
cargo install --locked --path crates/fleetd     # the daemon
cargo install --locked --path crates/fleet      # the CLI (also the MCP server)
cargo install --locked --path crates/fleet-gui  # the desktop app (macOS)
```

</details>

The CLI and the app start the daemon when it isn't already running. They look
for `fleetd` next to their own binary, then on your `PATH` (or wherever
`$FLEETD_BIN` points).

### First run

Register a repository, give an agent its own worktree, and ask it something:

```bash
fleet project add ~/code/my-app            # a local checkout or a git URL
fleet wt new my-app --slug fix-retry       # a fresh worktree on branch fleet/fix-retry
fleet session new --harness claude --worktree my-app/fix-retry \
  --prompt "Find why the retry loop never backs off" --wait
```

Or open the desktop app and do the same from there:

```bash
fleet-gui
```

Everything fleet knows lives under `~/.fleet` (override with `--home` or
`$FLEET_HOME`). `fleet status` shows the daemon, `fleet daemon stop` stops it, and `fleet daemon restart` swaps in the `fleetd` next to `fleet` (do it after rebuilding: a daemon keeps running the binary it started from, and `fleet status` and the app warn when it is not the build they came with).

> [!TIP]
> Want to look around without spending tokens? `fleet-gui --demo 2000` runs the
> app against 2,000 synthetic sessions, and `--harness fake` gives you a
> scripted agent on the CLI. The scripted `fake` harness is hidden from the
> GUI's pickers unless you launch with `fleet-gui --dev-harnesses` (or set
> `FLEET_GUI_DEV_HARNESSES=1`); `--demo` always shows it.

## Using fleet

### Projects and worktrees

A **project** is a repository. fleet keeps its own bare mirror of it and
creates **worktrees** from that mirror, under `~/.fleet/worktrees`, so your
own checkout is never touched.

```bash
fleet project add git@github.com:me/my-app.git --name my-app
# already have it cloned? build the mirror from that clone instead of downloading it
fleet project add git@github.com:me/my-app.git --seed-from ~/code/my-app
fleet wt new my-app --base main --slug spike
fleet wt list                              # status, ahead/behind, changes
fleet wt rm my-app/spike
```

**Already have worktrees?** Point the project at your checkout, scan it, and
attach what you want tracked. Scanning only happens when you ask, and attached
worktrees are only ever read, never moved or deleted:

```bash
fleet project set-repo my-app ~/code/my-app
fleet wt scan my-app                       # lists your checkout and its linked worktrees
fleet wt attach my-app ~/code/my-app-hotfix
fleet wt attach my-app --all               # everything the scan found
fleet wt detach <worktree>                 # stop tracking; files stay where they are
```

### Sessions and tabs

A **session** is one agent conversation. A worktree can hold several
top-level sessions, shown as **tabs**; delegated subagents hang off their
parent instead.

```bash
fleet session new --harness codex --worktree my-app/spike --mode accept-edits
fleet session send <session> "Now add a regression test" --wait
fleet session attach <session>             # recent transcript, then follow live
fleet session approve <session> <request>  # answer a pending permission request
fleet session park <session>               # free the agent process, keep it resumable
fleet tabs my-app/spike                    # the worktree's tabs, in order
```

Autonomy is per session: `--mode ask` (the default),
`accept-edits`, `plan` or `full-access`. fleet never escalates a session past
the mode it was created with.

### Delegation across agents

Every session gets a small set of fleet tools, wired in automatically:
`fleet_delegate`, `fleet_delegate_output`, `fleet_delegates`,
`fleet_delegate_message`, `fleet_delegate_stop`, `fleet_send_message` and
`fleet_sessions`. That's how a Claude session hands work to Codex, or a
delegate hands work to its own delegates.

- Delegates run in the same worktree or a new one, with any harness.
- A parent is told when each delegate finishes; notices are batched so a busy
  tree doesn't flood it.
- Nesting goes 10 levels deep by default; each tree runs up to 8 delegates at
  once and queues the rest.

```bash
fleet session tree <session>               # the whole delegation tree
fleet session stop <session>               # stops this session only
fleet session stop <session> --tree        # ...and every descendant
```

### Desktop app

`fleet-gui` shows every project, worktree and session in one sidebar, with
live status, tabs per worktree, streaming transcripts, approvals, subagent
trees and plugin toggles. It is a native [GPUI](https://www.gpui.rs) app (the
UI framework behind the Zed editor) and stays responsive with 10,000 sessions
loaded. It connects to the same daemon as the CLI, so you can mix both freely.

**Settings** (`cmd-,`, or the gear under the sidebar) holds the app's own
preferences (theme, reduced motion), the daemon's status, files and restart,
what each harness offers, and the account proxy: add, edit and remove endpoint
profiles, **Test** one to see whether it answers, whether the key works, which
models it lists and its version, and see which sessions use it and which proxy
accounts served them. fleet does not run a proxy or manage its accounts; you
run [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) yourself.

### MCP: drive fleet from any agent

`fleet serve mcp` exposes fleet's own tools (projects, worktrees, sessions,
delegation) to any MCP host:

```bash
claude mcp add fleet -- fleet serve mcp    # Claude Code, over stdio
```

For Codex, add `[mcp_servers.fleet]` with `command = "fleet"` and
`args = ["serve", "mcp"]` to `~/.codex/config.toml`. For HTTP (loopback only,
bearer token), run `fleet serve mcp --http`, or let the daemon serve it
permanently with `[daemon.mcp_http] enabled = true`. Run `fleet serve mcp --help`
for configuration examples for each host.

### Account proxy

If you pool accounts behind
[CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI), fleet can route
Claude Code and Codex through it. Each chat stays on one account, and
delegates follow their parent. Add a connection to `~/.fleet/config.toml`:

```toml
[[account_proxy]]
name = "cpa"
url = "http://127.0.0.1:8317"
client_key = "env:CPA_CLIENT_KEY"   # or file:PATH, or keychain:SERVICE/ACCOUNT

[claude]
account_proxy = "cpa"               # new Claude sessions route through it

[codex]
account_proxy = "cpa"
```

Then `fleet endpoint test cpa-claude` (or **Test** in the desktop app's Settings)
checks the route, and
`fleet session route <session>` shows which accounts served a session. Opt a
single session out with `fleet session new --no-endpoint`.

**Google account risk.** Antigravity uses its own sign-in by default. Leave
both `[antigravity] account_proxy` and `quota_account_proxy` unset to avoid
default proxy routing and proxy quota reads. An explicitly selected Gemini
profile can still point at CLIProxyAPI. A Google-issued Gemini API key is
not a subscription sign-in.
If CLIProxyAPI reuses your subscription sign-in for routing or quota instead,
it holds and uses that credential outside Google's Antigravity client; fleet
does not read or keep the sign-in credential. With `quota_account_proxy`,
the proxy uses that sign-in to call Google's internal quota endpoint for the
same Google account that native `agy` uses. Google's
[Antigravity terms](https://antigravity.google/terms) (section 6) state:
“[…] using entitlements or credentials […] directly within third-party
software, tools, or services outside the official Antigravity
runtime; […]” Use this opt-in path only with an account you
accept losing.

Setting `[antigravity] account_proxy` in `config.toml` opts you in for the
whole daemon. An Antigravity root session an agent creates uses that default.
Use `fleet session new --no-endpoint` to opt that session and all its
Antigravity delegates out of the default route. If you record an opt-out
on an ancestor later, already-running descendants keep their route until
they end or you stop them.

Credentials are always *references* (`env:`, `file:`, `keychain:`): fleet reads
them when it needs them and never stores, logs or forwards the value itself.

### Plugins and skills

```bash
fleet plugin add-marketplace https://github.com/<owner>/<plugins-repo>.git
fleet plugin add ~/code/my-plugin            # a single plugin directory or git URL
fleet plugin add-marketplace <src> --preview # what a marketplace holds, adds nothing
fleet plugin add-marketplace <src> --only ud-rust
fleet plugin update ud-rust                  # re-read it from its source (or --all)
fleet plugin usage ud-rust                   # which projects and sessions select it
fleet plugin approvals                      # current extension approvals, newest first
fleet plugin skills ud-rust                # what a plugin provides
fleet project plugins my-app --enable ud-rust
fleet session plugins <session> --disable-skill ud-rust:rust-docs
fleet session commands <session>           # what the composer's / menu lists
```

Plugins can be in Claude, Codex or agent-plugins layout; fleet projects each
into the format the session's harness expects. Changes apply at the session's
next turn and never interrupt a running one. `fleet session commands` lists
the skills and commands a session offers (`$name` skills on Codex) with its
plugins laid over the agent's own list, so a switch shows up at once.

The extension approval upgrade requires a new approval for each project and
existing session that needs the extension. After that, an earlier approval
stays valid when an agent switches the plugin on again.
Fleet refuses an approval from an agent that Fleet started.
Another program running as your user can approve an extension. Use
`fleet plugin approvals` to see current approvals. The notice reports a
change but does not prove who made it.
Removing a project approval removes pending session copies but keeps ready copies.

### Import from Canopy

```bash
fleet import canopy                          # what Canopy holds, and what fleet already has
fleet import canopy --all --dry-run          # preview the default selection
fleet import canopy --projects --skills --mcp --attach-worktrees
fleet import canopy --mcp "Search Tool"      # by name or id; --from DIR for a data directory
```

Brings over code projects (a checkout of yours is mirrored; a clone Canopy
keeps in its own folder is cloned from its remote), standalone skills and MCP
servers (wrapped in local plugins under `~/.fleet/imports`), plugin
marketplaces and the plugins you selected. Canopy is only read. Secret values
(MCP environment variables, headers, tokens) are **never copied**: the imported
server refers to `${FLEET_MCP_...}` variables and the output names the ones to
set. Running it again changes nothing that is already in fleet. The desktop app
has the same flow under "Import from Canopy".
Import from Canopy is not available on Windows yet.

### ACP agents

Enable ACP adapters, or add your own agent, in `~/.fleet/config.toml`:

```toml
[acp]
agents = ["claude-acp", "codex-acp"]   # presets (npm packages under ~/.fleet/acp)
default_agent = "claude-acp"

[[acp.custom]]
id = "my-agent"
command = "/usr/local/bin/my-agent"
args = ["--acp"]
```

`fleet harnesses` lists what the daemon can run.

To require Full Access and an Anthropic account proxy, add these lines to
`[[acp.custom]]`. Use the adapter's variable names. Restart `fleetd`.

```toml
permission_modes = ["full_access"]
required_account_proxy = { api = "anthropic", default_profile = "cpa-claude", base_url_env = "AGENT_BASE_URL", bearer_env = "AGENT_BEARER_TOKEN" }
```

Fleet refuses handoffs to agents that require an account proxy, both at queue
time and when it reads a saved handoff. Fleet does not launch the target.

To enable the ri preset, set `[ri].binary` to the absolute path of the ri
executable and restart `fleetd`. Fleet launches the preset from that path and
passes endpoint credentials only to the configured executable. Select ri
with `--harness acp --agent ri`. The preset supports Full Access only. Fleet
stores ri state separately for each workspace under the Fleet home. For
routed sessions, use an OpenAI Chat endpoint. ri requires a gateway route
for OpenAI Chat endpoints with static headers.

The daemon registers Antigravity by default but does not select it. An
explicit `[acp].agents` list replaces that default. To disable only the
built-in preset, set `enabled = false` in `[antigravity]` and restart `fleetd`.

**Native Antigravity terms.** Section 6 of Google's
[Antigravity terms](https://antigravity.google/terms) permits Fleet to run
unmodified `agy` through ACP. `agy` signs in directly; Fleet never handles
the credential. Violations may suspend Antigravity access, with an appeal
path and no impact on the broader Google account. Agents can use Antigravity
by default. To control cost and quota, set `[antigravity] delegates = false`
to opt out of agent launches. Fleet does not cap sessions or automatic turns
per account. Your plan quota limits use, and Fleet respects quota stops.

### Configuration

The daemon reads `~/.fleet/config.toml` at start-up. Every section is
optional, and unknown keys are rejected so a typo can't silently do nothing.
The annotated reference is at the top of
[`crates/fleetd/src/config.rs`](crates/fleetd/src/config.rs). Commonly used
settings:

| Section | What it sets |
|---|---|
| `[claude]`, `[codex]` | `enabled`, `binary`, `extra_args`, `account_proxy` or `endpoint` |
| `[acp]` | ACP presets, custom agents, the Node.js binary |
| `[[account_proxy]]` | CLIProxyAPI connections |
| `[[endpoints]]` | other gateways (Anthropic or OpenAI wire APIs) |
| `[daemon]` | concurrency budgets; `[daemon.mcp_http]` for the HTTP MCP server |

### Secure storage and the OS keychain

Fleet seals its stored secrets with AES-256-GCM.
These include managed MCP sign-ins, the Canopy account key and the Remote Control identity.
They also include values from `fleet mcp-server secret set`: bearer tokens, client secrets, environment values and headers.
The operating system keychain holds the encryption key:

| Platform | Where the key lives |
|---|---|
| macOS | the login Keychain, item "fleet Safe Storage" |
| Linux | the Secret Service default collection (for example GNOME Keyring), which must be unlocked |
| Windows | Windows Credential Manager generic credential `fleet Safe Storage/<account>` (`keychain:SERVICE/ACCOUNT` user references remain macOS-only) |

**No keychain, no stored secrets.** When the keychain cannot be used, fleet
refuses to store or read those secrets. It never falls back to plaintext, and
it never prompts in the background. This is deliberate, and it matches what
Canopy does. It happens:
- on a Mac reached over SSH with no GUI session, or after you chose Deny;
- on Linux without a Secret Service, or with its default collection locked:
  headless servers and most containers.

What you see:
- `fleet mcp-server login` is refused before it opens the browser, and
  `fleet mcp-server status` shows the server signed out with "the OS keychain
  is unavailable or locked". A sign-in stored earlier is kept. It comes back on
  its own within about a minute if a waiting macOS prompt is allowed late.
  Otherwise it comes back at the next `login` or daemon start.
- `fleet mcp-server secret set` is refused with the same reason, and a session
  skips a server whose stored values it cannot read, with a notice saying the
  OS keychain is unavailable or locked. The stored values are kept, and the
  server comes back once the keychain answers.
- `fleet canopy login` is refused before it opens the browser, and
  `fleet canopy status` shows `signed out (the OS keychain is unavailable or
  locked)`. A Canopy sign-in stored earlier is kept, and comes back on its own
  once the keychain answers.
- Remote Control needs the keychain for its identity key.
  If the keychain is unavailable, Remote Control stays off.
  `fleet remote status` names the reason `storage_unavailable`.
  Fleet keeps the saved enable preference and identity.
  Remote Control can start when the keychain answers.
  This key protects browser access and Canopy web's agents (`hosted`).
  The person enables Remote Control and pairs controllers with `fleet remote pair`.

**Upgrading.** Values stored by an earlier fleet as plaintext files are sealed
once the keychain has answered (shortly after the first start that uses it),
or the first time they are used; until then they stay as they were. Sealing
rewrites the files, but old disk blocks, snapshots and backups can still hold
the plaintext, so rotate static credentials (bearer tokens, API keys) you
stored with `secret set` before the upgrade. If you go back to an earlier
fleet, it cannot read the sealed values: it shows those servers signed out,
or skips them in sessions, until you sign in or set the values again (the
next upgrade seals them again). Keep the files
`$FLEET_HOME/secrets/vault-header` and any `vault-header.lost-*` beside it:
they hold the keys every sealed value is encrypted with, wrapped by the
keychain's key, and without them those values cannot be read. A
`vault-header.lost-*` is a header whose keychain key went missing (for
example after `$FLEET_HOME` moved): its values come back if that key does.

Not affected: credentials you manage yourself through references, which fleet
reads when it needs them and never stores. On a host without a keychain, use
`env:NAME` or `file:PATH`. `keychain:SERVICE/ACCOUNT` references are
macOS-only and read the same login Keychain, so they fail there too.

On macOS, the first start after an upgrade of an unsigned build may ask once
whether `fleetd` may use "fleet Safe Storage". Choose Always Allow.

## How it works

```text
  fleet-gui        fleet (CLI)       fleet serve mcp (stdio / HTTP)
       \               |               /
        +---- local socket, authenticated ----+
                       |
                    fleetd ─── SQLite (WAL)       ~/.fleet/fleet.db
                       |  └─── bare git mirrors   ~/.fleet/repos
                       |
       claude  ·  codex app-server  ·  ACP agents      (one process per
         each in its own worktree, with fleet tools     live session, or
         injected for delegation and messaging          pooled)
```

The daemon only keeps an actor for sessions that are live. Idle ones are
parked: their process is released and they resume on the next message.
Transcripts are stored once and paged on demand, and every client
subscription is bounded, so one slow client can't slow down the others.

**Measured** on an M3 Ultra (shared machine; method and caveats in
[`docs/perf/scale.md`](docs/perf/scale.md)):

| | Target | Measured |
|---|---|---|
| Idle CPU, 1,000 parked + 256 live sessions | < 0.5% | 0.017% |
| Daemon memory at 1,000 streaming sessions | < 162 MiB | 84 MiB |
| Event delivery p99, 1,000 sessions × 10 events/s | < 20 ms | ~2.3 ms |
| Session list page with 10,000 sessions (p99) | < 5 ms | 0.46 ms |
| Restart with 1,000 attached worktrees, until every status is back | — | 84–498 ms, 0 git processes |

## Safety

- fleet's state lives under `~/.fleet`. It never writes to `~/.claude` or
  `~/.codex`, and never modifies a checkout you attached.
- Agents run with the autonomy you chose. fleet never passes
  `--dangerously-skip-permissions`, and never raises a session's permission
  mode on its own.
- The daemon listens on a per-user socket with a challenge-response handshake.
  HTTP endpoints (MCP, the gateway) bind to loopback only and need a token.

## For maintainers

fleet is a Rust workspace of 23 crates:

| Area | Crates |
|---|---|
| Binaries | `fleetd` (daemon), `fleet` (CLI and MCP), `fleet-gui` (desktop app) |
| Core | `fleet-core` (domain types), `fleet-protocol` (wire), `fleet-store` (SQLite), `fleet-daemon` (services, broker, server), `fleet-client` |
| Systems | `fleet-git`, `fleet-github`, `fleet-proc` (process supervision), `fleet-gateway` (HTTP proxy), `fleet-plugins`, `fleet-mcp`, `fleet-oauth`, `fleet-import` |
| Canopy and Remote Control | `fleet-canopy`, `fleet-relay`, `fleet-remote` |
| Harnesses | `fleet-harness` (the driver interface and a fake agent), `fleet-harness-claude`, `fleet-harness-codex`, `fleet-harness-acp` |

[`CONTRIBUTING.md`](CONTRIBUTING.md) has the short version for contributors.
Before sending a change, run these core checks (`docs/agents/rust.md` has
the exact CI commands, with the `live` and `perf` feature flags):

```bash
cargo fmt --all --check
cargo clippy --workspace --exclude fleet-gui --exclude fleet-ext-host --all-targets -- -D warnings
cargo test --workspace --exclude fleet-gui --exclude fleet-ext-host
cargo clippy -p fleet-gui --all-targets -- -D warnings   # macOS
cargo test -p fleet-gui                                  # macOS
```

- **Read first:** [`AGENTS.md`](AGENTS.md) (rules for humans and coding agents
  alike), [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) (the design contract:
  change it in the same commit as code that contradicts it).
- **UI work** follows [`DESIGN.md`](DESIGN.md). Check the UI with the headless
  renderer (`cargo run --release -p fleet-gui --features headless --example
  headless_shots`), which writes screenshots without opening a window.
- **Performance** is the primary requirement. `fleet bench` (`sessions`,
  `subscribers`, `delegation`, `worktrees`, `idle`, `procs`) drives a private
  daemon with the fake agent and reports against the targets in ARCHITECTURE
  §12. Failure drills live in `crates/*/tests/drills.rs`; the full-disk one
  needs `FLEET_DRILLS=1`.
- **Live tests** against real Claude/Codex are `#[ignore]` and need
  `FLEET_LIVE_TESTS=1`.
- **Reference material** (Canopy, Zed, T3 Code, the ACP and agent SDKs)
  checks out into the gitignored `references/` via
  `scripts/fetch-references.sh`. Findings with citations are in
  [`docs/research/`](docs/research/). The Canopy and agent-plugins
  repositories are not public, so those two clones fail without access and
  the script goes on; citations into them cannot be checked from outside.
- **Agent skills.** [`skills/fleet-cli`](skills/fleet-cli/SKILL.md) and
  [`skills/fleet-mcp`](skills/fleet-mcp/SKILL.md) teach coding agents to drive
  fleet through the CLI and the MCP server. Any change to a command, flag or
  MCP tool updates them in the same commit; the `skill_drift` tests fail when a
  name goes missing or stale. (`.claude/skills/` is different: it guides agents
  working on this repository.)
- **Commits** follow [`.claude/skills/commit-messages`](.claude/skills/commit-messages/SKILL.md).

## Acknowledgements

fleet borrows ideas, and its look, from Canopy (by Unstoppable Domains). It is built on
[GPUI](https://www.gpui.rs) from [Zed](https://zed.dev), and takes cues from Zed
and [T3 Code](https://github.com/pingdotgg/t3code) for agent protocols and
transcripts.

## Reporting issues

- **Bugs and feature requests:** open an issue at
  [github.com/unstoppableweb/fleet-rs/issues](https://github.com/unstoppableweb/fleet-rs/issues).
  Include the output of `fleet status`, your OS, and the steps to reproduce.
  Issues are public: before you paste, remove local paths, user names and
  anything else private, and never paste tokens, keys or transcripts that
  hold secrets.
- **Security vulnerabilities:** do not open a public issue. Follow
  [`SECURITY.md`](SECURITY.md).
- **Contributions:** see [`CONTRIBUTING.md`](CONTRIBUTING.md).

## License

fleet-rs is licensed under the MIT License. See [LICENSE](LICENSE).
