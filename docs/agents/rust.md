# Rust posture

This file is authoritative for this repo: every agent working here reads it
before running a verification step, and it takes precedence over any default
a skill would otherwise assume. Keep it short enough to read in full.

## Detected facts

| Fact | Value | Source |
|---|---|---|
| Edition | 2024 | `[workspace.package].edition` |
| MSRV | 1.99 (toolchain pinned to 1.99.0) | `rust-version`, `rust-toolchain.toml`, `clippy.toml` |
| Async runtime | tokio (multi-thread) everywhere except `fleet-gui`'s UI thread (GPUI executors; bridged via `gpui_tokio`) | `[workspace.dependencies]` |
| `no_std` | no — std is linked | crate roots |
| Unsafe policy | denied by default (`unsafe_code = "deny"`); a crate that needs it (e.g. `fleet-proc` for OS calls) opts in with a crate-level `#![expect(unsafe_code, reason = "...")]` (a crate with a single call, e.g. `fleet-gui`'s Dock icon, puts `#[expect]` on that block instead), and every block carries `// SAFETY:` | `[workspace.lints]` |

## Commands

PRs merge through `main`'s merge queue: use `gh pr merge --auto --squash`
or the queue button, never a direct merge or an admin bypass. The queue tests
each change on the latest `main` plus earlier queued PRs; do not re-merge
`main` into a branch merely to bring it current. Resolve actual conflicts.
The required checks are `lint (fmt, clippy)`, `linux (headless crates)` and
`deny`. CI runs these for every PR and `merge_group`, including docs-only
changes. CI runs on GitHub-hosted Linux only.

The `main` merge queue ruleset
uses squash and `ALLGREEN`, with three concurrent builds and one or two PRs
per merge group (no minimum-size wait). Required checks have 90 minutes to
report. There are no bypass actors. If a queued check fails, inspect the
`merge_group` run, fix the cause and enqueue the PR again.

```bash
export CARGO_BUILD_JOBS=8
cargo metadata --no-deps --format-version 1 |
  jq -r '.packages[] | select(.name != "fleet-ext-host") | "--package=" + .name' |
  xargs cargo fmt --check
# Compile opted-in targets without running live/perf tests.
cargo clippy --workspace --exclude fleet-ext-host --all-targets --features \
  fleet-daemon/live,fleet-daemon/perf,fleet-git/perf,fleet-remote/perf,fleet-harness-acp/live,fleet-harness-claude/live,fleet-harness-codex/live,fleet-plugins/live \
  -- -D warnings
cargo test --workspace --exclude fleet-ext-host --lib --bins --tests
cargo clippy -p fleet-gui --all-targets -- -D warnings  # macOS only (GPUI)
cargo deny check                                        # if cargo-deny is installed
```

CI has no macOS job. When a change touches the GUI or the macOS-specific
crates, run these on macOS and report the results in the PR:

```bash
cargo clippy --workspace --exclude fleet-ext-host --all-targets --features \
  fleet-gui/headless,fleet-daemon/live,fleet-daemon/perf,fleet-git/perf,fleet-remote/perf,fleet-harness-acp/live,fleet-harness-claude/live,fleet-harness-codex/live,fleet-plugins/live \
  -- -D warnings
cargo test --lib --bins --tests --features fleet-gui/headless \
  -p fleet-gui -p fleet-proc -p fleet-git -p fleet-plugins -p fleet -p fleetd
cargo test -p fleet-daemon --lib secrets
cargo test -p fleet-daemon --test integration real_watcher::
FLEET_HOME="$(mktemp -d /tmp/fl.XXXX)" cargo run -p fleet-gui --features headless --example headless_typeahead
```

Root `cargo test` skips `fleet-gui` and `fleet-ext-host`. Linux CI uses
`--workspace --exclude fleet-gui --exclude fleet-ext-host` for Clippy and tests.
The separate `fleet-ext-host` job runs for changes to `crates/fleet-ext-host/`
(including fixtures), `examples/extensions/checklist/`,
`examples/extensions/checklist-src/`, `crates/fleet-protocol/`, `crates/fleet-core/`,
`crates/fleet-proc/`, the plugin source and manifest, the plugin store,
the daemon's extension worker, admission and its caller, grant and consent
dependencies (see `extension-inputs` for the file list),
`scripts/build.sh`, `scripts/test-build.sh`, `wit/fleet-extension.wit`,
`Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`,
`.cargo/`, `clippy.toml`, `rustfmt.toml` or `.github/workflows/ci.yml`.
Otherwise the job is skipped. The required `linux (headless crates)` check
always checks the results of `linux-workspace` and `extension-inputs`. It
accepts a skipped worker job only when the filter found no input changes.
For a verification batch that changes any of these inputs, also run:

```bash
bash scripts/test-build.sh &&
  cargo fmt -p fleet-ext-host --check &&
  cargo clippy --locked -p fleet-ext-host --all-targets -- -D warnings &&
  cargo test --locked -p fleet-ext-host &&
  scripts/build.sh --debug --no-gui --ext-host &&
  cargo clippy --locked -p fleet-daemon --features ext-host --lib --tests -- -D warnings &&
  PATH="$PATH:${CARGO_TARGET_DIR:-target}/debug" cargo test --locked -p fleet-daemon --features ext-host --lib -- \
    ext_worker::tests ext_scope::tests broker::reopen_tests::native_without_extensions plugins::tests::extension::consent_binding \
    plugins::tests::extension::session_copies_at_first_readiness \
    credentials::tests::run_tool_requires_current_process_liveness \
    server::handshake::tests::a_credential_the_tree_disagrees_with_is_unverified \
    sessions::settings::tests::autonomy_spans_what_the_row_wants_and_what_the_harness_runs \
    sessions::index::tests::process_bindings_lower_monotonically_and_revoke_at_admission_drop \
    server::conn::run_mcp::dedicated_caller \
    run_tool_refuses_revoked_ run_tool_delivers_valid_ \
    server::conn::run_mcp::delivery_authority server::conn::run_mcp::pending_ \
    server::conn::run_mcp::writable_queue server::conn::run_mcp::call_pending_socket \
    server::conn::run_mcp::github_read_pending_first_write &&
  cargo test --locked -p fleet-daemon --features ext-host --test integration raw_run_extension_
```

Agent verification selects `--lib --bins --tests` so rustdoc does not create
fresh temporary doctest executables on every run. CI keeps its unfiltered
`cargo test` commands and runs doctests. The stdio transport contracts run in
the CLI harness against `CARGO_BIN_EXE_fleet`, so no example executable is
needed by the filtered test command. Tests in other crates that start fleetd
still need `cargo build -p fleetd` first, in this same target directory.

`live` and `perf` opt into ignored-only targets; they never enable execution
by themselves. Keep their runtime gates and `#[ignore]` attributes. CI clippy
uses the explicit feature list above; `--all-features` would also enable
unrelated GitHub recording instrumentation (`record`).

CI is the only place the Linux builds run. From macOS you can still compile and
lint them (not run the tests): `rustup target add x86_64-unknown-linux-gnu`, then

```bash
RUSTFLAGS="-D warnings" cargo clippy --target x86_64-unknown-linux-gnu \
  --workspace --exclude fleet-gui --exclude fleet-ext-host --all-targets --features \
  fleet-daemon/live,fleet-daemon/perf,fleet-git/perf,fleet-remote/perf,fleet-harness-acp/live,fleet-harness-claude/live,fleet-harness-codex/live,fleet-plugins/live
```

The bundled C dependencies (SQLite, zstd, ring) need a Linux C compiler for
their build scripts: point `CC_x86_64_unknown_linux_gnu` at a script that runs
`zig cc -target x86_64-linux-gnu "$@"` (dropping cc-rs's `--target=...`
argument) and `AR_x86_64_unknown_linux_gnu` at one that runs `zig ar "$@"`.
Reuse this worktree's `target/`; Cargo places the cross-compiled artifacts in
its target-triple subdirectory. Do not create another per-agent target directory.

macOS and Linux differ in filesystem and process behavior too: macOS up to 15
refuses to rename a read-only directory (the plugin store seals its roots), and
CI runners are slower than a developer machine, so a test must wait for the
event it needs (the turn ended), not for a state that is also true before it
(`Idle`).

Use the `fleet-test-tempdir` guard (`tests/support/tempdir.rs`) for temporary
test directories. Test-only dependencies can bind it as `tempfile`; crates
that use plain `tempfile` in production import the guard separately in tests.
Workspace Clippy rejects raw directory constructors and the raw `TempDir` type.
The daemon publishes a sealed plugin during startup. A plain
`tempfile::TempDir` cannot remove its read-only directories. Keep the guard
until the test finishes. Stop and reap child processes before the guard drops.

A test that captures the log with a subscriber of its thread first calls
`keep_log_lines()` of the same crate. A test that says that a text is not in
the log also expects one line that must be there.

For assertions about a completed turn's idle transcript, wait for its committed
session row to be `Idle` with `last_turn.turn` matching the turn under test.
A committed turn record covers earlier message writes, but its final lifecycle
item is committed afterward; in-memory `Idle` can also precede that final commit.
`OpenSession` flushes the actor, so comparing its tail to a raw transcript read
taken before that commit can otherwise compare two different valid snapshots.

Test layout and cost. What to commit is in `AGENTS.md` ("Test policy").
Each crate with several integration test files keeps them as modules of one
binary, `tests/integration/main.rs` (shared helpers come in through
`#[path = "../common/…"]`), because every extra binary links the whole crate
graph again: for `fleet-daemon` that was 28 links per rebuild. Run one module
with `cargo test -p fleet-daemon --test integration sessions::`. A file gets
its own binary only when it needs the process to itself: a global allocator
(`memory`), a global tracing subscriber (`account_proxy`, `mcp`, GitHub
`broker`), a process-wide cache, or `#[ignore]`d perf, drill and live runs. Local scratch
tests live in one binary per crate, `tests/scratch/main.rs` (gitignored), a
module per topic, run with `--test scratch <topic>::`; or an inline
`#[cfg(test)] mod scratch` deleted before committing.

Live tests against real agent CLIs (`claude`, `codex`, ACP adapters) cost real
tokens; never run them in CI. For an ignored-only target, opt into compilation
with `--features live` as well as execution with the environment gate:

```bash
FLEET_LIVE_TESTS=1 cargo test -p fleet-harness-claude --features live --test live -- --ignored
FLEET_LIVE_TESTS=1 cargo test -p fleet-harness-acp --features live --test live -- --ignored
FLEET_LIVE_TESTS=1 cargo test -p fleet-daemon --features live --test live_delegation -- --ignored
cargo test -p fleet-git --features perf --test scale -- --ignored --nocapture
cargo test -p fleet-daemon --features perf --test import_cost --release -- --ignored --nocapture
```

The ACP `live` target needs `agy` on `PATH` with an existing keyring sign-in.
It uses one child and a fresh scratch home per test and does not log in.
The three tests send up to five prompts total. Add `--show-output` after
`--ignored` to see prompt counts and any reported token usage. The separate
ACP driver's mixed ordinary/live target remains in default builds; its ignored
tests still require `FLEET_LIVE_TESTS=1` and `--ignored`.

Drills that touch the machine beyond the test process (the full-disk drill
mounts a disk image with `hdiutil`) are `#[ignore]`d and gated the same way:
`FLEET_DRILLS=1 cargo test -p fleet-daemon --test drills -- --ignored`
(see `docs/perf/scale.md`, "Failure drills").

Tooling: `cargo deny` — CI. `cargo hack`, `cargo udeps`, `miri` — not used.

When `[agents.build] enabled = true`, Fleet agents use the ferric `cargo` shim.
Ferric is off by default. When enabled, ferric sets
`CARGO_BUILD_JOBS` and admits builds to its machine-wide slots. A waiting
build can print a line to stderr. Do not bypass the shim. Run build, check,
clippy and test commands one after another,
never in parallel. While editing, prefer `cargo check`/clippy and test only the
target you changed (`--lib <filter>` or `--test integration <module>::`). Reuse
this worktree's `target/`; never create per-agent target directories or run
`cargo clean`. Give every test run a timeout. On macOS, before a heavy command, read
`memory_pressure -Q | tail -1`; below about 15% free, wait before starting it.
Keep review fan-outs to one at a time per tree. Use `ferric slots` to see the
holders. Fleet does not change cargo in the person's terminal, IDE or CI
(ARCHITECTURE section 7, "Agent build guard").

## Posture

- Errors: `thiserror` enums in library crates; `anyhow` only in the three
  binaries (`fleetd`, `fleet`, `fleet-gui`) and in tests.
- No `unwrap`/`expect` outside tests (denied). No `println!` in libraries
  (`print_stdout` warns; binaries opt out locally where stdout is the product).
- Logging: `tracing` with structured fields; never log secrets or full
  prompts at info level.
- Async: never block a tokio worker (use `spawn_blocking` or the dedicated
  store writer thread); never hold a lock across `.await`; every channel is
  bounded unless a comment explains why it cannot be.
- Performance is the primary mandate: no per-event allocation you can avoid on
  hot paths, no O(n) scans over all sessions/worktrees on a per-event path,
  bounded memory per entity.
- Public surface: none — every crate is `publish = false` and internal to
  this workspace; `unreachable_pub` still applies so `pub` means "used by
  another crate".
- GUI: only `fleet-gui` may depend on GPUI, and only on the Apache-2.0 crates
  `gpui`, `gpui_platform`, `gpui_tokio`. Zed's `ui`/`theme`/`editor`/`markdown`/
  `terminal` crates are GPL and incompatible with distributing fleet-rs under MIT.
