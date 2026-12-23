# Contributing to fleet

Thank you for your interest. fleet is experimental early software (see the
[README](README.md)), so interfaces change often. For a large change, open an
issue first to discuss it.

## Build

You need Rust through [rustup](https://rustup.rs) (the repository pins the
toolchain) and git. The desktop app needs macOS with the Xcode Command Line
Tools; the daemon and CLI also build on Linux.

```bash
scripts/build.sh --no-gui --debug    # daemon and CLI, quick build
scripts/build.sh                     # everything, release mode
```

## Test

Run these core checks before you open a pull request. They leave out
`fleet-gui`, which builds only on macOS, as the Linux CI job does. CI also
compiles the `live` and `perf` test targets and runs doctests:
[`docs/agents/rust.md`](docs/agents/rust.md) has the exact commands.

```bash
cargo fmt --all --check
cargo clippy --workspace --exclude fleet-gui --exclude fleet-ext-host --all-targets -- -D warnings
cargo test --workspace --exclude fleet-gui --exclude fleet-ext-host --lib --bins --tests
```

On macOS, when you change `fleet-gui` or macOS-only code, also run the macOS
list in [`docs/agents/rust.md`](docs/agents/rust.md). CI has no macOS job.
Its core is:

```bash
cargo clippy -p fleet-gui --all-targets --features headless -- -D warnings
cargo test --lib --bins --tests --features fleet-gui/headless \
  -p fleet-gui -p fleet-proc -p fleet-git -p fleet-plugins -p fleet -p fleetd
```

`docs/agents/rust.md` also has the workspace clippy command with the feature
flags that CI compiles, and the daemon checks for secrets and file watching.

- Tests that need a real agent CLI are `#[ignore]` and need
  `FLEET_LIVE_TESTS=1`. CI does not run them.
- Do not open GUI windows in tests. Use the headless renderer
  (`--features headless`).
- Use a temporary `FLEET_HOME` for manual daemon experiments, so that you do
  not touch your own `~/.fleet`.

## Pull requests

- Keep each pull request to one change. Explain why in the description.
- Read [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) first. If your change
  contradicts it, update it in the same pull request.
- UI changes follow [`DESIGN.md`](DESIGN.md).
- A change to a CLI command or flag, or to an MCP tool, updates
  [`skills/fleet-cli`](skills/fleet-cli/SKILL.md) or
  [`skills/fleet-mcp`](skills/fleet-mcp/SKILL.md). The `skill_drift` tests
  fail if you forget.
- Add committed tests for wire protocol, store, concurrency and security
  changes. [`AGENTS.md`](AGENTS.md) has the test policy.
- Commit messages follow
  [`.claude/skills/commit-messages`](.claude/skills/commit-messages/SKILL.md).
- Never commit secrets, tokens or real transcripts, also not in test
  fixtures.
- The required CI checks are `lint (fmt, clippy)`, `linux (headless crates)`
  and `deny`. Pull requests merge through the merge queue.

Report security problems through [`SECURITY.md`](SECURITY.md), not in a
public issue.

By contributing, you agree that your contributions are licensed under the
[MIT License](LICENSE).
