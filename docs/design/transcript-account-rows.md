# Account transitions in session history

Account switches reuse #73's `LifecycleRow`, `StepRow` geometry, muted semantic
ink, selectable text and native local-time formatter:
`[RefreshCw] Switched to <account> · <local time>`.

Creation and compaction remain separate markers. Moves within a turn share one
durable item with a count, first/last times and the latest destination. The first
move commits immediately; updates commit at turn end, exit, or an explicit
history read (at most two account commits per turn without reads). A crash can
lose unflushed updates. Consecutive account items merge into one displayed row;
a status change or
any other raw transcript item ends the account run, including items hidden
inside a folded turn. Account and status runs stay separate, following #73's
choice to merge consecutive changes of one kind. Each stored summary appears
in the rich, scrollable tooltip, including its count, full local first/last
timestamps and
“The account proxy `cpa` moved this session from <A> to <B>”.

The original timestamp, connection and full account ids commit before live
publication and survive reconnect and daemon restart. There is no invented
backfill for earlier banners. A missing management key, missing inventory,
missing label, or failed lookup leaves the short id fallback. Labels are
cached outside rendering; the GUI's bounded text cache is invalidated when
account data changes, including a refreshed label on a hidden intermediate
entry. Runs retain their first row's identity and scroll anchor.

The actor owns the bounded gateway observation receiver. When the harness
exits, it closes the receiver and commits every accepted move before its
terminal state and close reply, including moves received while `close()` is
still pending. This also removes the separate forwarding task.

The new daemon retires the `account_proxy_switch` banner entirely. An older
daemon still supplies its existing banner because it cannot render durable
account history. Proxy version and credential-rejection warnings retain their
existing treatment. `session.accounts` negotiates the new item; older clients
receive an equivalent system message preserving identity, ordering and time.

Labels exist only in local GUI
history output; persisted items, CLI, MCP, logs and remote output retain ids.

Local proof extends `headless_lifecycle` with two consecutive account switches,
an email label and an id fallback. Both themes check merged tooltip contents
and selection/copy behavior. Disabling account merging fails because the final
row's tooltip loses the earlier move. Captures use synthetic identities only.

## Captures

Full-resolution headless captures live in `target/screenshots`. This directory
contains 1× copies of the mixed history view and merged account tooltip in dark
and light. No on-screen window is opened.

| Surface | Dark | Light |
| --- | --- | --- |
| Mixed history | [PNG](transcript-account-rows/rows-dark.png) | [PNG](transcript-account-rows/rows-light.png) |
| Merged account tooltip | [PNG](transcript-account-rows/tip-merged-dark.png) | [PNG](transcript-account-rows/tip-merged-light.png) |
| Coalesced tooltip, scrolled to time range | [PNG](transcript-account-rows/tip-scrolled-dark.png) | [PNG](transcript-account-rows/tip-scrolled-light.png) |

To enable signed-in account labels on a configured connection, set its existing
`management_key` reference, for example:

```toml
[[account_proxy]]
name = "cpa"
url = "http://127.0.0.1:8317"
management_key = "file:/absolute/path/to/cliproxy.key"
```

The reference is resolved only inside the daemon. API-key group labels from
CPA's separate config endpoint are outside this change and retain the id
fallback; the credential inventory supplies signed-in account emails and names.

## Local proof and frame cost

- Durability red: the baseline supplies only a banner, so the history-item
  waiter times out. Green: the timestamp and full ids are committed before
  publication and replay unchanged after reopening the daemon's store.
- Privacy red: removing output redaction exposes a label in non-GUI history.
  Green: the management bearer and inventory tokens stay absent from output,
  non-GUI clients carry ids, debug formatting redacts labels, and GUI decoration
  leaves the shared journal untouched. Repeated reads reuse one inventory.
- Shutdown red: hold the harness close call open, deliver a switch, then let
  the actor consume `Exited` before close returns; the move was missing from
  history. Green: the same gated integration test commits the move before
  teardown and replays its unchanged timestamp and ids after restart.
- UI red: disabling account merging loses the earlier transition from the
  final row's tooltip. Green: real headless light/dark render and selection
  checks pass. Three ignored scratch probes cover separate account/status
  runs, live append anchoring, hidden-label updates and older-page merging.
- Inspected the mixed history and merged account tooltip in light and dark.
  The account tooltip is captured before other rich hovers: GPUI's test
  platform can otherwise retain a prior tooltip's painted entity even after
  the reported tooltip data changes.

Back-to-back release measurements, 240 forced frames, using this worktree's
warm target and the GUI source from `d89e4e0` as the baseline. Compatibility
arms for the new item shape are unused by these benchmark fixtures.

| Scene | Before mean / p95 | After mean / p95 |
| --- | --- | --- |
| 10,000 transcript items, 50 appends/s | 1.48 / 1.75 ms | 1.48 / 1.73 ms |
| 10,000 sidebar sessions, 33 events/frame | 1.31 / 1.58 ms | 1.30 / 1.56 ms |

The transcript kept following the tail. These CPU render-to-paint results
exclude GPU time and show no observed regression; the small differences are
not claimed as an improvement. Network label resolution is outside rendering.

Final local checks passed: fmt; `cargo build -p fleetd`; workspace Clippy,
GUI headless Clippy and the macOS workspace/headless Clippy configuration,
all with warnings denied; the complete workspace test rerun; macOS GUI/proc/
git/plugins/CLI/daemon-binary tests (812 headless GUI tests); secrets (38
passed, one ignored); the real watcher; headless typeahead; and `cargo deny`.
The initial parallel run had a transcript snapshot equality failure; its
isolated rerun passed in 0.37s, and the subsequent complete workspace run
passed. The handshake golden was updated only for `session.accounts` and all
86 protocol tests pass. Live tests were not opted in. All builds used this
worktree's warm target through `target/agents/transcript-account-rows`.

Integrated `235470a` (worktree comparison bases) before opening the PR. The
only conflict was the generated welcome manifest; regeneration preserved all
of main's contract and added `session.accounts`. The complete required local
checks passed again on the combined tree, including 541 daemon integration
checks, 86 protocol checks and 812 headless GUI tests.

## Cache and transport gate

Labels resolve at read time from the current inventory, not from a historical
identity snapshot. Account renames or reused indices can relabel old rows. The
writer reads cached labels synchronously; cold reads use IDs and schedule one
background refresh. A subsequent read/event can use the refreshed map. Failed
parsing keeps the previous map. Only the GUI requests `session.account_labels`;
`session.accounts` and a peer-checked Unix socket are also required. The shared
projection guard denies remote ingress even when it claims GUI kind. Configured
connections can reference a key under `~/.config/fleet/cliproxy.key` (supply its
absolute path in the `file:` reference); API-stored connections currently lack
a management-key reference and use IDs. Bidi/zero-width controls are filtered.

## Fix-forward verification

Local verification was deferred to GitHub CI during the owner's build pause.
After RESUME, main through `c208a79c` was merged before the local checks. All
builds reused this worktree's existing `target/`, with eight build jobs and one
Cargo command at a time, admitted only below the owner's load/process limits.

Passed: formatting; a combined `fleetd` and headless `fleet-gui` build;
workspace, GUI/headless and workspace/headless Clippy with warnings denied;
`cargo test --workspace --no-fail-fast --features fleet-gui/headless` (3,898
passed, 48 ignored, including 825 GUI tests); headless typeahead and lifecycle
renders; and `cargo deny check`. The test run had a two-hour timeout. An old,
gitignored scratch fixture initially lacked the new fields; updating that local
fixture cleared Clippy. No production fix or timing rerun was needed.

Local red/green proof temporarily bypassed the trusted transport guard and
omitted the active-account read barrier. The retained security test rejected
remote GUI opt-in, and the endpoint contract failed with count 1 instead of 32.
Restoring both fixes passed the same selected library/integration tests. A
scratch headless fixture first rejected a missing count/time range, then passed
with a 32-move summary. All temporary Rust edits were restored.

Inspected the history rows and merged account tooltip in both themes, including
scrolling the real tooltip to its full first/last local timestamps. Updated
captures above use synthetic identities; full-resolution copies are in
`target/screenshots/account-gate-*`. The local GUI build and tests supply the
macOS check.

Main subsequently advanced through `99d5a9b6` (#88). The only merge conflict was
the generated welcome manifest; the handshake golden regenerated it with both
account-label opt-in and Canopy account refresh intact. The handshake test,
`cargo check --workspace --all-targets`, and GUI/headless Clippy with warnings
denied passed on that combined tree. Its daemon/GUI build also passed. Per the
owner's reduced re-merge verification scope, the full suite was not repeated;
the preceding feature head's Linux CI was green.
