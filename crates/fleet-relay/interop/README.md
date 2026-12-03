# Canopy interop (local, opt-in)

Two independent checks run Canopy's own portable TypeScript against Fleet over
an in-process stub relay. Both are ignored, headless and loopback-only. Never
run them in CI or point them at staging or a live service.

- Phase 03: `harness.mts` and `fleet-relay/tests/integration/interop.rs` test
  transport, pairing proof and RPC against a stand-in host that grants every
  handshake and echoes calls. **This does not prove host authorization.**
- Phase 04: `host.mts` and `fleetd/src/remote/tests/interop.rs` use fleetd's
  existing `remote::tests::Rig`: the real `fleet_remote::Host`, fleetd's
  `DaemonHostEnv`, daemon authorization/pins, ephemeral vault and temporary
  data root, with loopback HTTP account/token stubs. A real daemon socket
  serves the host's read mirror. No agent process or GUI starts.

## Prepare a throwaway Canopy checkout

Use Node `^24.22.1` and pnpm 12 (Canopy's pinned toolchain), with Node on `PATH`.
The clone must have its workspace dependencies installed so `tsx`, `zod` and
`@canopy/*` resolve from it. Do not install anything in `references/`, a shared
reference clone, or the owner's checkout. The harness only reads the clone.

When sharing the owner's machine, first obtain its heavy-Node slot (`NODE GO`)
and, separately, its Cargo slot (`CARGO GO`). Before clone/install, the compressor
must be at most 25%, free memory at least 15%, and no Canopy e2e build may run:

```sh
vm_stat | awk '/occupied by compressor/ {gsub("\\.","",$5); print $5*16384/103079215104*100 "%"}'
memory_pressure -Q
ps -axo pid,command | grep -E 'electron-vite|run-electron-vite-build' | grep -v grep
```

Canopy's source is not public, so these checks need read access to a Canopy
checkout that you already have. Without it, skip this folder: the vectors that
the checks produce are committed under `tests/fixtures/canopy`, and the normal
tests use them. Replace `<canopy-repository-url>` with the URL of your checkout.

```sh
git clone --depth 1 --branch develop <canopy-repository-url> /tmp/canopy-interop-20261117
cd /tmp/canopy-interop-20261117
git rev-parse HEAD
nice -n 10 pnpm install --frozen-lockfile
```

Re-check memory while working. Above 30% compressor, stop starting steps and
notify the owner. No development server, build, Electron, guarded script, Jest
or Vitest is needed. Runtime-metadata postinstall HTTP 403s are expected during
GitHub rate limiting. The clone/install may fetch; the harness may not.

## Run from the fleet-rs worktree

The new test is a module of fleetd's **existing binary unit-test target**, so it
can reuse the private daemon adapter and test rig without exporting test APIs
or duplicating the adapter. Use `--bin fleetd`, not `--test fleetd`:

```sh
CARGO_BUILD_JOBS=8 lockf -k /tmp/fleet-portal-heavy.lock perl -e 'alarm shift; exec @ARGV' 1800 cargo clippy -p fleetd --all-targets -- -D warnings
CARGO_BUILD_JOBS=8 FLEET_CANOPY_INTEROP=/tmp/canopy-interop-20261117 lockf -k /tmp/fleet-portal-heavy.lock perl -e 'alarm shift; exec @ARGV' 1800 cargo test -p fleetd --bin fleetd remote::tests::interop:: -- --ignored --nocapture
```

Use an **absolute** `FLEET_CANOPY_INTEROP` path: Cargo changes the working
directory for tests. The Phase 04 test fails if it is explicitly run without
that variable or with `CI` set, rather than reporting a misleading success.
It has a 90-second deadline and drops/kills only its own Node child on failure.
Secrets pass over the child's private stdin, not argv, logs or fixtures. The
child receives only `PATH` in its environment; its cwd is the Canopy clone.
Loader stderr and unrecognized upstream error text are suppressed because they
can contain credentials. A failure identifies the scenario; an early exit with
no result usually means Node/tsx dependencies need attention.

The child refuses fetch and non-loopback TCP before importing Canopy modules.
It imports only portable packages. It reads the web hosted runtime to execute
its private `InstallIdResultSchema` expression with the clone's own Zod, without
importing Next.js or duplicating that parser. If the schema moves, setup fails
and the harness must be updated after inspecting the new source.

Expect eleven `Canopy real-host interop PASS ...` lines and a passing Rust test:

1. Unpaired browser is refused at hello1 with Canopy's exact refusal text.
2. Wrong link proof is declined, with no daemon pin or pending code request.
3. Canopy's `parsePairingFragment` accepts Fleet's `#device=…&secret=…` link;
   `pairWithHost` builds its proof and pins the browser.
4. Browser `session.hello` returns 1022, passes Canopy's
   `assertHostSupportsController` with pairing proof required, and its
   `createIpcCanopyClient` reads/decodes the real empty Tier 0 snapshot.
5. Hosted root `pairWithHost` waits for the person's code decision. Rust
   compares Canopy's SAS with the daemon's pending request, verifies there
   is no pin yet, and approves through `DecideRemotePairing` as `Caller::Person`.
6. The undelegated root reads `remote-control:install-id`, parsed by Canopy's
   own web schema and compared with the daemon's value. Its snapshot request
   is refused with `remote_channel_unavailable`.
7. Canopy's `signHostedDelegation` signs an ephemeral hosted identity, as the
   web hosted runtime does. That session's hello is 1022 and passes Canopy's
   hosted-delegation feature check. `createIpcCanopyClient.query` decodes both
   snapshot calls: `{}` and `{ includeChatSummaries: true }`.
8. A malformed hosted delegation is refused at hello1.
9. A browser-pinned identity authenticated by the relay as hosted is refused
   at hello1 (the relay's kind, not the controller's claim, wins).
10. Canopy's unmodified hello3 bytes are paused after hello2, the daemon removes
    that browser, then delivery resumes. It is refused with Canopy's exact
    hello3 text, proving the real host rechecks authorization.
11. The removed browser's next connection is refused at hello1.

Refusal assertions use Canopy's `isPeerRefusal`, `unauthorized_peer`, and
`PEER_REFUSAL_MESSAGES`. Rust independently checks and prints only the two
known texts: `This computer has not allowed that device.` (hello1) and
`This computer is not allowed to connect.` (hello3). Snapshot checks use Canopy's
own adapter/record decoder plus independent empty-shell assertions; they do not
claim full schema validation beyond what Canopy's decoder currently provides.

The earlier Phase 03 transport check remains available independently:

```sh
CARGO_BUILD_JOBS=8 FLEET_CANOPY_INTEROP=/tmp/canopy-interop-20261117 lockf -k /tmp/fleet-portal-heavy.lock perl -e 'alarm shift; exec @ARGV' 1800 cargo test -p fleet-relay --test integration interop:: -- --ignored --nocapture
```

Record the Canopy commit and every result in the phase ledger/report, then
delete only the throwaway clone you created. Never change Canopy sources to
make a result pass. Product bugs belong in the report, not in this harness slice.

Last Phase 04 verification: 2026-11-17, Canopy develop
`a0df16eafd538db2a174d383eac5ef38dc849771`, all eleven scenarios passed
against host protocol 1022. An intentionally incorrect 1021 expectation failed
at the browser hello scenario; restoring 1022 passed the full run again.
