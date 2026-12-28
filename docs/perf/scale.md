# Scale validation (PLAN Phase 8)

Does the daemon hold its §12 targets (`docs/ARCHITECTURE.md`) at 1,000 and
5,000 sessions, with hundreds of real child processes, a thousand worktrees,
and while things fail? What did the measurements find, and what was fixed.

## Setup

- Machine: Apple M3 Ultra, 28 cores, 96 GB, macOS 26.5.1 (APFS), git 2.50.1,
  rustc 1.99.0, **release** profile (`lto = "thin"`, `codegen-units = 16`).
- **The machine was shared and busy throughout** (load average 13-27 on 28
  cores from unrelated jobs, printed in every report as `load`). Absolute
  numbers are pessimistic and noisy; where a figure is a ratio or a count it
  is the one to trust. Every before/after pair below was run back to back.
- Every run starts its own `fleetd` in a fresh temporary data root (nothing
  touches `~/.fleet`) and drives it only through `fleet-client`. The daemon
  is sampled from outside (`ps`, `lsof`; `/proc` on Linux), never by itself.
- **Tooling gotchas that bit during this phase**, worth knowing before you
  reproduce anything: zsh runs `cmd &` jobs at nice +5 (`BG_NICE`), which
  distorts latency badly under load (run long benches from `bash`, or
  `setopt nobgnice`); and macOS verifies a freshly built binary the first
  time it runs (~1 s), which the bench absorbs with a throwaway `fleetd
  --version` before it times a start.

## Method: `fleet bench`

| scenario | drives | measures |
|---|---|---|
| `sessions` | N fake sessions x T turns (`--chunks`, `--interval-ms`, `--prompt-bytes`), optionally each holding a real child (`--procs`), then churn (`--churn`) | create throughput and latency; `send_turn` and turn latency; **event latency emit -> client**; daemon RSS / CPU / fds; store ops/s, batch size, writer busy %, queue depth; admission and eviction counts; ListSessions page latency; SIGTERM time |
| `subscribers` | K well-behaved subscribers, then the same plus a stalled socket and a slow reader | whether the K see the same events with no gap and the same latency |
| `delegation` | wide (fan-out 50), deep (chain of 10) and bushy (8 x 3 levels) trees, built by agents calling `fleet_delegate` | completion time, peak concurrency, failures, latency of unrelated creates meanwhile |
| `worktrees` | M worktrees of one repository (attached, or `--mode owned`) | attach, initial status wave, status storm, list latency, **restart: cold start and cached statuses** |
| `idle` | 1,000 parked + 256 live sessions, left alone | CPU over 60 s, RSS, restart |
| `procs` | `fleet-proc` alone: 500 long-lived children, 2,000 short-lived ones | spawn/kill rates, reaping cost under churn, fds per child, per reaper |

Two tools sit beside the bench for the follow-up work below:
`cargo run --release -p fleet-store --example writer_load` drives the store
writer alone at the daemon's write pattern (per-phase timing, thread CPU, stalls,
acked-write and read latency; run two variants **at the same time** to cancel the
machine's noise), and `cargo test -p fleet-daemon --release --test memory --
--nocapture` measures what a session holds in heap with a counting allocator. The
bench's report lists, when there are any, the seconds in which events arrived more
than 20 ms late.

**Event latency** is measured end to end with no shared clock tricks: the fake
harness (`fake:...,live=1,stamp=1`) emits a *durable* full-item upsert on every
chunk, each stamped with the wall-clock microsecond at which it was **scheduled**
to be emitted (`@<micros>`); the client subtracts that from its own clock when
the event arrives. It covers the harness sink, the session actor, the bus, the
subscription forwarder, the socket, and the client's decoder. A session
streaming 50 chunks 100 ms apart is 10 durable events/s; the prompt is 294
bytes so the 300-character echo splits into exactly 50 chunks. Sessions start
their first turn at a random moment within one turn's length, so neither events
nor turn ends are synchronized across sessions (synchronized ones are a
different, kinder-to-nobody workload).

- **Scheduled, not emitted, time (coordinated omission).** Chunk `n` of a turn
  is due `(n + 1) * interval` after the turn began. If the session stalls (a
  slow store, a busy scheduler) the chunks it missed come due all at once and
  each still carries its own due time, so a 400 ms stall counts against every
  event it delayed (here, four at 10 events/s), as an HdrHistogram-style
  correction does. The first version of this bench stamped the moment *before
  the emit*, so the same stall was one slow sample and the delayed events
  started fresh: **every figure in this document outside the "Re-measured"
  section was taken that way** and under-weights stalls. The two methods are
  compared back to back below.
- **The scheduled stamp includes the load generator's own timer lateness**
  (tokio rounds timers up to 1 ms, and a wake-up on a loaded machine is late
  on top of that): the median rises by about 0.9 ms in the pairs below, which
  is consistent with that. The figures are conservative by that much.
- **Survivor bias.** An event lost to a lag reset is not in the distribution.
  Every report prints the count of reset notices and daemon-side lane
  overflows; both are 0 in the runs quoted unless a table says otherwise.

A bench that fails part-way does not leave its daemon or the daemon's children
running: the daemon is stopped on every exit path (SIGTERM, up to 30 s for its
own shutdown, then SIGKILL) and the process groups it recorded in its orphan
registry are swept before the temporary data root is deleted. `--dir` must name
an empty or new directory (the bench writes a `config.toml` there).

Every run prints a table, and writes the JSON with `--report FILE` (or `--json`).
`--strict` exits non-zero when an SLO that applies at the run's scale fails.

### Reproduce

```bash
export CARGO_TARGET_DIR=target/agents/phase8        # or your own
cargo build --release -p fleet -p fleetd
F=$CARGO_TARGET_DIR/release/fleet                   # run from bash, not zsh `&`
$F bench sessions --sessions 1000                   # SLOs at the §12 scale
$F bench sessions --sessions 5000
$F bench sessions --sessions 10000 --max-live 256 --turns 0 --idle-secs 5   # ListSessions at 10k
$F bench sessions --sessions 500 --procs --turns 2 --chunks 20 --prompt-bytes 114 \
    --churn 2000 --reaper auto                      # then --reaper tokio
$F bench procs --long 500 --churn 2000              # both reapers, no daemon
$F bench subscribers
$F bench delegation
$F bench worktrees --worktrees 1000
$F bench idle                                       # 1,000 parked + 256 live, 60 s
# "before" daemon for A/B: FLEETD_BIN=/path/to/older/fleetd $F bench ...
FLEET_DRILLS=1 cargo test -p fleet-daemon --test drills -- --ignored --nocapture  # full-disk drill (mounts a disk image)
```

CI runs a small-N smoke of every scenario with generous ceilings
(`crates/fleet/tests/cli.rs`, `bench_*`).

## Results against the §12 targets

| target (§12) | limit | measured | verdict |
|---|---|---|---|
| daemon idle CPU | < 0.5% of a core | 0.017% over 60 s with 1,000 parked + 256 live sessions; 0.10% / 0.20% (one or two `ps` ticks) in the 10 s windows after the 1,000 / 5,000 streaming runs | **pass** |
| daemon RSS excl. children | < 100 MiB + 64 KiB/session | **after the per-session memory work (below): 59.8 MiB at 1,000 sessions (39 runs; was 84.3), 181.7 MiB at 5,000 (limit 412.5; 24 runs; was 290.8), 28.7 MiB with 1,256 (was 32.2)**. Before it: 84.0 MiB at 1,000 sessions (limit 162.5); 282-296 MiB at 5,000 (412.5; eight runs); 31.9 MiB with 1,256 (256 live, 1,000 parked; 178). **The reading is taken after the 10 s idle window that follows the streaming, not at the peak**; the peak during streaming was only 0.8-1.4 MiB higher in the eleven re-runs below (the daemon does not shrink after a burst), so the verdict is the same either way | **pass** |
| event p99, 1,000 sessions x 10 events/s | < 20 ms | 1.97 ms (p50 0.25, p99.9 3.15, max 9.99) with the emit-time stamp; **2.3-2.4 ms (p50 1.2) in three runs with the scheduled stamp**; 5,000 sessions: 3.23 ms (17.6 ms and, in an earlier run, 403 ms before this phase), emit-time stamp; see "Re-measured" | **pass** |
| `ListSessions` page at 10,000 sessions | < 5 ms | page of 50: p50 0.19 / p99 0.46 ms; page of 200: p99 0.84 ms; page 20 by cursor 0.46 ms; 256 live, 9,744 parked | **pass** |
| cold start with 1,000 worktrees, to accepting connections | < 500 ms | 23.2 ms median, 23.5 ms slowest of 3 restarts (the index loads from the store, nothing waits for git); with attached worktrees (slice 3.7, two runs under load average 24-33): 49.4 / 45.7 ms median, **571** / 81.4 ms slowest of 3 and 498 / 84 ms until every status is listed. The 571 ms was one restart of three on a machine at load 24-33; it is not boot work (the index loads in a background task) and did not repeat, see Worktrees | **pass** (run 2), run 1's slowest restart was over the line |

Other numbers from the same runs: creating sessions 2,608-11,072 /s at 1,000 (noisy, see below) and 8,255 /s at 10,000 with 256 live slots (9,744 evictions); `send_turn` p99 0.74 ms at 1,000; SIGTERM with 1,000 live sessions 52.8 ms, with 5,000 270 ms, with 500 sessions and their 500 processes 60 ms.

### Re-measured with the scheduled stamp (Gate 4)

Gate 4 changed the latency stamp from the emit time to the scheduled time (see
Method). To see what that does to the numbers, `bench sessions` (default
10 events/s per session, 3 turns) was run back to back against the `fleetd`
built before this change (the Phase 8 binary of `target/agents/phase8`: emit-time
stamp, no Gate 4 fixes) and the current one (scheduled stamp), driven by the same
client, alternating (one extra 1,000-session run of the current daemon came
first), with a load average of 12-25 on 28 cores. One cell per run, in run order:

| sessions | stamp | p50 (ms) | p99 (ms) | p99.9 (ms) | max (ms) | events > 20 ms |
|---|---|---|---|---|---|---|
| 1,000 | emit time (old) | 0.26 / 0.17 | 2.00 / 1.11 | 2.83 / 1.63 | 8.97 / 10.4 | 0 / 0 |
| 1,000 | **scheduled (new)** | 1.15 / 1.17 / 1.20 | 2.34 / 2.32 / 2.41 | 5.40 / 3.88 / 3.87 | 13.3 / 11.9 / 8.96 | 0 / 0 / 0 |
| 5,000 | emit time (old) | 0.47 / 0.33 / 0.24 | 188 / 4.68 / 1.85 | 223 / 7.04 / 2.52 | 228 / 10.0 / 10.6 | 51,052 / 0 / 0 |
| 5,000 | **scheduled (new)** | 1.19 / 1.20 / 1.25 | 24.9 / 2.59 / 3.04 | 87.9 / 3.85 / 5.36 | 100 / 11.5 / 8.13 | 8,072 / 0 / 0 |

- **At the §12 scale (1,000 sessions) the target holds with room**: p99 2.3-2.4 ms
  against 20 ms, no event over 20 ms, no lag, in all three runs.
- **The scheduled stamp adds about 0.9 ms to the median** and 0.3-1.3 ms to p99 at
  1,000 sessions, which is consistent with the timer lateness described in
  Method rather than with daemon latency.
- **At 5,000 sessions the shared machine decides.** One run in three of *each*
  daemon had a tail (new: 24.9 ms p99, 8,072 events over 20 ms, max 100 ms with
  only 47 deferred flushes; old: 188 ms p99, 51,052 events over 20 ms), the other
  two were at 1.9-4.7 ms. That is the bimodal behaviour of a loaded machine
  already noted under "What the profile said". The 5,000-session p99 of 3.23 ms quoted in this
  document is a good run, not a guarantee; the §12 target is defined at 1,000.
- **Daemon RSS at 5,000 sessions, idle reading / peak during streaming**, new:
  287.4 / 288.8, 296.3 / 297.7, 288.4 / 289.6 MiB; old: 288.6 / 289.8, 287.0 / 287.9,
  286.9 / 287.7. At 1,000: 83.6-85.1 / 84.9-86.5 MiB. The 282 and 286 MiB quoted
  elsewhere in this document are two other runs of the same configuration; the
  spread is run-to-run noise, 282-296 MiB over eight runs.
- Not re-run with the new stamp: the 5,000-session tables of "What the profile
  said" and the **Subscribers** section (its scenario stamps too, so those
  latencies are emit-time figures); both stay as measured. The delegation,
  worktree and idle scenarios do not stamp.


## What the profile said, and what was fixed

How it was found: the benches' own counters first (store queue depth sampled
every 50 ms, writer busy %, lag notices with timestamps), then `sample <pid> 8`
(macOS's sampling profiler; `cargo flamegraph` is not installed) on the daemon
under 5,000 streaming sessions, reduced to inclusive counts per symbol. The
headline of the profile: **the daemon is not CPU-bound** (28 workers, ~1 core
busy in actors, ~2.5 cores total); the store writer thread spent 57% of its
samples in `pwrite` (WAL pages at commit), and the only lock contention of note
was the tokio timer wheel and the bus journal lock, a few percent each.

### 1. Store backpressure stalled the session actors (the big one)

At 5,000 sessions x 10 events/s the item write-behind (one row per item per
100 ms, which at 10 upserts/s coalesces almost nothing: 1.8x) loaded the store
writer to 24,000-27,000 ops/s at 65-89% busy, and its 4,096-slot queue sat at
capacity in 22-99 of a run's 50 ms samples. `write_nowait` *waits* for queue
space, and the actor's timed flush was inline in its event loop, so every
session's events queued behind the store. The old daemon is bimodal under load:
in the first run (a 1,024-event queue in the measuring client) p99 was 403 ms,
max 799 ms, 81,942 events slower than 20 ms, the only subscriber was cut off
twice by lane overflows and 5,194 turn ends were lost; in the repeat (queue
deepened so the bench cannot be the one falling behind) p99 was 17.6 ms, max
113 ms, no cut. The new daemon measured 2.55 ms (max 8.9 ms) in the first pair
and 3.2 ms (max 7.1 ms) in the repeat.

Fixes (`sessions/actor.rs`, `fleet-store`, `bus.rs`, `config.rs`):

- the **timed** flush is deferred, not awaited, when the write queue has less
  than a quarter free (`Store::has_room`): the latest version stays pending
  (bounded by the existing item and byte limits), events keep flowing, and the
  durable points (tool call done, turn end, close, `open_session`) still wait;
  counted as `item_flush_deferrals` in `DaemonStatus`;
- `item_flush_interval` 100 -> 250 ms: a stream at 10 upserts/s now coalesces
  ~3x (store ops/s -39% at 5,000 sessions: 26,553 -> 16,233);
- the bus lifecycle lane 4,096 -> 16,384 slots (an `Arc` and the event's size, 32
  bytes a slot, sharing the journal's allocation): a burst of tens of thousands
  of events no longer resets a subscriber that is keeping up. **Gate 4 found
  the sharing holds only while the journal still holds the event**: the journal
  evicts by bytes (64 MiB), and a lane keeps its events alive after that, so a
  client whose socket stalls could pin 16,384 large events (about 160 MiB at
  10 KiB each), outside the RSS budget, until its connection died at the 15 s
  write timeout. The lane is now **also bounded by bytes** (`lane_bytes`, 16 MiB
  of approximate payload; whichever of count and bytes comes first lags the
  subscriber); a lagged subscriber is unregistered from the bus and its pending
  deltas (up to 4 MiB) are released at once, and the events already queued are
  dropped the next time it polls, else when it ends. The worst case for a
  stalled subscriber is 16 MiB + 4 MiB, for at most the write timeout
  (ARCHITECTURE §12);
- journal entries evicted by a publish are dropped after the journal lock is
  released (no measurable change; it was a free-while-locked in the one lock
  every session publishes through);
- a deferred flush is capped: after 5 s of postponements it waits for the store
  like any other, so a writer that stays behind cannot leave a stream unwritten.

| 10 events/s per session, 3 turns | 1,000 before | 1,000 after | 5,000 before | 5,000 after |
|---|---|---|---|---|
| event latency p50 | 0.28 ms | 0.25 ms | 1.40 ms | 0.46 ms |
| event latency p90 | 1.38 ms | 1.10 ms | 5.21 ms | 1.57 ms |
| event latency p99 | 2.86 ms | 1.97 ms | 17.6 ms | 3.23 ms |
| event latency p99.9 | 4.09 ms | 3.15 ms | 79.5 ms | 4.26 ms |
| event latency max | 9.20 ms | 9.99 ms | 113 ms | 7.12 ms |
| events slower than 20 ms | 0 | 0 | 7,193 | 0 |
| subscriber cut off (lag notices) | 0 | 0 | 0 | 0 |
| daemon-side lane overflows | 0 | 0 | 0 | 0 |
| turn ends lost to those cuts | 0 | 0 | 0 | 0 |
| store ops/s while streaming | 5,328 | 3,230 | 26,553 | 16,233 |
| store writer busy | 45.3% | 30.7% | 65.5% | 62.2% |
| 50 ms samples with the store queue at capacity | 0 | 0 | 22 | 0 |
| item rows written / upserts | 97,336 | 54,000 | 484,434 | 270,000 |
| daemon CPU while streaming (% of a core) | 60.9 | 61.4 | 270 | 225 |
| RSS after the 10 s idle window (MiB) | 84.7 | 84.0 | 296 | 282 |

"Before" is the daemon as it stood at the start of the phase (`item_flush_interval` 100 ms, 4,096-slot lanes, inline timed flush); "after" is this change. Same bench, same machine, back to back (the repeat pair; the first pair is quoted above). Upserts were 159,000 / 795,000 in the 1,000 / 5,000 runs.

| 5,000 sessions x 10 events/s | before (100 ms flush, 4,096 lanes, inline flush) | + deferral + 16,384 lanes, flush 100 ms | + flush 250 ms (shipped) | + flush 500 ms |
|---|---|---|---|---|
| event latency p99 | 17.6 ms | 8.37 ms | 3.23 ms | 3.03 ms |
| event latency max | 113 ms | 13.9 ms | 7.12 ms | 9.87 ms |
| subscriber cut off | 0 | 0 | 0 | 0 |
| daemon-side lane overflows | 0 | 0 | 0 | 0 |
| turn ends lost | 0 | 0 | 0 | 0 |
| timed flushes deferred | 0 | 8,084 | 0 | 0 |
| item rows written | 484,434 | 481,020 | 270,000 | 179,930 |
| store ops/s | 26,553 | 26,436 | 16,233 | 11,660 |
| store writer busy | 65.5% | 61.7% | 62.2% | 67.7% |

The deferral alone brings the tail down (p99 17.6 -> 8.4 ms; it engaged 8,084 times in this run, 127,955 times in an earlier one at a busier moment, which also cut the subscriber once), and 250 ms halves the store load (26,500 -> 16,200 ops/s) and takes p99 to 3.2 ms. 500 ms writes another third fewer rows with no latency gain, for a longer window of unflushed streaming text, so 250 ms is the default. (Writer "busy %" is a noisy ratio on this machine: it counts commit time, which varies with the disk.)



### 2. macOS reaped every child on every SIGCHLD (Gate 1 #12)

tokio on macOS has no `pidfd`: each child's future waits for `SIGCHLD` and then
calls `waitpid(WNOHANG)` *for itself*, so one exit costs a syscall per
supervised child. `fleet bench procs`, three runs each (500 `sleep` children
alive; 2,000 short-lived `true` children, 16 in flight):

| run | reaper | churn alone (children/s) | churn, 500 alive (children/s) | kept | CPU of the process | spawn-to-reaped p99 (ms) | kill+reap 500 (children/s) |
|---|---|---|---|---|---|---|---|
| 1 | tokio | 1,456 | 140 | 0.10x | 1,085% | 116 | 13,918 |
| 1 | kqueue | 1,470 | 629 | 0.43x | 104% | 29.1 | 21,040 |
| 2 | tokio | 1,397 | 126 | 0.09x | 852% | 137 | 15,225 |
| 2 | kqueue | 985 | 406 | 0.41x | 94.9% | 55.7 | 21,727 |
| 3 | tokio | 1,328 | 136 | 0.10x | 934% | 117 | 14,399 |
| 3 | kqueue | 1,535 | 753 | 0.49x | 104% | 24.5 | 24,664 |

Medians with 500 children alive: tokio 136 children/s at 934% CPU (p99 117 ms), kqueue 629 children/s at 104% CPU (p99 29 ms): **4.6x the throughput for 9x less CPU**; killing the 500 is 1.5x faster. With nothing else alive the two are the same (the spread between runs, 985-1,535/s, is the shared machine). Each child costs 3 descriptors in the supervisor (stdin, stdout, stderr pipes) and the reaper none: 1,536 open fds for 500 children plus the daemon's own 36.


Decision: **implement the kqueue reaper** (`fleet-proc/src/reaper.rs`, default
on macOS; Linux keeps tokio's `pidfd` path; `FLEET_PROC_REAPER=tokio` or
`SupervisorConfig::reaper` forces the old path). One thread blocks in
`kevent(2)` on `EVFILT_PROC | NOTE_EXIT` registrations, one per child, so an
exit wakes exactly the reaper of that one child. The remaining slowdown of the
churn with 500 children alive is the kernel's cost of spawning a process while
the parent holds 1,500 pipe descriptors, not the reaper. The only `unsafe` left is one
`kevent(2)` call through `rustix::event::kqueue` (its `kqueue()` and event types
are safe; `kevent` is `unsafe` only because an `Event` may name a file
descriptor, and `EVFILT_PROC` events name a pid), with its SAFETY comment.

A registration that returns `ESRCH` means the child exited before it was
registered. In the Gate 4 review's measurement on this machine (a C program,
not kept), 1,449 of 1,534 such cases (94%) found the child
*not yet waitable* (still tearing down), so the reaper never waits inline for it
(that would block a tokio worker inside `Supervisor::spawn`): it tries one
`try_wait`, and otherwise hands the child to a `fleet-proc-wait` thread, which
waits for the exit without reaping (`waitid(WNOWAIT)`) so that a waiter dropped
meanwhile can still kill its child.

Tests (macOS unit tests in `reaper.rs`, each against a private reaper so the
process-wide one is never put in a bad state; every case deterministic):

| case | test |
|---|---|
| registering an already-exited child fails with `ESRCH` (asserted), and its zombie is reaped inline, before `watch` returns | `registering_an_exited_child_fails_with_esrch_and_is_reaped_inline` |
| `ESRCH` with a child that is not waitable yet: handed to a thread, no inline wait (a live child stands in) | `a_child_that_is_not_yet_waitable_is_handed_to_a_thread_not_waited_on_inline` |
| registration failure (the "queue" is not a queue): thread per child | `a_registration_failure_falls_back_to_a_waiting_thread` |
| a waiter dropped during that fallback still kills and reaps its child | `a_waiter_dropped_during_the_thread_fallback_still_kills_its_child` |
| event loop dead with children pending: every waiter completes, no zombie | `fail_over_completes_every_pending_waiter_and_leaves_no_zombie` |
| a child watched after the loop died (the `fail_over` race) | `a_child_watched_after_the_event_loop_died_still_completes` |
| the loop's `kevent` failing marks the reaper broken and fails over | `an_event_loop_that_fails_marks_the_reaper_broken_and_fails_over` |
| pid reuse: a stale id never kills the child now holding the pid | `a_stale_id_never_kills_the_child_now_holding_the_pid` |
| the live loop reaps each exit once, with its own status | `the_event_loop_reaps_each_exit_exactly_once` |

Pid reuse itself cannot be produced on demand: while an entry is in the table its
child is unreaped, so the kernel cannot recycle the pid, and the id check is
defence in depth (covered by the stale-id test). The supervisor-level tests run
both reapers through the same assertions.

In the daemon, `sessions --procs --churn` (500 sessions each holding a real
child, then 2,000 create+stop cycles):

| 500 sessions with a child, then 2,000 create+stop cycles | tokio reaper | kqueue reaper |
|---|---|---|
| cycles/s | 363 | 455 |
| create p50 (ms) | 30.5 | 24.2 |
| create p99 (ms) | 54.5 | 53.3 |
| stop = kill + reap p50 (ms) | 11.3 | 6.86 |
| stop p99 (ms) | 30.5 | 30.4 |
| daemon CPU during churn (% of a core) | 905 | 221 |

The cycle is dominated by process creation (about 25 ms at 16 in flight with 1,500 descriptors open), so throughput moves less than CPU does; the CPU is what the reaper was costing.


### 3. Not fixed, measured

- ~~**Attached worktrees do not use the status snapshot**~~ — **fixed in PLAN
  slice 3.7.** Before: 1,000 attached worktrees took 16.5 s and 2,007 git
  spawns to get every status back after a restart. After: 84-498 ms and none
  (two runs; method, both columns and the caveats in `docs/perf/worktrees.md`,
  "Attached worktrees: restart with 1,000"). The attachment (`common`, `admin`)
  is recorded in the store when a worktree is attached, and attached worktrees
  are adopted from the snapshot on a matching mtime fingerprint exactly like
  owned ones. The one deviation from the sketch that stood here: adopted
  statuses are *not* queued for a background rescan (that would be 1,000 spawns
  again, just later); a process-free check of the recorded locations against
  each checkout's `.git`, and a re-read of the adopted fingerprints once the
  watchers run, happen instead. What stays open is the blind spot the sketch
  named: edits to work-tree contents made while the daemon was down are noticed
  at the next start after 6 h, on refresh, when the GUI opens that worktree's
  page, or at the next turn there.
- **The store writer is the next ceiling** (60-75% busy at 5,000 x 10 events/s:
  ~16,000 ops/s at ~40-45 us per op, 57% of its samples `pwrite` of WAL pages).
  Followed up below ("Store writer"): the profile, what was cut, what was tried
  and dropped, and what is left.
- **RSS slope was close to the budget** (55-70 KiB per session at 1,000-5,000
  streaming sessions against 64 KiB). Followed up below ("Per-session memory"):
  a live session's heap went from 36 to 14 KiB and the slope at 5,000 sessions
  from 56 to 34 KiB.
- **One subscriber seeing everything.** The pipeline itself (bus -> forwarder ->
  socket -> client decoder) carried **160,000 events/s with p99 about 2 ms** in an
  isolated test (a scratch test, not kept), so a "firehose" subscriber is not
  limited by the transport; what limited it at 5,000 sessions was the actors
  stalling behind the store (fixed above). A burst larger than the 16,384-event
  (or 16 MiB) lane still resets that subscriber, by design; clients that follow thousands of
  sessions should filter (`SubscriptionFilter` takes up to 256 sessions/projects).
- **Session creation rate is noisy** on this machine: 1,600 to 10,900 sessions/s
  between identical runs of the old and the new daemon alike (group commit and
  `fork` cost under a load average of 13-27). Six interleaved runs of 1,000 creates, old daemon / new daemon: 10,517 / 4,578, 5,824 / 10,327, 11,185 / 8,619 sessions/s: the ranges overlap, no change attributable to this phase.

## Extension list size and the store writer

On a shared M3 Ultra, three release runs per case used 1,000 fake sessions
and the same socket subscriber in the daemon process. At ten 1 MiB saves/s,
event p99 was 2.24–2.31 ms. Median writer use rose from 22% to 30%.
Unrelated write p99 reached 43.6 ms (base: 20.2 ms). Peak WAL growth was
30.4 MiB (base: zero). At 100 saves/s, the log grew by up to 102.5 MiB.
These short runs used the real writer with key/value BLOBs, not the new
schema. The WAL reuses space. It does not measure total writes. Each full
list adds 1 MiB of payload to each database copy. Five per session add
4.88 GiB at this scale, before page and index costs. Deletion does not
shrink an existing copy. Avoid writes when the list is unchanged.

## Store writer (Phase 8 follow-up)

The single SQLite writer was 60-75% busy at 5,000 sessions x 10 events/s. Where does
the time go, and what can be cut without weakening what is durable?

**Where it goes.** `sample <pid> 8` on the daemon at 5,000 sessions (the run itself is
spoiled by the sampler, the stacks are not): the writer thread was asleep waiting for
work in 49% of its samples. Of its busy time **80% was `COMMIT`** (`pagerWalFrames` ->
`walWriteOneFrame` -> `pwrite`: 95% of the commit, 337 samples for each frame's 24-byte
header write and 275 for its 4 KiB page, two syscalls per frame) and 20% applying the
commands (`Op::apply`, half of it the `INSERT ... RETURNING seq` of the item upsert).
Item rows were 99.8% of the ops. The same shape in `writer_load` (a profile of the
store alone): `pwrite` 77% of busy, `Op::apply` 17%. Encoding and zstd were already on
the *caller's* thread (`WriteCmd::prepare`), statements are cached, and there is one
`BEGIN`/`COMMIT` per batch, so none of the usual per-row overheads is left to remove.

**Why bigger batches do not help.** Each commit appends one WAL frame per dirty page, and
5,000 hot rows written in random order dirty one leaf page each: with checkpoints off the
log grew 0.97 frames per row at an average batch of 45 and 0.80-0.86 at 130, and the
writer's time per row stayed at 22-29 us from batches of 35 to 130. A 2 ms linger that
lets small batches grow was measured and dropped (below).

**What was tried**, each as two `writer_load` processes at the same time (5,000
sessions' hot rows at 12,600 upserts/s plus 1,000 acknowledged turn writes/s, random session
order), "new / old" being the ratio of writer busy time in every paired round:

| change | new / old busy | outcome |
|---|---|---|
| item upsert = `UPDATE` by key, `INSERT` only for a new item (was `INSERT ... ON CONFLICT DO UPDATE ... RETURNING seq`) | 0.81-0.94 in 6 of 6 rounds, median 0.90 | **kept**: no statement journal, one b-tree descent |
| checkpointer: `PASSIVE` every 250 ms and a `RESTART` at once when the log passes 4,096 frames (was `PASSIVE` every 1 s and a `RESTART` after 3 intervals above 8,192) | 0.86-0.96 in 6 of 6, median 0.93; WAL file 130-140 MB -> 26-64 MB | **kept** |
| WAL file extended to 32 MiB (sparse) when the store opens | 1.00 (the disk was saturated by other jobs during that test); in a plain `pwrite` loop at the same rate, commits of 20 ms or more per 10 s: 4-17 extending the file, 2-4 in a pre-sized sparse file, 0-3 overwriting written blocks | **kept** (costs nothing where files are sparse; not shown to help inside the daemon. Sparse means no blocks are allocated up front: a write into the hole still allocates, only overwriting blocks the log used before avoids that, so what it removes is the file *growing*. Without sparse files (HFS+, exFAT) all 32 MiB is allocated at every open) |
| no mmap for the writer connection | 0.99 | dropped |
| 2 ms linger for batches under 64 rows when the last commit was less than 2 ms ago | 0.98 (bursty arrivals); 0.87 busy and 0.82 CPU with smooth arrivals (batches 1.8 -> 41 rows), but the median acknowledged write goes from 0.09 to 3.1 ms | dropped: 13% for 3 ms on every acked write under load |
| back-off (1, 3, 7 passes) after a `RESTART` that readers blocked | 1.00 | dropped (below) |
| a long `RESTART` wait only for a log 4x over target | not separable in the harness | dropped (below) |

The last two changed the checkpointer's escalation and were compared in the daemon against the
rule that shipped (the third blocked `RESTART` in a row waits the full busy timeout, as before),
at 5,000 sessions: the shipped rule 11 runs, writer busy 42.1% [36.9-67.0], 1 run with an event
p99 over 20 ms; the back-off 10 runs, 46.5% [33.4-63.3], 4 runs; the 4x rule 3 runs, 53.4%, 1
run. Too few runs to call a winner on a machine this noisy, so the simplest rule stays.

**That comparison had no reader holding a snapshot, so it did not cover the case the rule
gets wrong** (found in a design review). A `RESTART` takes the
write lock and then waits for readers while holding it. With a reader pinned for longer than
the busy timeout, the third blocked `RESTART` onwards waited the full busy timeout at every
pass, so the writer was blocked ~95% of the time (the reviewer's script: 7.9 s of 9 s), and
because the checkpointer's 5 s starts before the writer's own, a `BEGIN IMMEDIATE` could time
out first and fail its whole batch, fire-and-forget item writes included. Reproduced as a
test (`a_long_held_reader_neither_fails_nor_stalls_the_writer`, the production timings
divided by ten, reads of three busy timeouts): the old code failed it in 4 of 4 runs (one to
two `database is locked` batch failures, or a write that waited 560 ms against the 500 ms
timeout), the new one passed it in each of three runs with the writer blocked 11-12% of the time and
the slowest write 125-128 ms. What changed:

| change | measured |
|---|---|
| the long wait is at most half the busy timeout (1 s at the default 5 s), and only for a log four times over target (64 MiB) after three blocked `RESTART`s; a long wait that is blocked is followed by a back-off (no `RESTART` for 7, 15, then 16 passes) | the pinned-reader test above; nothing to measure with no reader in the way (the log is never that far over target) |
| every `RESTART` that readers block backs off too (0, 1, 3, 7, 15, 16 passes) | the daemon-level back-off variant above measured 1.00 with no reader in the way; with a reader pinned for 8 s the writer sees ~5 short waits instead of one per pass |
| a `RESTART` that came back busy because the *writer* held the lock (SQLite downgrades it to `PASSIVE` and reports busy) counts for nothing | unit tests against a real database (writer-held vs reader-held) |
| the checkpoint connection has its own busy handler: polls every millisecond, deadline measured from the start of the call | writer stall per blocked `RESTART` (reader pinned 8 s, writer committing every 0.3 ms, 3 rounds): wait 50 ms with SQLite's handler 63-105 ms, with the new one 62-76 ms; wait 20 ms 9-50 ms against 22-27 ms |
| `restart_wait` 50 -> 20 ms | same probe (long waits off): total time the writer spent in `BEGIN` over the 5 blocked `RESTART`s of the 8 s: 397-439 ms at 50 ms, 189-193 ms at 20 ms, 112-130 ms at 10 ms. `writer_load`, 5,000 sessions' rate, 15 s, three variants at the same time, no reader: writer busy 35.6% old / 35.9% (50 ms) / 33.4% (20 ms) in the quiet round, 80.3 / 80.6 / 79.3% in the round the disk was taken by other jobs; slow batches 31 / 35 / 29 and 98 / 89 / 86. Not re-run in the daemon |
| `BEGIN IMMEDIATE` is tried twice more when the write lock stays busy past the busy timeout (was: the batch failed) | `a_write_lock_held_past_the_busy_timeout_does_not_lose_queued_writes`: with the old code the queued write is gone, with the new one it is stored |

Remaining risk: a write lock held by someone else for three busy timeouts (15 s) still fails
the batch, and the fire-and-forget writes in it (an item's final version among them) are
logged and lost; the session actors' tool-call-done flush waits for queue space, not for the
commit. Moving that to an acknowledged write would put a commit on the event loop and was not
done. The back-off also leaves the log growing for up to 16 passes (4 s) after the last
reader lets go: ~56 MB at the 5,000-session rate.

**Fewer rows when the writer is busy.** What remains is a cost per row, so the lever
left is fewer rows. The actors already coalesce a streaming item to one write per
`item_flush_interval`; that interval now grows with the writer's measured utilization
(`Store::writer_load_permille`: busy time over wall time in 500 ms windows, smoothed over
~1.2 s, reading 0 once the writer has been idle for 1.5 s; a batch still in flight counts as
busy time of its window, so a writer stuck in one for half a second reads 1000 instead of
0 after 1.5 s): 1x up to 20% busy, linearly to 4x at 60%. A store that is not near its limit
is untouched; one that is gets a quarter to two thirds fewer rows instead of a longer queue.
"Near its limit" is not only 5,000 sessions: at 1,000 sessions on a slow disk the writer read
31% busy in one of the Gate 6 A/B rounds (with 40% fewer rows), so the stretch, and the up to
1 s of streaming text a SIGKILL can lose, can apply at the §12 scale too. The price is the durability window of
streaming text (up to 1 s while the writer is busy, ARCHITECTURE section 5), nothing else:
the latest version still wins, the byte and count bounds apply, tool-call completion, turn
end and every durable state change still flush and wait. Counters added to
`StoreStats` (not to the wire protocol): time in `BEGIN` / apply / `COMMIT`, batches over
20 ms, slowest batch, writer thread CPU.

**In the daemon**, `fleet bench sessions` with the old and the new `fleetd` alternating on
the same client, one daemon at a time. Pooled over every run of this follow-up (the new
daemon in five builds that differ only in the checkpointer's escalation and the stretch
thresholds; the memory work is identical in all):

| | 1,000 sessions: old (39 runs) | new (39 runs) | 5,000 sessions: old (17 runs) | new (24 runs) |
|---|---|---|---|---|
| writer busy during turns | 33.7% [8.5-82.7] | 30.5% [9.8-59.5] | **66.6% [43.1-99.1]** | **47.1% [33.4-67.0]** |
| runs with the writer under 35% / under 45% busy | 21 / 32 | 25 / 37 | 0 / 1 | 2 / 12 |
| item rows written | 54,000 | 37,664 | 259,229 | **118,256** (-54%) |
| store ops/s | 3,274 | 2,456 | 15,561 | 8,885 |
| average batch (rows per commit) | 3.4 | 2.7 | 14.4 | 5.1 |
| event p50 (ms) | 1.22 | 1.18 | 1.33 | 1.28 |
| event p99 (ms) median [range] | 3.1 [2.2-423] | 8.7 [2.1-125] | 6.6 [2.6-268] | 4.2 [2.5-1,753] |
| runs with event p99 over 20 ms | 9 / 39 | 9 / 39 | 7 / 17 | 6 / 24 |
| timed flushes deferred (store behind) | 0 | 0 | 9,769 | 0 |
| daemon CPU while streaming | 43% | 42% | 191% | 189% |

Reading it honestly:

- **At 5,000 sessions the writer's load fell by about 30% (66.6% -> 47.1% median) while the
  rows fell by 54%: the target of under 35% was not reached.** It was reached in the two
  quietest runs of 24 (33-37%). Busy time per row went *up* (42 -> 54 us) because a lower
  rate means smaller commits (5 rows against 14), which pay the per-commit work over fewer
  rows; the machine also decides: load average 10-35 on 28 cores from other jobs, and in one
  stretch the old daemon's writer was pinned at 96-99% (113,000 rows written instead
  of 260,000) while the new one held 37-54%. The stalls in the 20 ms-1.9 s range seen in the
  event latency (the bench report lists them by second) arrive in waves that hit the old
  and the new daemon alike.
- **Event latency at 5,000 sessions did not get worse** (median p99 6.6 -> 4.2 ms, fewer
  deferred flushes and fewer events over 20 ms), but one new run had a 1.75 s p99 (a stall
  of the whole machine, as far as the bench can tell: events of every session were late at once).
- **At 1,000 sessions the pooled median of the p99 read 3.1 -> 8.7 ms; a later paired A/B did
  not reproduce it.** In the pools above the runs did not say why: both are under the 20 ms
  target and the calm runs read 2.2-2.4 ms for both daemons; the distribution is bimodal,
  with 67% of the old daemon's runs and 44% of the new one's under 4 ms, the same 9 of 39
  runs over 20 ms for each, and, pairing the runs, the new daemon had the lower p99 in 23 of
  39 rounds. Variants of the new daemon without the stretch, with the old checkpointer,
  without the boxed sink queue or with the old upsert each ran about as well and as badly as
  the shipped one in their share of rounds (8 rounds of old / new / no boxed queue: 6 of 8
  under 4 ms for each), so no single change was the cause. The Gate 6 review then ran the
  comparison the pools were not: `fleetd` built at the parent commit (old) and at `bf8408d`
  (new), one daemon at a time and strictly alternating, the same `fleet` client, defaults
  (1,000 sessions x 3 turns x 50 chunks / 100 ms), five rounds at load average 6-11:

  | round | p99 old / new (ms) | p99.9 old / new | max old / new | events > 20 ms old / new | writer busy old / new |
  |---|---|---|---|---|---|
  | 1 | 2.27 / 2.45 | 3.07 / 12.6 | 9.6 / 28.4 | 0 / 68 (all in second 16) | 31.8% / 18.1% |
  | 2 | 2.32 / 2.38 | 3.16 / 3.81 | 10.1 / 10.7 | 0 / 0 | 28.8% / 19.0% |
  | 3 | 2.27 / 2.28 | 3.05 / 3.55 | 8.0 / 12.4 | 0 / 0 | 35.0% / 30.9% |
  | 4 | 2.31 / 2.38 | 4.60 / 3.68 | 16.9 / 11.2 | 0 / 0 | 35.5% / 17.7% |
  | 5 | 2.35 / 2.37 | 3.64 / 2.84 | 9.8 / 8.3 | 0 / 0 | 26.9% / 17.9% |

  **p99 is the same: 2.27-2.35 ms old, 2.28-2.45 ms new. The 4-20 ms regime did not appear
  in ten runs, so the 3.1 -> 8.7 ms median of the pools did not reproduce and is not a
  constant cost of the new daemon**; read it as the machine's waves landing unevenly on runs
  that were not paired in time. The review also found no mechanism in the diff that reaches
  the event path at 1,000 sessions: the store is on it only through queue backpressure, which
  at ~2,500-3,300 ops/s against 4,096 slots needs a writer stall of over a second, and
  deferrals were 0 in every 1,000-session run. The writer was 33-50% less busy in four of
  five rounds (12% in round 3). **What is still not settled** is the tail beyond p99: the new
  daemon's p99.9 was higher in 3 of 5 rounds and it had the only whole-second wave (68 events
  over 20 ms, max 28 ms, in second 16, where the third turns end and the durable turn-end
  writes cluster); five rounds cannot separate that from the machine. Paired runs on an idle
  machine, or a per-second record of `begin_micros` and `slow_batches` next to the bench's
  slow-second listing, would show whether the waves line up with `RESTART`s. The claim this
  work makes at 1,000 sessions: within the 20 ms target, with no p99 difference from the old
  daemon in a paired re-run.

**What is left.** SQLite writes every WAL frame with two `pwrite`s (header, then page) and
one frame per row is the floor of this schema. A VFS shim that buffers a commit's frames
into one write would cut the syscalls roughly in half or better; it needs `unsafe` and has
to keep the "visible to other connections at commit" and "survives a process kill"
properties, so it was not attempted. Rows above ~1 KiB leave the leaf page (`items` is a
`WITHOUT ROWID` table: overflow pages past about 1,000 bytes), which the bench's 300-byte
items do not exercise; a real transcript pays more frames per row than these numbers.

## Per-session memory (Phase 8 follow-up)

A session cost 55-70 KiB of RSS at 1,000-5,000 streaming sessions against the 64 KiB
allowance. What does one hold, and which parts are not needed?

**Method.** `crates/fleet-daemon/tests/memory.rs` runs an in-process daemon under a
counting global allocator, creates N bench-shaped fake sessions, streams one turn in each
and parks them, and reports live heap per phase and per allocation size; the cost per
session is the *slope* between 500 and 1,500 sessions, so pools both runs fill (the bus
journal's 16,384 events) cancel. Exact allocation sizes name their owners (a tokio task
cell, a channel's `Chan` and its 32-slot `Block`), `FLEET_MEM_TRACE=<sizes>` prints the
stacks of a few allocations of a size, and `RUSTC_BOOTSTRAP=1 cargo rustc -p fleet-daemon
--lib -- -Zprint-type-sizes` (stable toolchain, unstable flag) prints future layouts.

| a live session's heap, fake harness | before | after |
|---|---|---|
| sink queue: first block of 32 `HarnessEvent` slots (232 bytes each) | 7,456 B | 288 B (`Box<HarnessEvent>` slots) |
| the same, second block kept once a turn had streamed past 32 events | +7,456 B | +288 B |
| actor task cell (future 6,448 B: the 880-byte actor held twice, plus the largest cold path inline) | 6,656 B | 2,176 B (+880 B for the boxed actor) |
| harness (fake) task cell | 2,944 B | 2,560 B (its sends no longer embed 232-byte events) |
| actor / harness command channel blocks (`Command` x 32 slots) | 1,824 + 1,312 B | unchanged |
| three tokio channels (`Chan`) | 3 x 640 B | unchanged |
| `Arc<Live>`, ~30 small allocations | ~3.5 KiB | unchanged |
| **total, idle / after a streamed turn** | **25.9 / 32.6 KiB** | **14.7 / 14.3 KiB** |
| parked | 0.3 KiB | 0.3 KiB |

Two rules explain it, and they are in ARCHITECTURE section 12 and in the comments where
they apply: **a task's future is as large as the biggest set of locals alive across any one
await**, so the actor now boxes its cold paths (open, commands, exit, fault, turn start and
end, approvals; one allocation each, only while they run) and holds itself in a `Box`, while
the event path stays inline (no allocation per event); and **a tokio channel allocates in
blocks of 32 slots whatever its capacity**, so a queue of 232-byte events was 7.5 KiB the
moment the session existed and 15 KiB once it had streamed. The sink's queue now carries
`Box<HarnessEvent>`: one 232-byte allocation per durable event, freed when the actor takes
it out. The test fails a live session over 24 KiB of heap or a parked one over 1 KiB.

**From outside** (`fleet bench`, same alternating runs as above; RSS read after the 10 s idle
window, minus the 16.5 MiB of an empty daemon):

| | old | new |
|---|---|---|
| 1,000 sessions, streaming, RSS / per session | 84.3 MiB / 69.6 KiB (39 runs) | **59.8 MiB / 44.4 KiB** (39 runs) |
| 5,000 sessions, streaming, RSS / per session | 290.8 MiB / 56.2 KiB (17 runs) | **181.7 MiB / 33.8 KiB** (24 runs; 29.7-38.4) |
| 5,000 right after creation, per session | 33.6 KiB | 19.1 KiB |
| `bench idle`, 1,000 parked + 256 live (3 runs each) | 32.2 MiB, 12.8 KiB/session | 28.7 MiB, 10.0 KiB/session |
| `bench idle`, 1 live + 4,000 parked | 32.5 MiB, 4.1 KiB/session | 32.1 MiB, 4.0 KiB/session |

The live-session target (40 KiB or less) is met at 5,000 sessions with room and not at 1,000,
where the per-session figure still carries ~28 MiB of pools that do not grow with sessions
(bus journal, store caches, runtime): the *marginal* cost between 1,000 and 5,000 sessions is
(181.7 - 59.8) MiB / 4,000 = 31 KiB, against 52 KiB before. Of that, 14 KiB is the heap the
counting allocator sees (Rust allocations only). The other 17 KiB is not attributed: RSS grew
15 KiB per session between the end of creation and the end of streaming although that heap did
not, which fits an allocator that does not return freed small blocks to the OS, but the
counting allocator cannot see SQLite's heap (the bundled SQLite uses libc `malloc`: the 16 MiB
writer and 4 MiB per reader page caches and statement caches) or the memory-mapped database
pages (`mmap_size` 256 MiB; the 4 KiB per parked session below is this), so that is a
hypothesis, not a measurement (`sqlite3_memory_used` or `vmmap` would settle it). A parked session's
heap is 0.3 KiB; the 4 KiB each that `bench idle` shows is the database pages its row and
indexes touch through the memory map (clean, file-backed, evictable), not daemon heap.

**Later.** The actor's `Command` had grown from 56 to 64 bytes, a channel block of 2,080 B for
a queue that holds a few commands. Its large variants are boxed now, and a compile-time check
keeps it at 32 bytes or less (a block of 1,056 B). **Not done.** The fake harness's task
(2.5 KiB) would shrink by boxing `play_turn`; it is not in the real adapters' path.

## Real processes at scale

`fleet bench sessions --procs` makes every live fake session hold a real
`sleep` child through `fleet-proc` (stdin, stdout, stderr piped, like an adapter's),
in its own process group, counted, swept after a crash, killed at shutdown.

| | |
|---|---|
| sessions with a child, created | 500 in 0.5 s (1,000 sessions/s; `max_starting` 16) |
| descriptors | 3.07 per child (the three pipes); 1,536 open fds for 500 children |
| streaming 500 sessions with children | event p99 0.50 ms; daemon CPU 41% of a core |
| daemon RSS | 59 MiB (children are separate processes and not counted, as in the SLO) |
| SIGTERM with 500 live sessions + 500 children | 60 ms to exit, every child gone |
| supervisor-only spawn rate (`fleet bench procs`) | ~900 children/s sequential, ~1 ms per `spawn` |

Reaping under churn is the kqueue table above. `fleet bench procs` is the
daemon-free version (it isolates `fleet-proc`), and `sessions --procs --churn`
the in-daemon one.

## Delegation trees

| tree | completed | failed | settled after | depth | peak running delegates | peak live sessions | evictions | unrelated create p50 / p99 | daemon CPU | RSS peak (MiB) |
|---|---|---|---|---|---|---|---|---|---|---|
| wide: fan-out 50 | 50 / 50 | 0 | 725 ms | 1 | 9 | 51 | 0 | 3.60 / 19.1 ms | 28.7% | 23.9 |
| deep: chain of 10 | 10 / 10 | 0 | 7,810 ms | 10 | 10 | 12 | 0 | 1.53 / 18.4 ms | 7.43% | 22.6 |
| tree: 8 x 3 levels | 584 / 584 | 0 | 8,671 ms | 3 | 81 | 256 | 402 | 1.82 / 31.2 ms | 29.1% | 47.1 |

The root calls `fleet_delegate` once per child in one turn and each child's
prompt is its own set of calls, exactly as agents do. Every delegation finished,
none failed, and unrelated top-level creates kept being served while 584
delegates queued and ran against 256 live-session slots (402 evictions: admission parks idle sessions, parents waiting on their
delegates among them, to make room; `tests/broker.rs` covers the starvation cases). "Peak running" counts
`DelegationUpserted` events and can read one above the per-tree limit of 8 for
the instant a finishing delegate's `completed` and its successor's `running`
arrive in the other order; the broker's own slot count is asserted <= 8 in
`tests/broker.rs`. The chain of ten takes 7.8 s because each level's report to
its parent is batched for `notice_quiet` (750 ms).


## Subscribers

| 16 well-behaved subscribers, 200 sessions x 20 events/s | baseline | plus a stalled socket and a slow reader |
|---|---|---|
| event latency p50 / p99 / max | 1.29 / 9.66 / 18.6 ms | 1.00 / 6.06 / 15.4 ms |
| events received (all 16) | 377,600 | 377,600 |
| journal gaps / lag notices | 0 / 0 | 0 / 0 |

- **Stalled socket** (the client stops *reading the socket*, so the daemon sees a peer that stopped consuming): it received 279 events then SnapshotRequired(Lagged), subscription ended. The daemon counted 1 lane overflow.
- **Slow reader** (500 events/s against ~7,500/s): 1043 events then SnapshotRequired(Lagged), subscription ended -- its own bounded client queue (1,024) overflowed first, which the client reports the same way.
- The daemon's cost of carrying the trouble: 32.7% of a core, RSS peak 46.8 MiB. Verdict printed by the bench: others unaffected = **yes**.


## Worktrees

| 1,000 attached worktrees of one 100-file repository | value |
|---|---|
| fixture: `git worktree add` x 1,000 (`--setup-concurrency 24`; the default is 8; setup only) | 275 s (git is O(worktrees) per add) |
| add project (mirror clone) / discover 1,001 candidates | 4,884 / 660 ms |
| attach all 1,000 (16 in flight) | 49.7 s (20.1/s); 4,009 git spawns (4 per attach) |
| status storm: refresh all 1,000 (2 rounds) | 7.53 s and a second round of about 6.3 s: 6-8 ms per worktree, 1,000 `git status` spawns, daemon CPU 26% of a core, RSS 28.6 MiB |
| list all 1,000 (paged) / one page of 50 | p50 2.13 / p99 2.54 ms; p50 0.14 / p99 0.19 ms |
| restart: SIGTERM to exit | 6.20 ms |
| restart: **spawn to accepting connections** (3 restarts) | **23.2 ms** median, 23.5 ms slowest (target 500 ms); first start with an empty data root 74.5 ms |
| restart: spawn until all 1,000 have a status again | **16.6 s**, 2,007 git spawns (attached worktrees were not in the status snapshot; owned ones: 118 ms and 1 spawn, `docs/perf/worktrees.md`) |
| **after PLAN slice 3.7** (two runs, `ee5dc2e` binary re-measured as "before" at 16.5 s / 2,007 spawns, accepting 26.5 ms median / 61 ms slowest): attach all 1,000 | 5.7 s and 5.4 s (bulk request; 176-185/s); 3,012 git spawns including each worktree's first status |
| after: restart, spawn until all 1,000 have a status | **498 ms and 84 ms** (p50 of 3); **0** git spawns after the first ping (the daemon test counts exactly 1, the repository's `for-each-ref`) |
| after: restart, spawn to accepting connections | 49.4 / 45.7 ms median, 571 / 81.4 ms slowest of 3 (the 571 was one restart at machine load 24-33; run 2 did not repeat it) |

Accepting connections is the §12 target and it holds with a wide margin: the
index loads from the store and nothing waits for git. Getting *statuses* for
attached worktrees back after a restart used to be the part that did not scale
(16.6 s); since slice 3.7 it is the snapshot adoption, as for owned worktrees
(rows above and `docs/perf/worktrees.md`). Fixture creation is the dominant wall time of this scenario
(git, not fleet); `--mode owned` has the daemon create the worktrees instead and
is bounded by `--timeout-secs` (0.5 s per create at 1,000, `docs/perf/worktrees.md`).


## Idle daemon

| 1,000 parked + 256 live idle sessions | value |
|---|---|
| window | 60.0 s |
| CPU over the window | 0.017% of one core (0.01 s of CPU) |
| store writes / events published in the window | 0 / 0 |
| RSS (empty daemon -> with the sessions) | 16.3 -> 31.9 MiB (12.7 KiB per session) |
| open fds | 27 |
| ListSessions page of 50: p50 / p99 | 0.13 / 0.32 ms |
| SIGTERM with 256 live (parks them) | 22.1 ms |
| restart with 1,256 sessions: spawn to first ping | 28.8 ms |
| population: create 1,256 with room for 256 live | 6,219 sessions/s, 1,000 evictions (admission parked the least recently used) |

A quiet daemon does nothing at all: no store writes, no events, nothing but slow maintenance ticks (the 1 s WAL checkpoint, the idle-park scan, hourly blob and 10-minute plugin collection). `ps` reports CPU in 10 ms steps, so the 10 s idle windows of the streaming runs above read 0.10-0.20% (one or two ticks); this 60 s window is the real figure.


## Failure drills

All run as automated tests; macOS-only parts are marked. **The full-disk drill is
opt-in** (below); the rest run in `cargo test`.

| drill | test | what it asserts |
|---|---|---|
| daemon `SIGKILL` mid-turn with live fake sessions, real children, a delegation tree and an attached worktree; restart | `fleetd/tests/drills.rs` `sigkill_mid_turn_then_restart_recovers_everything` | exactly 30 `sleep` children (`pgrep -P <daemon> -x sleep`, `child_processes == 30`) survive their dead parent, then **the startup orphan sweep kills every one**; all 38 sessions are `Parked` (resumable), none live, 0 child processes; no turn left open, and the 28 that were open (24 long turns + 4 slow delegates) are closed `Failed{retryable: true, "daemon restarted"}` (decoded from the store and compared); the 4 running delegations are `Stopped` ("daemon_restarted"), the 3 finished-but-unreported stay `Completed`, and **all 7 reports are held** (`notified: false`, recovered from the store) and delivered with the parent's next turn, which names the restart; the worktree is listed, intact on disk and known to git, and detachable once its sessions are gone (no lease survives); a resumable subscription gets `SnapshotRequired(EpochChanged)` after reconnecting and the epoch differs; a parked session resumes and finishes a turn. The cleanup guard signals a pid only while it still has the recorded start time |
| harness child killed (`kill -9`) mid-turn | `fleet-daemon/tests/drills.rs` `a_harness_process_crashing_mid_turn...` | the turn ends `Failed{retryable: true, "harness process exited unexpectedly"}`; the session is left `Parked` (resumable); no worktree lease, no child, no route, no delegation slot, no admission permit (4 fresh sessions fill all 4); the session resumes on its next turn with a new process |
| subscriber that stops reading | `fleet-daemon/tests/drills.rs` `a_subscriber_that_stops_reading...` (bus) and `fleetd/tests/drills.rs` `a_stalled_client...` (a real socket whose reads are paused at the transport) | exactly one lane overflows (`lagged` +1 on the bus; `subscriber_resets == 1` on the socket) and its owner is told `Lagged` (bus) / `SnapshotRequired(Lagged)` (socket; the stalled client's own queue is as deep as the healthy one's, so it is the daemon's overflow it learns about); the healthy subscriber sees all 130 / 120 turn ends with no journal gap and no lag; the daemon serves new clients. The socket drill paces 120 sessions at 20 ms between chunks (about 6,000 durable events/s; the lane overflows on 16,384 events whatever the rate), which leaves the healthy lane seconds of slack on a loaded machine |
| full disk (macOS, **opt-in**: a real 8 MB volume via `hdiutil`, `-nobrowse`, never a window) | `fleet-daemon/tests/drills.rs` `a_full_disk...` | writes fail with `ResourceExhausted` "storage is full: database or disk is full; free disk space under the data root and retry" (transient, `retry_after_ms == 5000`; new `StoreError::DiskFull`); reads keep working and every earlier session is listed; **a live session whose turn is in flight when the disk fills ends that turn `Completed` while the disk is still full** (asserted: the volume is still full and the session returns to `Idle`; whether that turn's items were persisted during the outage is not asserted); after the space is freed writes resume with no restart; `PRAGMA integrity_check` is `ok` then and after a restart; every earlier session survived |
| `SIGTERM` with 500 live sessions + 500 processes, 20 of them mid-turn | `fleetd/tests/drills.rs` `sigterm_with_500...` | the 20 turns are 6 s long and asserted running (`sessions_running == 20`) when the signal is sent; exit status 0 in ~50-150 ms (budget: 25 s); every process gone; restart finds 500 sessions, all `Parked`, 0 live |

The full-disk drill's volume is HFS+, which has no sparse files, so the store's 32 MiB WAL
pre-size (more than the 8 MB volume) fails at open (ENOSPC, logged at debug) and the drill
runs with a log that was not pre-sized: nothing here exercises a pre-sized log on a full
disk. (The `SIGKILL` drill does exercise recovery of a pre-sized log, with the default
32 MiB.)

**Running the full-disk drill.** It attaches a disk image (`diskarbitrationd`, a
mount), which has no business running on every `cargo test`, so it is `#[ignore]`d
and gated like the live-agent tests:

```bash
FLEET_DRILLS=1 cargo test -p fleet-daemon --test drills -- --ignored --nocapture
```

With the variable unset `--ignored` only prints a skip notice; with it set, a
volume that cannot be created fails the test instead of skipping it. `Drop`
detaches the volume. If the test process is killed before that (a harness
timeout, Ctrl-C), the image stays mounted: `hdiutil info | grep fleetdrill`
shows it and `hdiutil detach -force <mount point>` removes it (the image file is
in the test's temp directory).

What the drills found and changed: disk-full used to surface as `Internal`
("batch commit failed"), indistinguishable from a broken database; it is now
`StoreError::DiskFull` -> `ResourceExhausted` and the batch keeps its class. The
SIGKILL drill also corrected an expectation, not the daemon: a top-level session
is a user's tab and nobody resumes it just to tell it something, so delegation
reports to a parked parent are *held* until its next turn (`broker/notice.rs`).

## Limits of this evidence

- One machine, shared with other jobs (load 13-27 on 28 cores): tails (p99.9,
  max) and rates are noisy; the before/after pairs and ratios are the evidence.
- The fake harness stands in for the agents: a real Claude session costs
  200-300 MB of its own (ARCHITECTURE §7), so the daemon-side numbers here are
  what the daemon adds, not what a user sees.
- macOS only. The Linux paths (`pidfd` in tokio, `/proc` sampling, inotify
  watch counts for 1,000 worktrees) compile but were not run at scale; the
  `hdiutil` full-disk drill is macOS-only and opt-in.
- Event latency is measured on one subscriber that sees everything; the GUI's
  filtered subscriptions are cheaper, the MCP bridge's more numerous. It is
  measured from the scheduled emit time (so it includes about 1 ms of the load
  generator's timer lateness) and excludes events lost to a lag reset.
- Nothing here exercises the GUI at these scales (headless renderer numbers are
  separate), nor ListSessions beyond 10,000.
