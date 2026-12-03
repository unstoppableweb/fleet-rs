# Worktrees at scale (PLAN slice 3.5)

## Setup

- Machine: Apple M3 Ultra, 28 cores, 96 GB, macOS 26.5.1 (APFS), git 2.50.1
  (Apple Git), rustc 1.99.0, dev profile (`opt-level` raised in the workspace).
- **The machine was shared and heavily loaded** during every run below (load
  average 14-25 on 28 cores, from unrelated jobs). Absolute wall-clock numbers
  are therefore pessimistic and noisy (compare the `fleet-git` per-add figures
  with the 293 ms/add recorded earlier on a quiet machine); git-spawn counts
  are deterministic and are the figures to trust.
- Fixture: one project whose source has 100 files; 1,000 worktrees on it.

## fleet-git: 1,000 worktrees on one mirror

`cargo test -p fleet-git --features perf --test scale -- --ignored --nocapture scale_1000`

| Step | Result |
|---|---|
| create 1,000 (all at once, serialised by the mirror lock) | 1,038 s total, 1.04 s/worktree on average (loaded machine; deciles 0.21 s ... 0.47 s for the first 600, then 3.8 s / 2.7 s / 1.5 s / 0.7 s while other jobs ran) |
| `git worktree list` | 294 ms (1,001 entries) |
| admin-dir scan (no git) | 52 ms (1,000 dirs) |
| `for-each-ref` tracking, all branches | 96 ms (1 spawn) |
| status of all 1,000 (8 concurrent) | 7.4 s, 7.4 ms/worktree, 1,000 spawns |
| remove all: rename into trash / + prune / + reap | 2.2 s / 26.7 s / 47.9 s |
| runner | 2,012 spawns, 0 failed, peak 8 in flight, background wait mean 58 ms, max 120 ms |

Create stays O(existing worktrees) per add (git itself); parallel checkout
and writing admin dirs directly remain a possible follow-up.

## Daemon boot with 1,000 worktrees: status snapshot, before/after

`cargo test -p fleet-daemon --test integration -- --ignored --nocapture projects_worktrees::scale_1000`

Method: create 1,000 worktrees through `WorktreeService::create`, wait for
statuses, wait 500 ms (so every fingerprint file is older than the scan), refresh
all (status storm), wait until the debounced snapshot row holds 1,000 entries,
shut the daemon down, then start a new `Kernel` on the same `$FLEET_HOME` and
measure until every worktree has a cached status. "Without" is the same start
after deleting the snapshot row, which is what every start used to cost.

| | create 1,000 via daemon | refresh-all storm | snapshot row |
|---|---|---|---|
| | 483 s (0.48 s/worktree) | 7.75 s | 373 KB (373 B/worktree) |

| Boot | `Kernel::open` | index ready | all 1,000 statuses cached | git spawns |
|---|---|---|---|---|
| before (no snapshot: `git status` x 1,000) | 2.3 ms | 51 ms | **5.38 s** | **1,000** |
| after (snapshot) | 1.3 ms | 118 ms | **118 ms** | **1** (one `for-each-ref`) |

The extra ~67 ms of "index ready" is the snapshot cost: decoding 373 KB and
4,000 `stat`s (one blocking task). A start where one worktree changed
rescans exactly that worktree (covered by
`restart_adopts_the_snapshot_and_rescans_only_changed_worktrees`: 2-3 spawns
for 8 worktrees).

## Attached worktrees: restart with 1,000, before/after (PLAN slice 3.7)

`fleet bench worktrees --worktrees 1000 --setup-concurrency 24` (the user's own
repository with 1,000 linked worktrees made by `git worktree add`, attached
through the daemon, a status storm, then three SIGTERM + restart cycles). Same
machine as above, shared and loaded (load average 16 for "before", 24-33 for
the "after" runs, 28 cores), release build.

"Before" is commit `ee5dc2e` (attached worktrees outside the snapshot, one
`rev-parse` + one `status` per worktree at every start, one attach request per
worktree). "After" attaches with the bulk request (`fleet-client`
`attach_worktrees`, what `fleet wt attach --all` sends), records where each
worktree keeps its git state in the store, and puts attached worktrees in the
status snapshot with the same mtime fingerprints as owned ones.

| | before | after, run 1 | after, run 2 |
|---|---|---|---|
| restart: spawn to every worktree listed with a status (p50 of 3) | **16,500 ms** | **498 ms** | **84 ms** |
| restart: git processes after the first ping (3 restarts) | **2,007** | **0** | **0** |
| restart: spawn to accepting connections, p50 / slowest of 3 | 26.5 / 61.1 ms | 49.4 / **571 ms** | 45.7 / 81.4 ms |
| attach all 1,000 | 39.4 s (16 in flight, 25/s) | 5.7 s (bulk, 176/s) | 5.4 s (185/s) |
| git processes for attach + the first status of each | 4,009 (4 per worktree) | 3,012 (3 per worktree) | 3,012 |
| scan: `DiscoverWorktrees`, 1,001 candidates | 450 ms | 1,313 ms | 735 ms |
| status storm (refresh all 1,000), two rounds | 6.1 s / 4.7 s, 1,000 spawns each | 7.9 s / 8.0 s, 1,000 spawns each | 8.1 s / 8.2 s |
| SIGTERM to exit (flushes the snapshot) | 10 ms | 28 ms | 3.7 ms |

Reading the numbers:

- **The restart cost is the point.** 16.5 s and 2,007 processes became 84-498 ms
  and none: the recorded locations let the daemon start the repository watcher
  and adopt the saved statuses (4,000 `stat`s, one blocking task) without
  running git. A restart where one worktree changed rescans exactly that one
  (`restart_rescans_only_the_attached_worktree_that_changed`). The count is
  taken after the first ping; the one `for-each-ref` of the repository (ahead and
  behind, since remote refs may have moved) runs inside the boot window, and the
  daemon test that counts from process start sees exactly 1 for three
  worktrees. A 500-worktree run: 31 ms to accepting connections, 33 ms to every
  status.
- **Run 1's slow cold start is machine load, not boot work.** Accepting
  connections does not wait for the worktree index (boot is a background task),
  one restart of three took 571 ms while the other two took 49 ms, and the
  load average on 28 cores was 24-33 at the time. Run 2 (load 23): 45.7 ms
  median, 81.4 ms slowest, 84 ms to every status. Both runs are listed because
  the first would fail the 500 ms SLO line if taken alone.
- **Bulk attach** is 7x faster than one request per worktree: validation runs
  16 paths at a time outside the attach lock, the project and the common dir
  of the local repository are looked up once per request, and the row inserts are
  group-committed. The status of each worktree then arrives after the attach
  returns (the "before" figure had the statuses overlapping the attach).
- The **scan** is one `git worktree list` of 1,001 entries; it is only run on
  request, so its cost (0.4-1.3 s here, depending on load) is paid when the user
  asks. The status storm is the same 1,000 `git status` processes as before;
  its wall time (7.9-8.2 s against 4.7-6.1 s) moved with the load average
  (24-33 against 16), not with anything this slice changed on that path.

Reproduce: `FLEETD_BIN=<old fleetd> <old fleet> bench worktrees ...` for the
"before" column (a binary built from `ee5dc2e`).

## Adding a project: why it was slow, and what it costs now

The owner's report: after "Add project" there was a delay before the project
showed up in the sidebar, with no sign that anything was happening.

**Root cause.** `add_project` answered only after the whole mirror existed, and
the GUI learns of a project from the `project_upserted` event that comes with
that answer. So the sidebar was empty for as long as `git clone --bare` of the
source took, followed by six more git processes (`symbolic-ref`, two `config`,
`fetch --prune`, `for-each-ref`, `update-ref`). The clone is not slow because of
bytes: for a local source git hardlinks the object store, which costs one `link`
per object *file*. A repository that was never garbage collected is made of
thousands of loose objects (this repository: 2,340 files, 15 MB, no pack), and
each `link` took 0.4 ms on this machine's APFS (python `os.link`, 2,340 files:
907 ms; copying them: 1,037 ms). A packed repository has a handful of files and
clones in tens of milliseconds, and a shallow one (git cannot hardlink those)
goes through `upload-pack`. A remote is a network transfer of any length.

Measured on this machine (Apple M3 Ultra, git 2.50.1, APFS; **shared and busy
during every run**, so absolute times are pessimistic and vary run to run by a
factor of two; the process counts and the answered-after times are the figures
to trust):

| What | Result |
|---|---|
| `git clone --bare` of this repository's `.git` (2,340 loose objects), single runs | 1.2 s, 3.6 s (loaded) |
| the same with `--shared` (alternates) | 0.09 s (but see below) |
| a shallow 148 MB packed repository (Canopy reference checkout), default clone | 3.8-4.0 s (through `upload-pack`, not hardlinks) |
| `cp -c -R` (APFS clone) of the packed 148 MB `.git` | 0.04 s; of the 2,340-file `.git`: 1.5 s (per-file cost again) |

**Before / after, same repository, interleaved runs**
(`cargo test -p fleet-git --features perf --test mirror_cost --release -- --ignored --nocapture`;
`FLEET_BENCH_REPO=<path>` to use your own repository; default is a synthetic one
with 2,570 loose objects; 7 runs each, milliseconds):

| | median | minimum | git processes |
|---|---|---|---|
| `git clone --bare` alone (the floor) | 1,836 | 1,498 | 1 |
| mirror creation, before | 1,798 | 1,647 | 7 |
| mirror creation, after | 1,652 | 1,576 | 3 |

Spent beyond the bare clone (minimum of 7): **149 ms before, 78 ms after**. The
four removed processes (`symbolic-ref`, two `config`, the `fetch`) are each
35-60 ms alone; the run-to-run spread on this machine (1.5-2.9 s for the same
clone) is larger than their total, which is why the medians cannot show them.
They are real and deterministic (7 -> 3 spawns, asserted by a test) and they
matter more on a loaded machine and for a remote, where the old `fetch` also
paid a second round trip. The clone itself is untouched.

**The user-visible fix is not making the clone faster but not waiting for it.**
`cargo test -p fleet-daemon --test integration --release -- --ignored
--nocapture projects_worktrees::background_add_cost` (2,500 loose objects, three runs):

| | request answered after | mirror ready after |
|---|---|---|
| `add_project` (synchronous, every older client) | 3,491 / 1,714 / 1,866 ms | the same moment |
| `add_project {background}` (the GUI) | **0.9 / 0.3 / 0.4 ms** | 3,645 / 2,059 / 2,019 ms |

The project is in the sidebar, spinning ("Preparing..."), within one frame of
the click; the clone's seconds are spent where the user can see them and
cancel them (removing a preparing project stops its clone).

**A project whose repository is already on disk** (`seed_from`; ARCHITECTURE
section 6, "Project add from a local clone"). Importing a dozen repositories
that the user already has cloned should not be a dozen downloads. The mirror is
built from the local clone with the same hardlinking clone and no network, then
pointed at the URL (`cargo test -p fleet-git --features perf --test mirror_cost --release
seeded_mirror -- --ignored --nocapture`, 7 runs each, milliseconds, machine
shared and busy). The URL here is `file://`, which is git's pack transfer with
no latency or bandwidth in it: the cheapest a clone from a URL can ever be.

| repository | from the URL (`file://`), median | from the local clone, median | git processes |
|---|---|---|---|
| this repository's `.git` (2,952 loose objects) | 827 | **141** | 3 vs 8 |
| synthetic, 2,570 loose objects (noisy run, 347-2,654 vs 163-478) | 671 | **240** | 3 vs 8 |

Over a real network the left column grows with the size of the repository and
the speed of the link (a 150 MB repository on a 100 Mbit/s link is more than ten
seconds, and every one of them is a clone the user already paid for once); the
right column does not: it is the per-object-file link cost above plus five git
processes more than a network clone, spent checking the seed (is it a
repository, shallow, borrowing objects, the same project), tidying its refs and
pointing the mirror at the URL. Across file systems git copies instead of
linking, which costs what a copy costs (bytes, not a download). The first fetch
afterwards transfers only what the seed lacks.

**Alternatives weighed and not taken.**

- *`--shared` (alternates)*: 0.09 s, but the mirror then depends on the user's
  repository staying where it is and keeping every object a fleet branch was
  built on. A `git gc --prune` after the user rebases, or moving or deleting the
  checkout, corrupts every worktree of the project. Fleet's design is that the
  mirror is independent (ARCHITECTURE section 6), so the correct trade is a
  copy.
- *`--shared` then `repack -a -d` in the background (`--dissociate`)*: safe in
  the end but unsafe for the seconds it takes, needs a second state machine
  ("ready but still borrowing"), and only moves the same per-object cost to a
  repack that is slower than the hardlinks it replaces.
- *Our own parallel hardlinking of the object store*: git's local clone copies
  refs, alternates, `shallow` files, grafts and replace refs, and picks
  differently for a shallow or linked-worktree source; re-implementing that to
  save a fraction of a second on one kind of repository is not worth the risk.
- *APFS `clonefile`*: also one operation per file for a loose repository (1.5 s
  measured), and macOS-only.

## Diff stats (`WorktreeStatus.diff`, 2026-11-07)

Every status pass also yields the worktree's diff stat (committed since the
merge base with `origin/<default>`, and uncommitted including an untracked
estimate), with caches so that a pass over an unchanged worktree spawns
nothing beyond its `git status`. Measured by `crates/fleet-git/tests/diffstat.rs`
(six refreshes of a real four-file repository, averaged; same loaded machine):

| Refresh | Clean: ms / spawns | Dirty: ms / spawns |
|---|---|---|
| status only (before this change) | 11.11 / 1 | 10.92 / 1 |
| status + diff, nothing cached | 22.47 / 2 | 33.72 / 3 |
| status + diff, cache hit | 11.14 / 1 | 11.74 / 1 |

- **Clean worktree** (`staged + unstaged + untracked + conflicted == 0`): no
  uncommitted process at all; the committed part is reused while `(HEAD, base
  oid)` is unchanged.
- **Dirty worktree**: the uncommitted part is reused while the digest of the
  porcelain output and the `(mtime, ctime, size, mode)` of every listed path
  (≤ 512) is unchanged. `git diff HEAD` runs only when there are staged,
  unstaged or conflicted entries (an untracked-only tree skips it). With a
  collapsed untracked directory (`? dir/`) the `ls-files` listing runs on
  every pass (edits inside it change no listed metadata), but the file reads
  are reused while that complete listing and its files' metadata are
  unchanged. The listing is capped per call at 819,200 bytes: a 5,000-file
  un-ignored directory yields 819,084 bytes (4,116 complete paths, the first
  200 counted), `untracked_capped`, and no failure; a capped listing is not
  cached.
- **Base moves (fetch)**: the repository's tracking pass reads
  `%(ahead-behind:<base>)` over `refs/heads` plus the two exact base refs,
  not every remote branch: with 1,000 origin branches and one local branch the
  `for-each-ref` returns **2 rows, not 1,001**. One `merge-base --is-ancestor`
  per repository proves the move is a fast-forward, and each worktree is then
  judged on its own provenance: with 100 worktrees, one of which committed
  since the last pass, a fast-forward that merges one branch costs **2 status
  scans + 2 committed diffs, not 100 + 100** (the committed one, which has no
  provenance, and the merged one; the other 98 keep their stat). A
  non-fast-forward move re-marks that repository's worktrees at Background
  priority (rare: a force-pushed default branch).
- **Create**: the base is kept per repository, so a worktree created into a
  repository that already has a resolved base copies it: **6 git processes
  instead of 7, and no `for-each-ref`** (the create's own processes plus its
  first status and diff), and the base and watcher work run after the
  project's order lock is released. Only the first worktree of a repository
  pays a tracking pass.
- **Restart**: the snapshot keeps the committed cache's provenance, so an
  unchanged worktree is adopted with its diff and no process (tests
  `restart_adopts_*`), and a changed one costs `status` + its uncommitted
  `diff` only. A snapshot from before this change has no diff: each such
  worktree is scanned once at Background priority through the scheduler's
  bounded concurrency. A cold repository's first tracking pass may take two
  `for-each-ref` (one to resolve the base ref, one with the ahead-behind atom),
  and the daemon runs `git --version` once to know whether the atom exists.
  At most four repository tracking passes run at a time across boot and
  concurrent refreshes. The boot sweep keeps only four pass futures active.

Sidebar render with stats on most rows (`headless_bench`: 1,000 worktrees,
10,000 sessions, 10,733 rows, 600 frames, four alternating runs, load average
~33): p50 1.19-1.27 ms before, 1.25-1.28 ms after (≤ 0.06 ms, within noise);
the abbreviated strings are built when a status arrives, never in render.

## Audit: git spawns per event

| Event | Spawns before | Spawns now |
|---|---|---|
| daemon start, N ready worktrees (owned or attached) | N `status` (attached: also N `rev-parse`) | 0 + 1 `for-each-ref` per project mirror and per user repository (2 on a cold repository's first pass) + 1 `git --version`; `status` (+ its diffs) only for changed/old (>6 h) worktrees |
| attach N worktrees | 4N (`rev-parse`, `rev-parse --git-common-dir` of the local repo, `symbolic-ref`, then `status`) | 3N + 1 (the common dir of the local repo is looked up once per request), plus each worktree's first diff stat: 1 committed `diff` (+ 1 for uncommitted work, + 1 `ls-files` with untracked files) |
| commit in one worktree | 1 `status` + 1 `for-each-ref` over all branches of the mirror (plus the watcher's `refs/heads/**` events under the global index write lock) | 1 `status` + 1 committed `diff` (HEAD moved), + 1 uncommitted `diff` if tracked changes remain, + 1 `ls-files` if untracked files remain (the uncommitted cache is keyed on HEAD) |
| fetch that moves remote refs | 1 `for-each-ref` | 1 `for-each-ref` (over local branches and the two exact base refs); when the default branch moved, + 1 `merge-base --is-ancestor` per repository and a rescan only of worktrees whose merge base can have moved or that have no provenance yet (see "Diff stats") |
| failed `worktree add` (branch exists, bad ref, branch in use) | 1 `worktree prune` (O(worktrees), ~9 s at 1,000) | 0 |
| first create after any removal | 1 `worktree prune` | 0 unless the create reuses a chosen slug or branch |
| long background fetch | blocks every `worktree add`/`prune` of that mirror for up to `long_timeout` | none (fetch no longer takes the mirror lock) |
| project add (mirror creation) | 7 (`clone`, `symbolic-ref`, 2 x `config`, `fetch --prune`, `for-each-ref`, `update-ref`) | 3 (`clone`, `for-each-ref`, `update-ref`) |

## Known limits

- ~~Attached worktrees are not part of the snapshot~~ (fixed in slice 3.7, see
  "Attached worktrees: restart with 1,000" above). They are part of the
  snapshot now; an attached row from before migration 0009 costs one
  `rev-parse` once, at the first start, to record where it keeps its git state.
- The snapshot fingerprint covers git state (index, HEAD, reflog, `.git`
  file), not work-tree contents: edits made while the daemon is down are
  noticed at the next *start* more than 6 h later (the bound is checked at
  start-up only), on `refresh`, when the GUI opens an attached worktree's page
  (it refreshes on open, debounced), or at the next turn in that worktree. This
  matters more for attached worktrees, which are the user's own working
  directories (a periodic slow-tier rescan in a running daemon is deferred).
- After adopting statuses, boot reads the fingerprints again once the watchers
  run (four `stat`s per worktree, no git) and scans only the ones that moved
  in between; with nothing changed that adds no process.
- A worktree whose checkout directory is gone is stored as `missing` (with its
  last known status and the fingerprint of what is left) and adopted that way
  at the next start without a scan; no git process is spent on it.
- A worktree touched less than 100 ms before its scan is stored without a
  fingerprint and is rescanned at the next start.
- `inotify` watches on Linux still scale with the number of worktrees (see
  `fleet-git/src/watch.rs`).
