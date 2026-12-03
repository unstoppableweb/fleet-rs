# Importing from another tool at scale

What does "Import from Canopy" cost on a big install, and how does it grow with
the number of items? Found by a review of the first version: an interface that
shows progress (`Client::apply_import_stepwise`, used by the CLI and the GUI)
sends one `ApplyImport` per item, and every request re-read the whole data
root.

## Setup

- Machine: Apple M3 Ultra, macOS, APFS, git 2.50.1 (Apple Git), **release**
  profile. Shared with other jobs, so absolute numbers are noisy; each
  before/after pair below was run back to back on the same synthetic root, from
  the same benchmark, and the *ratios* are the figures to trust.
- Fixture (built by the benchmark, nothing real is read): 300 MCP servers, 500
  skills of 20 files each in 20 sources (10,000 files), 60 projects that are
  real repositories with an `origin`. 860 items in all.
- Reproduce: `cargo test -p fleet-daemon --features perf --test import_cost --release --
  --ignored --nocapture` (`FLEET_BENCH_STEPS=40` to shorten the stepwise part).
  The benchmark drives `ImportService` in-process, as the kernel does for a
  request, so it measures the service and not the socket.

## What was slow

| Cost | Where | Why |
|---|---|---|
| Reading the data root once per item | `ImportService::apply` -> `read_source` | every workspace, server and skill directory read again for each of N requests |
| One `git config` per project in every scan and apply | `import::plan::probe` | 35-60 ms a process, 8 at a time |
| Finding the fleet project an item already is | `plan::find_project` | linear over all projects, two `normalize_url` allocations per project per item |

## What changed

- The reader's result for a root is kept (`ImportService::scans`): one entry,
  keyed by source and root, valid while the files the root's structure comes
  from (`ImportSource::stamp`: size and mtime of the index files and the
  directories holding workspaces, servers and skills) are unchanged **and** it
  was used within the last two minutes. `ScanImport` always reads afresh and
  refreshes the entry; `ApplyImport` reuses it. A file edited in place under an
  unchanged directory is seen at the next scan, not by an apply that follows
  within two minutes (acceptable: the user chose from the plan that scan
  produced).
- A checkout's `origin` is read from its git config file
  (`fleet_git::attach::read_origin_url`: the `.git` entry, `commondir`, the
  config) with no process; anything it does not interpret with certainty
  (includes, quoted or escaped values, old-style section names, an unreadable
  layout) falls back to `git config`. A test compares it with git on a main
  checkout, a linked worktree, a separate git dir, no origin and an include.
- Projects are indexed once per request by checkout path and normalised remote
  (`ProjectIndex`), earliest project winning, as the old walk did.

## Numbers

| | before | after |
|---|---|---|
| reader alone (`ImportSource::scan`, 860 items), warm | 71 ms | 57-132 ms (unchanged: it reads the same files) |
| `ScanImport` (reader + view + probes of 60 projects), median of 5 | 251 ms | 61 ms |
| one `ApplyImport` step **without** the import itself (dry run: read, view, judge, settle), median of 19 | 88 ms | 0.34 ms |
| stepwise apply of 300 MCP servers, one request each | 58.7 s (195 ms/step, median 168) | 40.5 s (135 ms/step, median 110) |

The per-request overhead that is not the import itself went from 88 ms to a
third of a millisecond (about 250x), and the 60 `git config` processes of a
scan (about 190 ms) are gone. The stepwise total fell by 31 % because the rest
of each step, about 110 ms, is the import itself (staging the wrapper plugin,
ingesting it into the catalog, hashing and storing its files), which this
change does not touch; the reader's cost per request was the part that grew
with the size of the root. A root with more skills (the reader's
`count_files` walks up to 5,000 entries per skill) saves more per step.

## Not done

- The plugin ingest per MCP server (about 110 ms) could be batched; a stepwise
  import of hundreds of servers is bound by it now.
- `view()` still lists the plugin catalog and reads every wrapper ledger per
  request (O(imported plugins)); not measured separately (the dry-run figure
  above is taken before anything is imported).
