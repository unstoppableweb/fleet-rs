# Session lifecycle transcript rows

Creation remains its own first row. All immediately following state changes
merge into a separate row, with the last state and last change's local time.
Every consecutive status run merges, regardless of duration or status: running
and idle are included. Any other transcript item ends the run, even if that
item is currently hidden inside a collapsed turn. Intermediate states appear
only in the rich tooltip, each with its full local timestamp and old/new glyphs.
The first state after creation has no meaningful previous state.

Compaction notices use the same `LifecycleRow` as point-in-time markers:
`[RefreshCw] Context compaction · <local time>`, muted and selectable. The
tooltip shows the full original observation timestamp, the action, and the
complete notice text (including any token counts or trigger). These markers
break status runs like any other transcript item and never hide in a collapsed
turn. They replace both the live compaction banner and its inline-note shape.

This addition is GUI-only. Existing `compact_boundary`, `context_compacted` and
non-debug `acp_compaction` notices are projected from their original event time
and order; ordinary notices and debug filtering are unchanged. Codex stores
`compaction_observed` as an item, which draws the same row without a
projection. During a turn it also sends `context_compacted` with an unknown
trigger: that one draws nothing, so one compaction has one row. INFO notices
are not persisted by the daemon, so no unavailable historical compactions are
backfilled. The slot retains 64 recent observed markers across snapshot
refreshes and reconnects; this cache lasts for that GUI slot, not across GUI
restarts. Projection identities are stable on journal replay, and projected
timestamps remain the original event time. No compaction wire or store data
changes.

The daemon persists individual `session_state` entries atomically with the
state row, using the same timestamp as its `State` event. `session_created`
uses the original persisted creation time. Existing sessions gain history from
the first transition after upgrade; earlier transitions cannot be reconstructed.
The `session.lifecycle` handshake feature negotiates these item shapes. Older
clients receive system messages, retaining item identity, order and timestamps.
Failed commits publish neither lifecycle events nor session row upserts. Live
actors retain their actual in-memory phase and still report causal harness
events, so turn waiters can finish during a storage failure. A failed initial
Starting write attempts to commit the failed-open state instead; if storage
continues rejecting writes, no terminal transition is invented for subscribers.
A fork starts with its own creation row, then its inherited history; the source
creation row is omitted. Inherited positions shift after the new preamble.

The GUI maintains consecutive-run ranges when transcript data changes.
Rendering looks up the range and a bounded cache of labels and tooltip data;
it never scans the transcript per frame. Extending a run remeasures its first
row, preserving its identity and scroll anchor. Historical clocks are absolute
and request no timer or idle frames. macOS uses Foundation's local date/time
formatter, including the user's hour-cycle override. Other platforms use local
time and the process locale.

The row is a shared `LifecycleRow`: `StepRow` geometry, normal 13px type,
`fg_tertiary` text, and the sidebar's `StatusGlyph` mapping. Creation uses Plus.
The text, including its displayed time, is selectable through the existing
transcript selection (#42); icons and tooltip text are chrome. Hidden
intermediate changes are not copied as transcript text. State and creation rows
never collapse. They participate in the same list, sticky-message projection,
pagination and jump-to-latest behavior as other transcript rows. Tooltip content
scrolls if the complete run exceeds the viewport.

Local proof: `headless_lifecycle` captures rows, creation and a three-change
hover tooltip in light and dark, and checks the tooltip's complete history.
UI-only regression probes live in ignored `scratch_` tests. Retained tests
cover protocol compatibility, original event timestamps and restart durability.

## Captures

All captures use the real headless renderer. Full-resolution originals stay in
`target/screenshots`; these copies are resized to 1×.
The creation tooltip adds only the full local timestamp. The merged tooltip
shows all three changes across approval, running and idle.

| Surface | Dark | Light |
| --- | --- | --- |
| Rows and collapsed turn | [PNG](transcript-state-rows/rows-dark.png) | [PNG](transcript-state-rows/rows-light.png) |
| Creation tooltip | [PNG](transcript-state-rows/tip-created-dark.png) | [PNG](transcript-state-rows/tip-created-light.png) |
| Three-change tooltip | [PNG](transcript-state-rows/tip-merged-dark.png) | [PNG](transcript-state-rows/tip-merged-light.png) |
| Compaction details tooltip | [PNG](transcript-state-rows/tip-compaction-dark.png) | [PNG](transcript-state-rows/tip-compaction-light.png) |
| 520px window, 220px sidebar | [PNG](transcript-state-rows/narrow-dark.png) | [PNG](transcript-state-rows/narrow-light.png) |

`headless_lifecycle` also selects and copies the transcript through the real
bindings. Creation and all four merged status rows, including their times,
copy, together with the compaction marker; tooltip-only intermediate states
and compaction details do not. Both row captures contain state and compaction
markers together. Labels give way before times
in a narrow row. Native Foundation formatting produces the local date, time
zone and hour cycle; the captures use the current macOS 12-hour preference.

## Local proof and performance

- Durability red: the baseline starts with a message, with no creation entry.
  Green: creation and state entries replay identically after restart, and the
  persisted timestamps equal the original state events. `TurnEnded` follows
  the commit, so an immediate reader sees the complete history.
- Fork red: removing the copied-position offset silently drops the legacy
  source's first message behind the new creation row (2 entries instead of 3).
  Green: the source messages and their identities survive after that preamble.
- Write-failure red: SQLite rejection triggers expose an uncommitted lifecycle
  event and leave a new session Starting without an actor. Green: no rejected
  lifecycle publication, unchanged cold-stop history, and a committed failed
  open after a transient Starting-write failure.
- UI scratch red: without merging, five entries show instead of two status
  runs and their separating tool. Green: consecutive runs merge, live append
  keeps the first row's anchor, and older-page loading merges the boundary.
  These scratch probes are not committed.
- Compaction scratch red: a notice creates a banner and no history item.
  Green: replay-safe timestamped markers, unchanged source events and detail,
  state-run boundaries, snapshot/opening/reconnect handling, ordinary banners
  and debug filtering. These probes are inline scratch work and are removed.
- The idle check with creation, state and compaction rows drew **0 frames over 150 simulated
  seconds**, with 75 daemon heartbeats, no state notifications and no requests.
- A local release probe over 240 forced draws measured 1,000 consecutive
  statuses at **0.95 ms mean / 1.22 ms p95**, and 100,000 at **0.94 / 1.22 ms**,
  after the initial projection/cache fill. Steady drawing does not scale with
  the hidden history length.

Back-to-back release gates, 240 frames each, using this worktree's target dir:

| Scene | Before mean / p95 | After mean / p95 |
| --- | --- | --- |
| 10,000 transcript items, 50 appends/s | 1.83 / 1.95 ms | 1.49 / 1.78 ms |
| 10,000 sidebar sessions, 33 events/frame | 1.33 / 1.70 ms | 1.34 / 1.63 ms |

The transcript kept following the tail. The baseline uses the GUI renderer and
projection from `2e698c2` under the same dependency graph, with compatibility
match arms for the new item variants (unused by those benchmark fixtures).
The baseline had a long scheduling outlier; these results establish no observed
regression, not a claimed speedup. CPU render-to-paint only, excluding GPU time.
