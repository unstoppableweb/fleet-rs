# Markers and status

Back to [DESIGN.md](../../DESIGN.md).

Small markers come from one vocabulary in `crates/fleet-gui/src/ui/`: `Badge`,
`Count`, `Dot`, `StatusGlyph`. Never build a local pill, chip or dot.

```
What does the marker show?
 ├── Where a piece of work stands (running, failed, idle…) → StatusGlyph, with
 │     the state's name in text where there is room
 ├── A word: a state or kind (Failed, attached) → Badge
 ├── A number → Count
 └── A meaning with no text (connected, offline, waiting) → Dot
```

Before adding any marker: would plain text in the row work? Routine metadata
stays plain (`20 wt · 161 live` is quiet text, not badges). A marker must
communicate a state that materially improves scanning.

## Badge

An 18px capsule, 11px label at 450, a `-subtle` fill and the tone's strong ink.
Never bordered, uppercase, semibold or accent.

Tones (`BadgeTone`): `Neutral`, `Info`, `Success`, `Warning`, `Danger`,
`Special`. Nothing else exists. `muted(true)` quiets a badge on a completed row.
`compact()` is a 16px square tag with a 10px label, for dense views only
(diagrams, code views); nothing in fleet uses it yet.

- `Neutral`: the default. Roles, plans and kinds. (The harness is not a badge:
  it is a `HarnessMark`, see [icons](icons.md#harness-marks).)
- `Warning`: only when the badge shows something running out or waiting.
- `Success`, `Danger`, `Info`, `Special`: that state only. `Info` also marks
  something new.
- Never the accent. The accent belongs to actions.

```rust
// Correct
Badge::new("attached").muted(true)

// Incorrect: a local pill, uppercase, accent
div().rounded_full().bg(t.bg_accent).px(px(8.)).child("CLAUDE")
```

An attached worktree (one the user already had; fleet never deletes it) is
marked in the sidebar by a muted `Neutral` `Badge` reading `attached`. The
project page's "Existing worktrees" rows use `Attached` (muted) and `Missing`
(`Warning`, git's prunable state) the same way. A tracked worktree whose
checkout Fleet cannot use says so with an `Attention` `Notice` on its page
("Checkout not available"), not with a marker. Its "Changes" and "Ahead and
behind" facts read `-`: the last counts are not current.

## Count

- Next to a label: plain `fg_quaternary` text at 11px, the real number,
  proportional figures: `Count::new(n)`.
- On an icon: a 16px capsule, 10px label at 450, tabular, capped at `99+`:
  `Count::new(n).on_icon(CountTone::Attention)`. `Neutral` by default, `Unread`
  is blue, `Attention` (waiting on you) is orange.

A session row's right gutter shows the plain form: the number of delegates the
session has, `Count::new(n)`, nothing when it has none.

The sidebar uses the orange capsule on a project or worktree row to say "this
many sessions below are waiting on you": blocked on an approval or a question,
or holding a proposed plan to review. It appears only when the number is
above zero.

## Dot

6px. Tones (`DotTone`): `Unread` (blue), `Attention` (orange, waiting on you),
`Filter` (grey), `Success` (green, connected or working) and `Danger` (red,
offline or failed). Nothing else. `Success` and `Danger` are for a live
connection (the daemon link in the status bar), not for where a piece of work
stands, which is a `StatusGlyph`.

## StatusGlyph

Where work stands is one `StatusGlyph`: one glyph and one ink per state. States
(`GlyphState`): `NeedsYou` (orange question), `Running` (a green dot),
`Queued` (dashed circle), `Ready` (blue dot), `Done` (green check), `Merged`
(purple merge), `Failed` (red x), `Paused` (pause), `Cancelled` (stop, so it
never reads as done), and fleet's two additions, `Idle` (a quiet 6px dot) and
`Waiting` (a purple dot). None uses the accent.

`Queued` also marks a delegation waiting for admission (see
[interaction](interaction.md#sidebar-queued-delegates)). Like the other row
marks it carries a rich tooltip (`Tooltip::rich`, `views/sidebar/tips.rs`):
titled `Queued`, saying what it waits for by the limit's name
(`max_live_sessions` or `max_tree_concurrency`) and what starts it; its
accessible label is the short form (`Queued · waiting for a live session`,
`Queued · waiting for a delegate slot`).

Why `Idle`: in fleet most live sessions are waiting for their next prompt. Canopy
has no equivalent (its sidebar shows nothing for an idle chat), and `Ready`'s
blue dot means "finished and unseen", which would paint thousands of rows blue.
`Idle` is `fg_quaternary` so it reads as absence.

`IdleFailed` is not a session state: it is the dot of the sidebar's `Idle
Agents` row when a failed session is folded into the group (a member or anything
below one), and the dot of a session that is `Idle` because its last turn failed
or stopped at a limit (`Session.last_turn`). A limit is not an error, but the
work is not done and the person has to go on. An interruption is neither, and a
session that has background work stays `Waiting`. Its words are "Idle · last turn
stopped early"; such a session also counts in the group row's failure total. It is the `Idle` dot in the failed ink (`fg_destructive_strong`),
still, so a failure that grouping took out of the list is not lost. It is always
`labelled_as` with the count (`Includes N failed`) as its tooltip and accessible
label, so the colour is never the only cue.

`Waiting` is an idle session whose agent has background work running (a shell
job, a subagent): not working on a turn, not finished either. It is a still
`fg_special` dot, like every live session state (no session state moves, so no
state forces frames): a list of thousands of quiet idle dots still lets the few
that are waiting stand out, green `Running` and blue `Ready` keep their meaning,
and the header's words ("Idle · N background tasks") and the work drawer are
its text cues. A session
with a running turn stays `Running` whatever it has in the background.

Each domain maps its raw states onto these with `From`, never a pick per call
site. Sessions: `GlyphState::from(&SessionRow)` (which adds `Waiting` to
`GlyphState::from(StateKind)`; [colors](colors.md#state-colors) has the table).

`Running` and `Idle` are both dots and differ by ink: `Running` is the strong
success green (`fg_success_strong`, saturated in both appearances), `Idle` the
quiet `fg_quaternary` grey. Neither moves; see [motion](motion.md).

Sizes (`GlyphSize`): `Dense` 12px, `Row` 14px (rows and tabs), `Regular` 20px (a
page header). Pair it with its name in text, or a tooltip when it stands alone:
`labelled(id)` adds the state's name as a tooltip and the accessible label, and
a row or tab (no word beside the glyph) always uses it. Color never carries the
state alone.

```rust
// Correct
StatusGlyph::new(session.kind())

// Incorrect: a hand-picked icon and color for a state
Icon::new(IconName::CircleCheck).color(t.fg_accent)
```

## Sidebar row marks

Every mark on a project, worktree or session row that has no word of its own
explains itself in a rich tooltip ([overlays](overlays.md#tooltips)), built
when the pointer rests on it, except a pull request's copy, which the model
caches when the PR arrives (see below the table). Copy lives in
`views/sidebar/tips.rs` and `model/pull_request.rs`; every sentence says what
the daemon computes.

| Row | Mark | Tooltip title | What it explains |
| --- | --- | --- | --- |
| Worktree | `DiffModified`, `fg_warning` | Uncommitted changes | The non-zero `staged · unstaged · untracked · conflicted` counts (the worktree page's words and order), that files differ from the last commit until someone commits or discards them, and any conflicts: `N files have merge conflicts…`, or during a rebase `A rebase stopped on N conflicted files: resolve them, then continue or abort the rebase.` A checkout that is missing says instead that the counts are from its last scan, never that files differ now. |
| Worktree | `ArrowUp` + n | Ahead of upstream | Commits on the branch not on its upstream (named, `origin/…`). No "last fetch" here: local commits count at once, and a push moves the remote-tracking ref without a fetch |
| Worktree | `ArrowDown` + n | Behind upstream | Commits on the upstream the branch lacks, as of the last fetch |
| Worktree | `attached` badge | Attached worktree | A worktree from the user's repository that fleet tracks but did not create; Detach leaves the checkout and branch |
| Worktree | PR state glyph, leading slot | `title · #number` | The pull request's state, its queue position and phase, checks, a description preview, `@author` and when it was last updated (see the paragraph below the table) |
| Worktree | `+x −y` diff stat | none | Lines changed in the worktree: committed since the merge base with the default branch, plus staged, unstaged and untracked. `+` is added, `−` removed; a side is left out when zero. Abbreviated (`1.2k`), never rounded up |
| Project, worktree (closed) | `Clock` + n | Background work | How many sessions in it have background tasks running |
| Session (closed tree) | `Clock` | Background work | A delegate under it has background tasks running |
| Worktree | `N live` | Live sessions | Sessions holding a harness process (starting, idle, running or needing you); parked, stopped and failed are not counted |
| Project | `N wt · N live` | Worktrees and live sessions | Its worktrees in fleet and its live sessions, as above |
| Project, worktree | orange capsule | Needs you | Sessions waiting for the user to answer an approval, a question or a proposed plan |
| Session, `Idle Agents` | `TriangleAlert`, `fg_warning` | No sign of work | The delegate of the row has shown no sign of work for hours and Fleet knows no reason. A closed row has it for a delegate inside. The state glyph stays, because the state is still true. Not the orange `NeedsYou`: there is no question to answer |
| Session | `Count` | Delegates | How many sessions it handed work to (direct delegates only) |

A pull request's glyph has a rich tooltip whose words are cached in the model,
not built on hover. `PrMark::of` (`model/pull_request.rs`) builds them once,
when `WorktreeNode::set_pull_request` receives the PR. The title is the PR's
title collapsed to one line and cut at 50 characters with `…`, then ` · #number`
(`Pull request · #number` when the title is empty). The body joins these with
` · `: the state (`Open`, `Draft`, `Merged` or `Closed`; an open or draft PR in
the merge queue reads `In merge queue (#position)` and its phase: `Waiting in
queue`, `Awaiting queue checks`, `Queue checks passed`, `Locked for merge` or
`Can't merge from queue`); `Checks passing`, `Checks failing` or `Checks running`
when the checks are known; `Description:` and the first 120 characters of the
body, collapsed to one line and cut with `…`; `@author`; and `Updated` with the
relative time. That time is as of arrival: it does not tick until the PR's next
update arrives. The tooltip uses the same rich surface as the other marks
([overlays](overlays.md#tooltips)). Its cached accessible label includes the
state and queue position, when known, before the title and number.

The diff stat is the one worktree mark without a tooltip: its signed numbers
are its own words, the worktree page shows the exact committed and uncommitted
split, and a tooltip would add a hitbox per visible row per frame.

The state glyph and harness mark already name themselves (`labelled`), and a
labelled worktree's title carries its branch; those keep their plain tooltips.
The leading kind icon `Repo`, the chevron and the text of a preparing or failed
project row need none. A worktree's leading `GitBranch` needs none either,
unless the worktree has a pull request: its state glyph takes the same slot
(no column, no badge) and carries the rich tooltip described above.

Each mark sits in a hit target padded 3px across (half the row's gap) and 6px
up and down, with the padding taken back by a negative margin: a 12px glyph
answers over 18x24px and the row lays out exactly as with the bare mark. The
delegate count, always last on its row and as narrow as one digit, also takes
the row's 6px end padding. A row
carries only a few copied integers for its tooltips, and most marks build their
words only when shown (the ahead and behind marks add a weak handle to read the
upstream's name). A pull request's glyph is the exception: its title and body
are `SharedString` handles cached in the model, and the row clones those handles
(cheap, no text copied) instead of rebuilding them. Hovering one fetches nothing
and starts no timer. GPUI's tooltip registration (one hitbox plus a few
listeners) is paid per visible mark per frame; a worktree without a PR adds no
hitbox to its leading slot.
