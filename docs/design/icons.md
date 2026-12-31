# Icons

Back to [DESIGN.md](../../DESIGN.md).

## Source

Every icon is a variant of `IconName` (`crates/fleet-gui/src/ui/icon.rs`), the
app's icon manifest: Lucide at a 2px stroke, plus Primer Octicons for Git
concepts, plus two vendor marks (Claude, OpenAI) for harnesses. The SVGs are
vendored in `crates/fleet-gui/assets/icons/{lucide,octicons,marks}/` with their
licenses (ISC, MIT; the marks: see below) and embedded in the binary; `assets::Assets`
serves them to GPUI's `svg()`. Versions and hashes: `assets/SOURCES.txt`.

To add one: fetch it with `assets/icons/vendor.py` (add the name to its list),
then add a row to the `icons!` list in `icon.rs`. A test fails if the files and
the list disagree. `vendor.py --octicons NAME …` vendors only the named Octicons
and leaves the rest untouched; the two PR-state glyphs `git-merge-queue` and
`git-pull-request-closed` were added that way and are pinned by hash in
`assets/SOURCES.txt`.

If the right icon does not exist, use a clear text label or no icon. Never
fabricate a logo or use emoji, initials, punctuation or Unicode glyphs
(`▸`, `↑`, `…` as an icon) as interface icons.

## Which icon set?

```
Is the concept Git or GitHub (branch, commit, merge, pull request and its
draft state, fork, file diff, repository)?
 ├── Yes → Primer Octicons, 24px set, with its viewBox inset
 │         (merge conflict is the exception: Octicons has no glyph, so use
 │          `Alert`, as GitHub's merge box does, never `GitMerge`, which
 │          means merged)
 └── No → Lucide. No other concept uses Octicons.
```

| Concept in fleet            | Icon                                   |
| --------------------------- | -------------------------------------- |
| Project (a repository)      | `Repo` (Octicons)                      |
| Worktree, branch            | `GitBranch` (Octicons), or with a pull request its state glyph in the same slot ([below](#pull-request-marks)) |
| Pull request state          | `GitPullRequest`, `GitPullRequestDraft`, `GitMergeQueue`, `GitMerge`, `GitPullRequestClosed` (Octicons) |
| Dirty working tree          | `DiffModified` (Octicons)              |
| Ahead, behind               | `ArrowUp`, `ArrowDown` (Lucide)        |
| Session state               | `StatusGlyph`, never a hand-picked icon |
| The harness running a session | `HarnessMark` (Claude and OpenAI logos, else a letter), never a hand-picked icon |
| Harness change pending       | `TriangleAlert`, `Sm`, warning ink     |
| Harness handoff in history   | `ArrowRightLeft`, `Sm`, muted or error ink |
| Background work inside a collapsed row | `Clock`, `fg_tertiary`, `Xs` (a roll-up mark after the title; the `Waiting` state itself is a dot) |
| Delegate with no sign of work for hours | `TriangleAlert`, `Xs`, `fg_warning` (after the title, also on a closed row above it) |
| A background task's kind    | `Terminal` (shell), `Bot` (agent), `Network` (workflow), `Wrench` (other) |
| A worktree or session another session created (origin gutter) | `Bot`, `Xs`, `fg_tertiary`, `fg_quaternary` once the creating session has ended or is not loaded; the tooltip names the creator |
| A pinned worktree or session (pin gutter) | `Pin`, `Xs`, `fg_tertiary`; it takes the origin gutter's place, and its tooltip shows both marks, each with its icon |
| Pin and Unpin in a row menu | `Pin`, `PinOff`                        |
| Disclosure                  | `ChevronRight` (collapsed), `ChevronDown` |
| New                         | `Plus`                                 |
| Plugins and skills          | `Puzzle`                               |
| Marketplace (a repository of plugins) | `Repo` (Octicons)            |
| Choose a folder (Browse)    | `Folder`                               |
| Attach files; an attached file | `Paperclip`                         |
| An attached image (no thumbnail yet) | `Image`                       |
| Remove an attachment        | `X`                                    |
| Type your own answer (question card) | `Pencil`                      |
| Close a question card       | `X`                                    |
| Update, refresh             | `RefreshCw`                            |
| Focus Mode (chat header toggle) | `Focus`                            |
| Where a message came from ("Sent from" header) | `Terminal` (the CLI, also an agent's), `Bot` (peer mail), `SquareKanban` (a labelled sender such as the board), `Puzzle` (MCP, also an agent's), `Globe` (Remote Control), `Clock` (scheduled), `Network` (parent or delegate), `RefreshCw` (fleet) |
| Remove a catalog entry      | `Trash2`                               |
| Theme switch                | `Sun`, `Moon`                          |

## Installed application icons

Worktree **Open in** shows the actual installed application's native bundle
icon, as Canopy does. This is a deliberate exception to the SVG manifest:
these product marks retain their colors, use a 16px slot and are extracted
off the UI thread. Failed extraction leaves the slot empty.

## Harness marks

`HarnessMark` (`crates/fleet-gui/src/ui/harness_mark.rs`) says which harness
runs a session, in sidebar rows, tabs and the composer's model picker (its chip
and the menu's header). It is the one place a logo appears.

- `claude` (Claude Code) draws the Claude mark, `codex` the OpenAI mark
  (`IconName::ClaudeMark`, `IconName::OpenAiMark`), and the ACP agent
  `antigravity` the Antigravity mark (`IconName::AntigravityMark`); its name
  is `Antigravity`, the preset's display name, not the lower-case id. The
  mark is keyed on the agent id alone (a row has no catalog entry): an
  `[[acp.custom]]` agent with the preset's id replaces the preset by design
  (fleetd warns), so it is the agent the person chose to run as
  `antigravity`.
- Everything else (another ACP agent, the fake harness) has no logo, and fleet draws
  none. It shows a monogram instead: the first letter or digit of the agent's
  name, upper-cased, in a 14px square with a hairline outline and 10px type;
  `A` for an ACP harness with no agent name, `F` for the fake harness. This
  is a deliberate exception to "no initials as icons": the letter is the
  agent's own name abbreviated, so it invents nothing. A real mark for another
  agent arrives the way these two did (vendor the SVG, add an `IconName`, map it
  in `Mark::of`).
- Ink is a foreground role, never the brand colour: `fg_tertiary`, and
  `fg_quaternary` once the session has ended. Hue in a session list means
  state, and a screenful of orange and black logos would drown it.
- The mark is 14px (`IconSize::Sm`) in a fixed 14px box, so titles align
  whichever mark a row has. Rows and tabs call `.labelled(id)`: the tooltip and
  the accessible label read the agent name, else `Claude` / `Codex` / `ACP` /
  `Fake`. The model is not in the tooltip: it would need an owned copy of a
  string per visible row per frame.
- Tabs use the same mark between the state glyph and the title (this replaces
  their harness pill; a tab is the same concept as its sidebar row, and the
  strip gets 50-70px per tab back).

Provenance (`assets/SOURCES.txt` has the hashes): both SVGs are byte-for-byte
copies of Canopy's `apps/mobile/assets/icons/canopy/claudeai.svg` and
`openai.svg` (the same owner), which are already single-path, filled and
monochrome, so they tint like the stroked icons and needed no simplification
(GPUI uses only the alpha of an SVG; the `#000000` fill is ignored). They are
the marks of Anthropic PBC and OpenAI. They appear only to identify the harness
that runs a session, never as fleet's own branding.

`antigravity.svg` is a byte-for-byte copy of the one-color icon in Google's
Antigravity press kit (`https://antigravity.google/press`, "Icon - One Color").
It keeps Google's own clear space in its 180-unit viewBox, so the glyph draws
smaller in its 14px box than the other two; it is not cropped or redrawn.
Google's partner guidance allows a product icon "only when necessary", for
example "a UI showing an action", and asks that it not be shown "by itself"
nor seem to come from Google: here it is always labelled with the agent's
name and only names the agent that runs a session. Google LLC owns the mark.

## Pull request marks

A worktree with a pull request shows its state's glyph in the `GitBranch` slot
(no column, no badge). `PrMark::of` (`crates/fleet-gui/src/model/pull_request.rs`)
maps the model's `PullRequest::glyph()` to an icon and ink once, when the PR
arrives. The precedence is the model's:

| Glyph (`PrGlyph`) | Icon | Ink | State |
| --- | --- | --- | --- |
| `Merged` | `GitMerge` | `fg_special_strong` | Merged |
| `Closed` | `GitPullRequestClosed` | `fg_destructive_strong` | Closed, not merged |
| `MergeQueue` | `GitMergeQueue` | `fg_warning_strong` | Open or draft, in the merge queue; a queued draft shows this, not `Draft` |
| `Draft` | `GitPullRequestDraft` | `fg_secondary` | Draft |
| `Open` | `GitPullRequest` | `fg_success_strong` | Open |

- Open is green on purpose; [colors](colors.md#state-colors) says why it
  differs from Canopy's row.
- Checks (passing, failing, running) never change the glyph. They appear in the
  tooltip only.
- A worktree without a PR keeps its plain `GitBranch` in `fg_tertiary`, with no
  tooltip.
- The glyph's cached accessible label names its state, queue position when
  known, title and number. Each state has its own shape, so the state never
  rests on colour alone. The tooltip's words are in
  [markers](markers.md#sidebar-row-marks).

## Sizes

Size an icon with a step of the scale (`IconSize`), never a number. An icon with
no size is `Sm`.

| Size  | px | Use                                              |
| ----- | -- | ------------------------------------------------ |
| `Xs`  | 12 | Badge glyphs, small chevrons, ahead/behind arrows, the origin gutter |
| `Sm`  | 14 | The default: buttons, rows, icons in text        |
| `Md`  | 16 | A compact icon control's true glyph              |
| `Lg`  | 18 | Larger controls                                  |
| `Xl`  | 20 | Page header glyphs, navigation icons             |
| `Xxl` | 24 | Large standalone art (empty states)              |

At `Xs` a Lucide glyph is drawn with a 1.5px stroke (the asset source serves a
`?stroke=1.5` variant), so the small mark keeps the weight of the 14px icons
beside 12–13px text. Octicons are filled shapes and are unaffected.

Keep the glyph size independent of a larger hit target.

## Ink

An icon takes its ink from a role (`.color(theme.fg_tertiary)`); the default is
`fg_secondary`. Quiet metadata icons (row leading icons, a worktree's `GitBranch`) are
`fg_tertiary`; disclosure chevrons `fg_quaternary`; state glyphs take their ink
from `StatusGlyph`; a pull request's glyph takes its state's ink
([pull request marks](#pull-request-marks)).

## One concept, one component

A concept that recurs across views has exactly one icon, and every view renders
it through the shared component (`StatusGlyph` for state). Change the glyph in
that one place, never at a call site.
