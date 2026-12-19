# fleet design

The design contract for fleet's desktop app (`crates/fleet-gui`). Read this
file before building, changing, or reviewing UI, then read the topic files
below that your task touches. Source code stays authoritative for
implementation details; these files say which part to use where. A citation of
`DESIGN.md` elsewhere in the repository means this file and `docs/design/`
together; a section name ("Typography", "Color") maps to the topic file of the
same subject.

Fleet is a workspace for supervising many coding agents across many
worktrees. It should feel calm, capable, direct and structurally stable:
confidence comes from clear state, precise language, predictable placement and
low friction, never from decoration. The look is Canopy's (see
[Provenance](#provenance)); the density rules are fleet's own, because fleet
shows thousands of sessions at once.

Feature-specific design notes may refine these rules for a bounded piece of
work. A deliberate deviation names the rule, the affected surface, and why the
exception improves the user's task.

## Priorities

When requirements compete, protect them in this order:

1. The user's work, supplied facts, state and task constraints.
2. Performance at scale: a design that cannot render 10,000 rows at frame rate
   is not a design (see [Fleet additions](#fleet-additions)).
3. Platform conventions and existing product behavior.
4. A clear current question, state and next action.
5. fleet's semantic tokens and shared components.
6. Accessibility and responsiveness.
7. Polish, as long as it does not weaken hierarchy or speed.

## Non-negotiables

- **Invent nothing.** No made-up names, logos, navigation destinations,
  actions, permissions, states or behavior. Use the daemon's facts. When
  information is missing, use a neutral label or omit the element. A button
  exists only when something answers it.
- **One home per fact.** Repeat a fact only when it must stay visible while the
  user acts, or when the second use answers a different question. The sidebar
  previews, the detail page holds the detail, the status bar holds daemon-wide
  totals.
- **Real navigation only.** Persistent navigation mirrors the app's actual
  information architecture (project, worktree, session). Never turn on-page
  headings into a fake sidebar.
- **Semantic tokens only.** No raw color values anywhere under `src/views/` or
  `src/ui/`; read a role from the theme (`theme.fg_primary`). See
  [colors](docs/design/colors.md).
- **Icons come from the manifest.** No emoji, initials, Unicode glyphs or
  fabricated logos as icons. Use `IconName`. The one exception is the
  `HarnessMark` monogram (a harness with no vendored logo shows the first
  letter of its name), which says whose agent it is rather than posing as a
  logo. See [icons](docs/design/icons.md).
- **Shared component before local markup.** Look in `crates/fleet-gui/src/ui/`
  first. A component's variant enum is the complete list of what exists; an
  unlisted variant is a bug. A view never hand-rolls a pill, dot, row, tab,
  button or key/value grid.
- **Components place, views never restyle.** A view positions a component
  (width, margin, flex); it does not replace the component's height, padding,
  radius, type, color, border, state or motion. Missing capability means
  extending the component and this document, not a local override.
- **Earn every surface.** Build hierarchy with placement, whitespace, type and
  alignment before adding a card, outline, shadow, badge or accent.

## Topic files

| File                                      | Read when you                                                      |
| ----------------------------------------- | ------------------------------------------------------------------ |
| [principles](docs/design/principles.md)   | start a new screen: product character, defaults to reject          |
| [colors](docs/design/colors.md)           | pick any color: roles, state colors, the token mapping table       |
| [typography](docs/design/typography.md)   | set text: scale, weights, fonts, figures                           |
| [icons](docs/design/icons.md)             | add or pick an icon or glyph                                       |
| [layout](docs/design/layout.md)           | arrange a view: spacing roles, surfaces, radii, rows, overflow     |
| [pages](docs/design/pages.md)             | build the detail page: `PageHeader`, facts sections                |
| [chat](docs/design/chat.md)               | build or change the session page, including the transcript, banner scroll area, approvals, and composer |
| [overlays](docs/design/overlays.md)       | open a menu, popover or dialog; add a form                         |
| [search](docs/design/search.md)           | search or filter a page list                                       |
| [buttons](docs/design/buttons.md)         | add an action: `Button` variants and sizes                         |
| [markers](docs/design/markers.md)         | show a state or number: `Badge`, `Count`, `Dot`, `StatusGlyph`     |
| [feedback](docs/design/feedback.md)       | report state: `Notice`, toasts, errors, empty states, loading      |
| [interaction](docs/design/interaction.md) | handle hover, selection, keyboard, tabs, the sidebar tree          |
| [motion](docs/design/motion.md)           | animate anything                                                   |
| [content](docs/design/content.md)         | write interface copy                                               |
| [process](docs/design/process.md)         | verify: screenshots, performance, the checklist                    |

Canopy topics fleet has not needed yet: the rest of forms beyond the fields in
[overlays](docs/design/overlays.md). When
fleet builds one, adopt Canopy's rule from `references/canopy/docs/design/` and
add the topic file here in the same change. Settings is built: its page is in
[pages](docs/design/pages.md#the-settings-page). fleet deliberately does not
adopt two of Canopy's settings: an app-managed proxy and account pooling.

## Fleet additions

Canopy is a chat app with a few dozen rows. Fleet is a supervisor with
thousands. These rules exist only here.

- **Virtualized, stateless rows.** The sidebar is one `uniform_list`. A row is
  a function of the model that is rebuilt for the visible range each frame:
  no entity per row, no per-row state, no per-frame allocation you can avoid.
  Every row is the same height ([`ROW_HEIGHT`], 32px) because the list
  requires it. Frame time of the 10,000-session headless bench is a regression gate (see
  [process](docs/design/process.md#performance)).
- **Sidebar rows are text-xs (13px).** Canopy's sidebar uses 14px; fleet's rows
  carry a status glyph, a harness mark and a title, so they drop one step.
  Row height, radius and inset are Canopy's.
- **Harness mark.** Every session row and tab shows which harness runs it as a
  14px `HarnessMark` in the left gutter, after the state glyph: the Claude logo
  for Claude Code, the OpenAI logo for Codex, the Antigravity logo for the
  `antigravity` ACP agent, and for another ACP agent or the fake harness the
  first letter of its name in a small outlined square. It is a
  kind, so it is neutral (`fg_tertiary`, `fg_quaternary` once the session has
  ended; no brand colour, because hue is reserved for state) and carries the
  harness name as a tooltip and accessible label. It replaced the harness
  `Badge`, which cost 50-70px of every row's width. See
  [icons](docs/design/icons.md#harness-marks).
- **Session row anatomy.** `chevron (16px) | state glyph (14px) | harness mark
  (14px) | title (flexes, truncates) | background roll-up | child count`. The
  left gutter is fixed (three 14-16px slots) so titles line up in one column;
  the state dot keeps the leading-icon column every other row kind uses. The
  right gutter holds the number of delegates the session has (`Count`, quiet
  text) and is empty for a session with none; the count is of direct delegates
  and stays shown whether the tree is open or closed. A far-left origin gutter
  (`Bot`, 12px) is not one of those slots: it is overlaid inside the row fill on
  a worktree or session another session created, so it never moves a title. See
  [interaction](docs/design/interaction.md#origin-gutter).
- **Tabs per worktree.** A worktree's top-level sessions are its tabs. The
  active tab is the top-level ancestor of the selected session, so selecting a
  subagent in the sidebar keeps its owner's tab lit.
- **Subagent nesting.** Delegated sessions indent 14px per level under their
  parent in the sidebar and keep the same row anatomy. Depth is shown by
  indent only; no connector lines, no extra badge (the parent's child count
  is plain quiet text, not a marker).
- **Pinned section.** Pinned worktrees and sessions repeat at the top of the
  sidebar with their ancestry, then a divider and the tree. It is built in the
  same flatten pass from a small index of pins. See
  [interaction](docs/design/interaction.md#pinned-section).
- **Sidebar search and filter.** A `SearchField` under the `Projects`
  header narrows the tree by a fuzzy query and one Filter menu (project,
  status, harness, model, pull request, worktree group). Results keep their
  ancestors; matched characters are bold. It is one pass of the same
  flatten, run when the query or a filter changes and, while filtering,
  once per applied event batch; never per frame. See
  [search](docs/design/search.md#sidebar-search).
- **Sticky parent rows.** While the list scrolls, the ancestors of the top
  row (at most four: project, group or worktree, parent sessions) stay
  pinned over it, with or without a filter. They are a `uniform_list`
  decoration computed from the scroll offset at paint: O(depth) per frame,
  no state, no timer. See
  [interaction](docs/design/interaction.md#sticky-parent-rows).
- **Delegates in another worktree.** A delegate that works in a different
  worktree (or directory) from its parent is listed under that place, after the
  place's own sessions, not under the parent. Its origin gutter links back to
  the parent. See [interaction](docs/design/interaction.md#origin-gutter).
- **Side worktrees.** The `Worktrees an agent created` setting lists a worktree
  a session created on its own (the default), under the worktree that created
  it (nested, one level per link), or directly under the first worktree of its
  creation chain (flat). See
  [pages](docs/design/pages.md#creation-origin) and
  [interaction](docs/design/interaction.md#side-worktree-grouping).
- **Idle trees close themselves.** A session tree (a top-level session with
  delegates) collapses once when it becomes fully idle: nothing in it is
  starting, running, awaiting approval or holding background work. It fires on
  the busy-to-idle transition only, never on load or on idle-to-idle changes,
  so a tree the user opens again stays open until it works and settles again.
  A tree that contains the selection is left open (collapsing would hide the
  selected row) and is not retried when the selection moves away. See
  [interaction](docs/design/interaction.md#sidebar-tree-auto-collapse).
- **Idle agents fold away.** Below a session, the delegates whose whole subtree
  is idle (the delegate and everything under it idle, parked, stopped or
  failed, with no background work) sit under one closed `Idle Agents` row after
  the working ones; a delegate with anything busy in or below it stays in the
  normal list, and the rule repeats down that busy ancestry. Top-level sessions
  are never grouped. The purple `Waiting` state is busy. Groups never nest:
  below a session that is itself in a group, its delegates show directly in
  their normal order as ordinary session rows. The row is a session-row sibling
  at its delegates' indent: `chevron | idle dot | (empty harness slot) | label
  | count`, with the count of delegates it holds, and no harness mark. When a
  failed session is anywhere inside the group the dot is the failed red
  (`fg_destructive_strong`, still) and its tooltip reads `Includes N failed`.
  It opens and closes like any container, stays as the user left it while
  members come and go, and opens by itself when the selection is inside it. See
  [interaction](docs/design/interaction.md#sidebar-idle-agents).
- **Queued delegates.** A delegation waiting for admission (a slot of its
  tree, or a live session of the daemon) is shown, not hidden until it starts.
  One with a session row (a parked delegate whose next run waits) keeps its
  row with the dashed `Queued` glyph; one without a session yet is a row of its
  own under its parent, after the working delegates and before the `Idle
  Agents` row: `(no chevron) | Queued glyph | (empty harness slot) | the task's
  description in secondary text`. The glyph's rich tooltip (like the other row
  marks') names the limit it waits for (`max_live_sessions`, a live session of
  the daemon; `max_tree_concurrency`, a slot of its tree) and what starts it.
  It counts in the parent's delegate count and as busy, so its tree
  neither auto-collapses nor folds it away. See
  [interaction](docs/design/interaction.md#sidebar-queued-delegates).
- **`Idle` glyph.** Canopy's nine status glyphs plus one: a quiet 6px dot for a
  live session waiting for its next prompt, so thousands of idle sessions do
  not shout (see [markers](docs/design/markers.md#statusglyph)).
- **Running is a green dot, not a spinner.** The `Running` glyph is a still
  dot in the strong success green wherever session state shows (sidebar rows,
  tabs, the page header), so it parts from the quiet grey `Idle` dot by color
  alone and nothing in the app animates for session state. A spinning glyph
  forces a frame every vsync; a screenful of running sessions would hold the
  window at 60 fps with every row rebuilt each time, and a slower stepped
  spinner still needs a shared timer and a redraw of the whole tree per tick.
  Rows and tabs carry the state's name as a tooltip and accessible label.
  ([motion](docs/design/motion.md), [markers](docs/design/markers.md#statusglyph))
- **Mono identifiers.** Branches, worktree paths, ids and model names are
  JetBrains Mono wherever they appear, including sidebar branch rows. A
  worktree's label is a name a person chose, not an identifier: it is set in the
  interface font, and the branch it stands in front of stays mono (the page's
  secondary line, the sidebar row's tooltip).

## Provenance

This design system is adapted from Canopy's (`references/canopy`, the same
owner): its `DESIGN.md`, `docs/design/*.md`, `docs/ux-writing.md`, and the
tokens and components in `packages/ui-shared`. The text is rewritten for
GPUI and Rust and trimmed to what fleet uses; the color values, type scale,
dimensions, radii and marker vocabulary are Canopy's. Canopy remains the
reference when a question is not answered here.

[`ROW_HEIGHT`]: crates/fleet-gui/src/ui/list_row.rs
