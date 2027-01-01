# Interaction

Back to [DESIGN.md](../../DESIGN.md).

Interactive components define each state that applies: default, hover, active,
selected, disabled, loading, error. Stateless components (`ListRow`, `Tab`,
`Button`) take the state as a parameter from the view that owns it.

## Basics

- The pointing hand is for links inside text. Controls, rows and tabs use the
  arrow.
- Never hide required controls or feedback behind hover. Hover may enhance an
  affordance; it never reveals required function.
- Hover feedback is instant (see [motion](motion.md)).
- Keep destructive actions apart from routine actions.
- App chrome does not select text on drag. When selectable text lands
  (transcripts, paths in the detail page), mark copyable content explicitly and
  keep controls inside it non-selectable.

## Selection

- Selection is neutral: the selected row is `bg_muted`, tabs show a 2px accent
  underline. Never rely on color alone, and never use the accent to tint a
  selected sidebar row (every row is equally actionable).
- Keyboard focus on a sidebar row is the selection itself: the tree is one
  focus target (`Sidebar::focus`) and arrow keys move the selection. There is no
  separate focus ring on rows.
- The sidebar scrolls the minimum needed to keep the selection visible
  (`ScrollStrategy::Nearest`), and also when the selection changes from outside
  the sidebar (a tab click sets `reveal`). It never recenters.
- **Transcript text** is selected like a page's: a drag, a double click (a word)
  or a triple click (a paragraph, or a line in code and output), Shift-click to
  extend. A drag is never a click, so it opens no link and toggles no row. See
  [chat](chat.md#selecting-text).

## Sidebar tree auto-collapse

A session tree closes itself once, when it becomes fully idle.

- **Fully idle** means every session in the tree (the root and all delegates at
  any depth) is idle, parked, stopped or failed with no background work.
  Starting, running, awaiting approval, or holding background work (an idle
  session that is `Waiting`) is busy.
- **When**: only on the transition of the tree's last busy session to idle,
  and only for a top-level session with delegates. Loading a snapshot, a
  re-list, an idle-to-idle change and a session moving between parents never
  collapse anything. Only the root closes; delegates keep their own state.
- **Once**: the collapse is an ordinary expansion state. If the user opens the
  tree again it stays open until it becomes busy and then fully idle again.
  A tree the user already closed is left as it is.
- **The selection wins**: a tree that contains the selected session (the user
  is looking at a delegate) stays open, because collapsing would hide the
  selected row. It does not close later when the selection moves away. A
  selected root row is visible after the collapse, so it closes.
- **Cost**: the model keeps, per session, the number of busy sessions below
  it (`Model::below`, next to the failed count). A change of one session's busy flag walks its
  ancestor chain (at most 12 links) and, if it went idle, checks its root. No
  scan of a tree or of the fleet; the row list is rebuilt once per event batch
  when a collapse changed it. A collapsed parent still shows the `Clock`
  roll-up when a hidden delegate has background work.

## Sidebar idle agents

Below a session that is not itself in a group, delegates are split in two: the
ones with something busy in or below them stay in the normal list, and the ones
whose whole subtree is idle go under one `Idle Agents` row after them. Each part
keeps the delegates' own (tab, creation) order, so a row that changes sides is
the only thing that moves.

- **Idle** is a session with no work going on: idle, parked, stopped or
  **failed**, with no background work. **Busy** is anything else: starting,
  running, awaiting approval (needs you), and idle with background work (the
  purple `Waiting` state). This is the same rule as the auto-collapse above, so
  the two agree: a failed session counts as idle in both. A delegate is filed in
  the row only when it and everything below it is idle; one busy session deep
  down keeps its whole ancestry outside the rows, and at each level of that
  ancestry the level's own fully idle delegates sit under that level's row.
- **Groups never nest.** A member's subtree is idle by definition, so a second
  row inside it would only add depth and a click. Below a session that is in a
  group (at any depth), its delegates show directly, in their normal order, as
  ordinary expandable session rows: not split, no `Idle Agents` row. Only a
  session on the busy ancestry, outside every group, splits its delegates. If a
  busy session appears below a member, the member's branch leaves the group and
  the member now splits its own delegates.
- **Top-level sessions** (the tabs of a worktree) are never grouped, and
  neither is the project or worktree level.
- **Anatomy**: a row at the delegates' indent. `chevron | idle dot | (the
  harness mark's slot, empty) | "Idle Agents" in tertiary text | count`. The
  count is the delegates the row holds directly, matching the parent's own
  delegate count. Members are one level under the row, and their own delegates
  one level under them.
- **Failures inside**: when the group holds a failed session, anywhere in it (a
  member, or something below a member, since the subtrees are folded away), the
  dot is the failed red (`fg_destructive_strong`) instead of the quiet idle
  grey: still, the same 6px dot. A failure folded out of sight is not lost.
  Color is not the only cue: the dot is a labelled glyph whose tooltip and
  accessible label read `Includes N failed` (N is every failed session inside,
  not the members). A group with none keeps the quiet dot and no tooltip.
- **Default and memory**: closed. Opening or closing it is ordinary expansion
  state, kept for the life of the app (and across a re-list) per parent, and
  kept while the row is empty: a member that starts working leaves, an empty row
  disappears, and when something idles again the row comes back as the user left
  it. Closing a session's row never touches its tree's other rows.
- **The selection is never in a closed row.** When the selected session is a
  member (or below one) the row opens: selecting it from outside (a tab, a new
  session), and a selected working session that finishes and moves into the row.
  Only the outermost row on the way is opened (there is no other). The opening is
  an ordinary expansion, so it stays after the selection moves on. Closing the
  row while the selection is inside it selects the row itself (the selected row
  stays visible, as when a parent collapses). The row is a selectable node; with
  the row selected the detail pane shows the Idle Agents page
  ([pages](pages.md#per-node-pages)), and the tab bar keeps the owner's tab lit.
- **With the auto-collapse**: independent. Under a working root, a delegate that
  goes idle just moves into the row; only the busy-to-idle transition of the
  last busy session closes the root, as before, and a selected `Idle Agents`
  row holds its root open like a selected delegate does. A re-opened root shows
  its closed row, with whatever state the row had.
- **Cost**: the model keeps each parent's delegates already split in two sorted
  lists, and, next to the busy count of the auto-collapse, a failed count of
  sessions below each session (`Model::below`). A flip of one session walks its
  ancestor chain (at most 12 links); at each link the busy count crossing zero
  moves that one delegate between its parent's two lists (a binary search and a
  `Vec` move), and the link's share of its parent's failed total is adjusted in
  O(1) (the share is remembered per member, `Model::credited`, so nothing is
  rescanned). Flattening reads the busy list, the row, and the idle list only
  when the row is open; whether a session is inside a group is a flag passed
  down while flattening, so it stays proportional to the rows shown and needs no
  model state. A move re-flattens once per event batch, and only when the parent
  is showing its delegates; a flip under a closed tree touches no rows.

## Worktree groups

When the daemon advertises `worktree.groups`, a group's header is a top-level
project row: `chevron | color swatch | label | member count`. The count is
always shown. Clicking the chevron collapses or expands the group and saves
that choice in `gui.json`; clicking the rest of the header selects it and opens
the group editor under the header's left content edge. Enter, blur and a click
outside commit the name; Escape restores the current group name and closes
without sending the draft. A retained empty group can be opened to show
`Nothing in this group.` at the member title column.

The header and every row in its block carry a 2px rail in the group's color.
Members keep the same visual indent they had as ordinary worktrees; the group
adds no depth. The rail is drawn per 32px cell at its far left edge, so adjacent
rows join and the origin gutter stays visible.

During a reorder drag, the middle 25%–75% band of a group header or its empty
row joins an eligible worktree to that group. The header itself remains
draggable among the project's top-level blocks. Other valid drops keep the
2px `line_focus` insertion line at the siblings' visual indent. A join target
is outlined across its row instead of showing an insertion line.

## Sidebar reorder

Rows move among their siblings by drag, or by Move up and Move down. Both need
the daemon's `reorder` feature (see the last bullet).

- **What moves.** A project among projects. A worktree among its project's
  worktrees, or with side worktree grouping on, a grouped worktree among the
  worktrees listed under the same worktree
  ([side worktree grouping](#side-worktree-grouping)).
  A top-level session among its worktree's sessions (its tabs),
  carrying its whole delegate subtree. A delegate among its siblings with the
  same parent, carrying its subtree.
- **What does not.** Moves never change structure: no worktree to another
  project, no grouped worktree to the top level or to another origin's group,
  no session to another worktree or parent, no top-level session
  becomes a delegate or the reverse. Sessions that sit directly under a project
  or under `Other Sessions` cannot be moved, and neither can a delegate listed
  under another worktree: it has no stored order among the rows it is shown
  with. The `Other Sessions` row, its
  directory rows and the `Idle Agents` row cannot be moved either. Every session
  row still opens the row menu on right-click, for **Remove…**; Move up and Move
  down are disabled there.
- **The order is the daemon's.** A row nobody moved keeps creation order; a new
  row goes last. The app sends `move_project`, `move_worktree` or
  `move_session`: the moved row, a sibling anchor, and before or after. It
  shows the new order when the daemon's event arrives; there is no local guess
  to undo. A refused move reports on the page like any failed action
  ([feedback](feedback.md)).
- **Only with the `reorder` feature.** An older daemon offers no dragging and no
  Move up or Move down, and keeps creation order.
- **Idle Agents.** The stored order is one order per parent; the busy list and
  the `Idle Agents` group each show it filtered. A row can be dropped only among
  the siblings it is shown with: an active delegate among active ones, an idle
  member among the members of the same group. Nothing is dropped into or out of
  the group, and the group row is never a target. A collapsed subtree moves as
  one row.
- **The drag.** Press and move more than 2px (GPUI's drag threshold) to start.
  A click without movement still selects the row. A compact copy of the row (its
  icon and title) follows the pointer 1:1. A 2px `line_focus` insertion line,
  indented to the siblings' depth, marks the drop slot. It is shown only where a
  drop would be accepted: never across partitions or parents, and never where
  the drop would change nothing. Releasing over a slot sends the move anchored
  on the visible neighbour: before the row below the line, or after the row
  above it, whose subtree the line closes. Releasing elsewhere, or pressing
  Escape, cancels.
- **Auto-scroll.** Within 1.5 rows of the list's top or bottom edge the list
  scrolls while the drag lasts (a 16 ms tick, up to 12px a tick, faster closer
  to the edge). It stops when the
  pointer leaves the edge, the drag ends or Escape cancels. Nothing runs when no
  drag is near an edge (see [motion](motion.md#an-idle-window-draws-nothing)).
- **Targeting.** GPUI's `drag_over` and `on_drop` ask whether a row is hovered,
  and GPUI counts nothing as hovered after a key press until the mouse moves
  (the same reason as the composer's file drop, [chat](chat.md)). The sidebar
  follows the drag with one `on_drag_move` on the list and computes the slot
  from the pointer, the row height and the scroll offset: O(1) per move, no
  per-row hit test. It takes the drop on mouse-up.
- **Keyboard parity.** The row's context menu (right-click on a movable row)
  has Move up and Move down, anchored on the previous or next sibling in the
  same visible group, disabled at the ends. `alt-up` and `alt-down` do the same
  for the selected row. Without the feature the menu does not open and the keys
  do nothing.
- **Cost.** The model keeps projects and worktrees sorted by `(rank or creation
  ms, id)` and sessions by `(tab_order, id)`. A moved row is re-placed among its
  siblings with a binary search and a `Vec` shift when its upsert arrives, with
  no rescan. Finding the slot under the pointer is O(1) arithmetic, then a
  binary search for the moved row's neighbours and at most one walk up the
  ancestry of the row above the slot (an "after" slot also scans back over
  that sibling's visible rows for its depth). It runs only during a drag.

## Other Sessions

Sessions with no project and no worktree (made with `fleet session new --cwd`)
sit under one `Other Sessions` row at the end of the tree, grouped by working
directory.

- **One row per directory** (the session's `cwd`), under the section: chevron,
  `Folder` icon, the path in mono, shortened (`~` for home; `…/<last two>` when
  still longer than 32 characters) with the full path in a tooltip, and the
  count of its open sessions. Directories sort by that label, then by path.
- **Below a directory** its sessions show like a worktree's tabs: in creation
  order, delegates nested, each session's fully idle delegates under its own
  `Idle Agents` row ([idle agents](#sidebar-idle-agents)). Top-level sessions are
  not grouped, as under a worktree.
- **Closed sessions are not members.** A directory goes away with its last open
  session, and the section with its last directory. Reopening one
  (`fleet session reopen`) brings both back.
- **Expansion** works like worktrees (open by default, kept across a re-list,
  matched by path). Selecting the section or a directory shows no page.

## Removing a session

**Remove…** cleans a session out of every list. It is in the session header's
`…` menu, a tab's context menu (after **Close tab**) and every session row's
right-click menu, and always asks first: `Remove session?`, the title, and what
happens.

- It stops the agent and its whole delegate tree (closed delegates included),
  then closes (hides) it. Stopping the tree matters: a closed parent hides its
  delegates from the sidebar, so they must not keep running unseen.
- History is kept. The dialog gives the command that brings it back,
  `fleet session reopen <id>`.
- The app sends one action that waits for the stop before it hides; a failed
  stop leaves the session in place and reports on its page. Last, it removes the
  session's unsent uploads; if only this fails, it says that they stay for a day.
- If the selection was on the session or inside its tree it moves: to the next
  (else previous) tab, else the worktree; to the parent for a delegate; to the
  nearest sibling, else the containing row, under `Other Sessions`.
- The tab's × and **Close tab** keep their behaviour: close only that session,
  without asking.
- Closed delegates leave their parent's lists and counts too: closing the last
  idle delegate removes the `Idle Agents` row.

## Sidebar queued delegates

A delegation the daemon accepted but has not admitted yet (`waiting_on` on its
record: its tree is at `max_tree_concurrency`, or the daemon at
`max_live_sessions`) is shown where its session will be.

- **Without a session** (a new delegate's first run): a row of its own under
  its parent ([`NodeKey::Queued`]), in creation order, after the working
  delegates and before the `Idle Agents` row. The dashed `Queued` glyph,
  labelled with what it waits for, the harness slot left empty (no agent runs
  yet), and the task's description in `fg_secondary`. It has no chevron and
  no delegates. It is selectable like the `Idle Agents` row (keyboard
  navigation does not skip it), and with it selected the detail pane shows
  nothing and the owner's tab stays lit: there is no session to open, message
  or stop yet. Its session row replaces it when it is admitted, in the same
  place; a delegation that stops waiting without a session (stopped while
  queued) just goes.
- **With a session** (a parked delegate whose follow-up or notice turn waits
  for a live session): its own row shows the `Queued` glyph and tooltip
  instead of `Paused` (or an idle "last turn stopped early": the next run is what is
  under way); a session that is working keeps its own state, and one with a
  plan for its person to review keeps `NeedsYou`. Its
  place in the lists follows its session state as before (a parked delegate
  is idle, so it may sit in an `Idle Agents` row).
- **Tallies**: a queued row counts in its parent's delegate count and as one
  busy delegate below it (`Model::below`), so it keeps its parent's branch out
  of an `Idle Agents` row and keeps its tree from auto-collapsing; its end
  without a session is a busy-to-idle transition like any other.
- **Source**: `delegation_upserted` events, and on every connect and re-list
  one `list_queued_delegations` read (only from a daemon that advertises
  `delegation.waiting_on`) that replaces what the model held.
- **No sign of work**: the same event and the same read say that a delegate has
  shown no sign of work for hours (`silent`). Its row gets the warning mark
  ([markers](markers.md#sidebar-row-marks)). A closed session row and a closed
  `Idle Agents` row have it for a delegate inside, from the tallies that also
  carry the background clock (`Model::below`). It goes with the next state of
  the session, with a record without it, and with the session. A new listing
  has only the marks that its read names. The header of the session says it in
  words (`Running · no sign of work for hours`), so the keyboard gets it too.
- **Cost**: the model keeps the waiting delegations by id and, per parent, the
  ones without a session in a sorted list. An event is a hash lookup, a
  binary-search insert or removal and the usual O(depth) ancestor walk;
  flattening reads a parent's list only when the parent is open.

[`NodeKey::Queued`]: ../../crates/fleet-gui/src/model/ids.rs

## Origin gutter

A worktree or session row that another session created shows a far-left mark:
the `Bot` icon at 12px (see [icons](icons.md)), in `fg_tertiary`, or
`fg_quaternary` once the creating session has ended or is not loaded (a closed
session is not running). `ListRow::gutter` overlays
it inside the row fill, outside the row's slots and depth indent, so it never
moves a title.

- **Shown on** a worktree whose creator is recorded, whether or not that session
  still exists, and on a delegate listed under its own worktree (below).
- **Tooltip**, built on hover only: `Created by <parent title> (<harness>) · <time>`
  when the app has the session's row, with the body `Its tab is closed. Click to
  reopen it.` when it is closed. The time is the worktree's creation time on a
  worktree row and the delegate's on a session row. Without a row the title is
  `Created by another session · <time>` with the body `That session is closed
  or not loaded. Click to reopen it.`
- **Click** (mouse down, as the chevron does) selects the parent session, opening
  the rows above it, and stops the row's own click and drag. The keyboard stays
  in the sidebar. A closed or not loaded parent is reopened first and selected
  once the daemon shows it; if the reopen fails, the error shows and nothing is
  selected later.
- **Accessible label and role**: `Created by another session`, a button.
- **Pinned rows** show the pin in this place; see [Pinned section](#pinned-section).
- **Delegates in another worktree.** A delegate whose session works in a
  different worktree or directory from its parent is listed under that place,
  after the place's own sessions, instead of under the parent. It is a visual
  root: its own delegates nest under it, and it auto-collapses like a top-level
  tree. It has no stored order among the rows it sits with, so it cannot be
  dragged or moved.
  It is not a tab: selected, its worktree's tab bar shows that worktree's own
  tabs with none lit, and Close tab (⌘W) leaves it alone
  ([dark](worktree-page/worktree-origin-tabs-dark.png),
  [light](worktree-page/worktree-origin-tabs-light.png)).

Captures, inspected in both appearances, from `headless_origin`:
[off, dark](worktree-page/sidebar-origin-off-dark.png),
[off, light](worktree-page/sidebar-origin-off-light.png),
[nested, dark](worktree-page/sidebar-origin-nested-dark.png),
[nested, light](worktree-page/sidebar-origin-nested-light.png),
[flat, dark](worktree-page/sidebar-origin-flat-dark.png),
[flat, light](worktree-page/sidebar-origin-flat-light.png),
[tooltip, dark](worktree-page/sidebar-origin-tooltip-dark.png),
[tooltip, light](worktree-page/sidebar-origin-tooltip-light.png).

## Pinned section

The row menu of a worktree or session, in either section, has **Pin** or
**Unpin** (lucide `Pin`, `PinOff`). A daemon without the `pins` feature gets
one disabled **Pin** whose tooltip reads `Pinning is not supported by this
daemon.`; nothing retries. A pin is the daemon's: the section changes when
its upsert event arrives.

- **Placement.** Pinned items repeat at the top of the sidebar, followed by a
  hairline divider row (`line_base`, never selected: the arrow keys step
  over it) and then the tree, unchanged. Nothing pinned that the tree lists:
  no section, no divider.
- **Ancestry.** Per project, in project order: the project row, then each
  pinned worktree and each worktree holding a pinned session, in the order
  the tree shows them (groups and side worktrees placed), flat under the
  project. A place that holds pinned sessions (a worktree, a project's own
  sessions, a directory under `Other Sessions`) lists them in tab order, each
  with its own delegates, then one collapsed `Other Sessions` row for its
  unpinned top-level sessions and then its unpinned away delegates. That row
  is the idle-group anatomy without the dot: `chevron | (empty) | (empty) |
  label | count`.
- **Defaults.** Project, directory and no-project rows open; a worktree with
  pinned sessions open; a pinned worktree with none closed (open, it lists its
  sessions as the tree does); `Other Sessions` and `Idle Agents` closed.
  Expansion is kept per copy: closing one never closes the other. Collapse
  All closes the pinned section's rows too; Expand All returns them to these
  defaults.
- **Once only.** A pinned delegate is listed at its place, never again under
  its parent or in its parent's `Idle Agents` there. The section mirrors the
  tree: a closed session, or one whose worktree is gone, is in neither.
- **Selection.** Either copy selects the same page; only the chosen copy is
  lit, also after a rebuild. A collapse in the pinned section that hides the
  selected copy selects the collapsed row, as in the tree. A selected copy
  that is hidden while its node is still in the section (an unpin moves it
  under `Other Sessions`) stays selected, and its pinned rows open. A copy
  whose node left the section (an unpin of it or of its place, a re-list)
  moves the selection to the tree's row and opens what hides it. Either way
  the page stays. A selected copy opens only the section's own rows.
- **Counts.** A pinned row counts the rows the section lists under it, not the
  tree's: a pinned delegate is counted at its place. A pinned `Idle Agents`
  row has no failure tint (its plain idle dot): a failed delegate keeps its
  own red glyph, and the tree's row keeps its tint.
- **Removing from the section.** Remove started from a pinned copy keeps the
  selection in the pinned section: on the next row's copy when the section
  lists it, else on the nearest pinned row above.
- **No moves.** Pinned rows do not drag, are never drop anchors, have no Move
  items and ignore Alt-Up and Alt-Down.
- **Pin gutter.** In the tree, a pinned worktree or session shows `Pin` in
  the origin gutter's place. In the pinned section only pinned sessions do;
  every other row keeps the origin mark as in the tree. When the row also has
  an origin, the pin replaces the `Bot` mark, the tooltip lists both lines
  (`Pinned`; `Created by …`), each led by its icon, and a click still goes to
  the creator.

Captures, inspected in both appearances, from `headless_pins`
(`FLEET_GUI_SHOT_DIR=… cargo run -p fleet-gui --features headless --example
headless_pins`): `pins-sidebar-{wide,narrow}-{dark,light}`,
`pins-tooltip-{worktree,session}-{dark,light}`,
`pins-menu-{copy,tree,unsupported}-{dark,light}`.

## Side worktree grouping

Settings > General > Sidebar > **Worktrees an agent created** (saved in
`gui.json` as `side_worktrees`) chooses how a worktree a session created is
listed. Changing it re-lists the sidebar at once and touches no data.

- **Each on its own** (`off`, the default): every worktree is a row under its
  project, as before grouping existed.
- **Under the worktree that created it** (`nested`): a worktree `B` whose
  creating session worked in `A` sits under `A`; `C`, made by a session working
  in `B`, sits under `B`, one level deeper per link of the chain.
- **Under the first worktree of the chain** (`flat`): `B` and `C` both sit
  directly under `A`, the top-level worktree the chain starts from, one level
  under it at any depth of the chain.
- **The chain** follows the worktree the creator worked in, recorded when the
  worktree was made, so a creator whose tab is closed does not break it.
- **Unresolved chains stay at the top level** in both grouped modes: a link to
  a worktree that is gone, an older worktree whose creator is not loaded or
  has no worktree, a chain into another project, a cycle, or one too deep to
  follow. A worktree whose chain breaks lists its own side worktrees as before.
- **Reorder** stays within a group: a grouped worktree moves only among the
  worktrees listed under the same worktree ([Sidebar reorder](#sidebar-reorder)).
  A top-level worktree's Move up and Move down skip the grouped ones.
- An earlier on/off `group_side_worktrees` in `gui.json` reads as `flat` (on)
  or `off`, until a mode is chosen.

## Sidebar search and filter

While a query or a filter is on (see [search](search.md#sidebar-search)) the
tree shows results:

- **The tree's own state is kept.** A chevron, Left or Right opens and closes
  a result for this result set only (it resets when the query or a filter
  changes); the tree's expansion and group collapse in `gui.json` do not
  change, so clearing the filter shows the tree as it was. A row chosen
  elsewhere (a tab) opens nothing in the results or the tree: under a
  closed result it stays selected with no row. Expand All, Collapse All and
  the idle auto-collapse still act on the tree while filtering; the change
  shows when the filter clears, and the `Idle Agents` row above a selected
  delegate opens then, as in the tree.
- **The selection never moves for a filter.** A selected row the filter
  hides stays selected (its page stays) and is found again when the filter
  clears. A row selected in the results that the restored tree hides (a
  closed project, group or worktree above it) stays selected, with no row,
  until it is gone or closed. A selected pinned copy stands for its node
  while filtering, and a selected pinned `Other Sessions` row stays selected
  with no row; both are selected again when the filter clears.
- **No pinned section** while filtering: pinned rows are listed at their
  place in the results.
- A new query or filter scrolls the list to the top.
- **Results stay current.** Any daemon event while filtering (a new
  session, a state, a title, a pull request) rebuilds the results at the
  next flush, once per batch. A relist (reconnect, event gap) keeps the
  query, the filters and the closed results.
- **Keys.** The tree's keys (`j`, `k`, `h`, `l`, `space`, arrows) belong to
  the tree only, so the search field types them. In the field, `tab` moves
  to the Filter button; there `enter`, `space` or `down` open the menu. In
  the menu, `up` and `down` move over the filters, `enter` opens one and
  moves into its values, where `up`, `down` and `enter` toggle them;
  `escape` goes back to the filters, then closes the menu.

## Sticky parent rows

When the list scrolls, the ancestors of the row at the top stay pinned over
it, outermost first: one per slot from the top, at most four
(`STICKY_ROWS`), and always at least one row fewer than the list holds, so
a short list keeps a row to move in.
An ancestor pins once its own row has scrolled under its slot; the row after
its subtree pushes it up, and it slides under the row above it. Pinned rows
are the same `ListRow`s on an opaque `bg_primary`, with a hairline under the
last; they take the pointer (a click selects the row and scrolls it to just
below its own ancestors), and the rows under them do not. The wheel still
scrolls the list over them, and a drag never drops on them (the rows they
cover are not under the pointer). A row the keyboard
selects under the pinned rows is scrolled out from under them the same way.
It works the same with a filter on. Computed at paint from the scroll offset
and a parent index per row (`model/nav_filter.rs`), so a still list draws
nothing.

## Choosing a session

Choosing a session by a plain click on its sidebar row or its tab, by the
Idle Agents or Subagents row that opens it, or by Enter or space on the
selected session row, gives the keyboard to that session's composer once it is
open, so typing goes straight in. The composer keeps each session's draft and
its caret (see [chat](chat.md#composer)), so switching back resumes where the
user left off.

- **Arrow keys do not choose.** Moving the selection with the keyboard keeps the
  keyboard in the tree; Enter is what takes it into the composer.
- **Nothing is taken** from an open overlay (a dialog or menu holds the
  keyboard), from a session title or worktree label being edited, or from a
  composer that cannot take text (a blocked session shows its reason instead).
  A chevron, the row menu and a drag are not choices and never focus the
  composer. The origin mark is not a choice either: it selects its parent and
  leaves the keyboard in the sidebar. A choice of the session whose title is being edited drops the
  request, so the keyboard stays in the title; a click on its row still moves the
  keyboard to the sidebar, as it does without this change.
- The request is one-shot: the workspace takes it once the change has settled
  and drops it if the selection has moved on, so it never lands on a later
  session.

## Sidebar keyboard

Key context `Sidebar` (`actions.rs`):

| Keys                   | Action                                           |
| ---------------------- | ------------------------------------------------ |
| `down` / `j`, `up` / `k` | next / previous row                            |
| `pagedown`, `pageup`   | move 20 rows                                     |
| `home`, `end`          | first / last row                                 |
| `right` / `l`          | expand, or move into the first child             |
| `left` / `h`           | collapse, or move to the parent                  |
| `enter`, `space`       | toggle the selected container; on a session, focus its composer ([choosing a session](#choosing-a-session)) |
| `alt-up` / `alt-down`  | move the selected row above / below its previous / next sibling (with the reorder feature) |

An `Idle Agents` row is a container like any other: `right` opens it and then
steps into its first member, `left` from a member selects the row, and `left`
on an open row closes it and then selects the session above. Below a member
there is no row: `down`, `right` and `left` walk its delegates like any
session's, and `left` from the first level under a member goes up to the member.

Key context `TextInput typeahead` (the composer input while its `/` list is
open; bindings `views/composer/typeahead.rs`, registered after the input's own
so they win at equal depth, and declining when there is nothing to choose):

| Keys                   | Action                                           |
| ---------------------- | ------------------------------------------------ |
| `down`, `up`           | next / previous row (wraps, `Show all` is a row) |
| `enter`                | accept the highlighted row, or expand `Show all` |
| `tab`                  | accept the highlighted row (never `Show all`)    |
| `escape`               | close for this match (typing reopens it)         |

Key context `QuestionOptions` (a question card's options, `views/question.rs`;
the text field is outside it, so digits typed there are text):

| Keys                   | Action                                           |
| ---------------------- | ------------------------------------------------ |
| `1` - `9`              | pick that option (a single pick moves on)        |
| `down`, `up`           | move between options (wraps; the preview follows)|
| `enter`, `space`       | pick the option moved to                         |

Key context `Transcript` (the transcript, once a press in it has given it the
keyboard, `views/session.rs`; `ctrl` in place of `cmd` off macOS):

| Keys                   | Action                                           |
| ---------------------- | ------------------------------------------------ |
| `cmd-c`                | copy the selected text, as plain text            |
| `cmd-a`                | select the loaded transcript                     |
| `cmd-v`                | paste into the composer                          |
| `escape`               | clear the selection                              |
| printable keys         | move the keyboard to the composer and type there |

On a session page with an [extension panel](chat.md#extension-panel), `ctrl-tab`
and `ctrl-shift-tab` step between **Chat** and the panel. In the panel, `up` and
`down` move between its buttons (they wrap) and `enter` presses one, once, when
the key is released. Printable keys and `cmd-v` go to the composer.

Key context `Dropdown` (a focused dropdown, `ui/dropdown.rs`; the composer's
model and effort chips, the picker's fields): `up` / `down` move the highlight,
`enter` chooses, `escape` closes the menu and gives the keyboard back to where
it was.

Window-level: `cmd-1` focus the sidebar, `cmd-t` the new-session picker for the
selected worktree, `cmd-w` close the active tab, `cmd-l` focus the composer,
`cmd-shift-o` add a project, `cmd-shift-i` import from Canopy, `cmd-shift-p` the Plugins page, `cmd-,` the Settings page (`ctrl-tab` and
`ctrl-shift-tab` then step through its sections), `cmd-r` refresh,
`cmd-shift-t` toggle theme, `cmd-shift-e` and
`cmd-shift-c` expand and collapse all. A chevron click toggles without changing
selection; a double click on a row toggles it.

Keyboard focus never rests on nothing: when what had it leaves the tree (an
overlay closed, the open session's composer went away with its tab) the
workspace gives it to the sidebar (`Window::on_focus_lost`). With no focus GPUI
routes actions and shortcuts from the window root, where the workspace's
handlers are not, so `cmd-t` and anything dispatched by action silently did
nothing. A button never dispatches an action to reach a workspace handler: it
calls the state method the action calls (`AppState::request_new_session`).

The sidebar's **Plugins** and **Settings** rows sit under the tree, outside its
virtualized list, and each is lit while its page shows. The pages cover the detail pane
without changing the tree's selection (opening one closes the other); choosing any node in the tree (even the
one already selected) takes the page away.

Hints for shortcuts follow Canopy: macOS glyphs (`⌘T`), plain trailing text in
`fg_quaternary` on menu and sidebar rows, one filled chip inside a labelled
button. Never "Press ⌘T to …"; put the keys on the control. Fleet shows none yet.

## Tabs

- Tabs are for peer views within one stable context: a worktree's top-level
  sessions, or a session's chat and its
  [extension panel](chat.md#extension-panel). Never decoration or a stand-in for
  primary navigation.
- Tab position stays fixed when selection changes; label weight never changes.
- The selected tab shows the shared 2px accent underline and `fg_primary` ink;
  the others are `fg_secondary` with a `bg_subtle` hover. A hairline separates
  tabs.
- The strip is anchored, 36px, on the page surface. Never floating, translucent
  or capsule-shaped.
- Overflow scrolls horizontally under the pinned `+` button.
- The active tab has a close control; every tab has a right-click menu (rename,
  move left or right, close). Closing hides the session and stops it if live;
  the `+` picker lists closed tabs to reopen. Tabs are not dragged; a
  worktree's top-level sessions are reordered in the sidebar (see
  [Sidebar reorder](#sidebar-reorder)), which moves their tabs too.
- The active tab is the top-level ancestor of the selected session; a subagent
  selection keeps its owner's tab lit.
- Tabs and filters never split one fact: a tab that already narrows by a value
  removes that value's filter.
- One chevron, one meaning per surface: disclosure uses the chevron; navigation
  does not.

## Tooltips

A control gets a tooltip when it is icon-only, or when it is unavailable and
must say why (a disabled dropdown names the reason). A sidebar row's marks
(dirty, ahead and behind, attached, background work, live counts, needs you, the origin mark,
delegates) explain themselves in rich tooltips
([markers](markers.md#sidebar-row-marks)). A visible label is never
repeated in one. Use `Tooltip` (`ui/tooltip.rs`), never a native hover text.
See [overlays](overlays.md#tooltips).

## State changes

- Switching views never blanks the screen: keep the current view until the next
  can render, then swap in one step.
- A mode or error changes the existing surface rather than adding another.
- When a one-time action resolves, replace its control with the outcome.
  Reversible and repeatable controls stay.
- Adding an item never moves the selection.
