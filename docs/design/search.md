# Search and page filters

Back to [DESIGN.md](../../DESIGN.md). Source: Canopy's
`references/canopy/docs/design/search.md`.

## Page filters

A page filter is a quiet capsule dropdown. It shows what it keeps, ends with a
chevron, and has no fill until hovered or open. Use the shared `Dropdown` with
`DropdownStyle::Chip`; keep tabs in the header and put choices in the menu,
never buttons inside a field. Keep up to three filters inline. If a page needs
more, group them behind one Filter dropdown.

When a filter hides every row, keep the filter visible and show an `EmptyState`
in the list: a glyph, one sentence, and one action named for what it clears.

The Interrupted Sessions page is the first user. Its dropdown says **Any
cause**, **Usage limit**, or **Restart**; **Resume all** acts on the rows that
the current cause keeps.

## Search

Follow Canopy's search field: the field owns its query, result count and
Clear action. Search never replaces tabs or puts buttons inside the text.

## Sidebar search

`SearchField` (`ui/search_field.rs`, Canopy's toolbar `SearchField`): 28px,
`radius::ROW`, the field surface and hairline, the focus line while it has
the keyboard, 8px inside the sidebar under the `Projects` header. Placeholder
`Search sessions`. With a query or a filter the end shows `N of M` sessions
(quiet ink), then Clear (with a query), a hairline, and one round Filter
button (`SearchFieldButton`, `ListFilter`). The button is a muted disc at
rest; while filters are on it is filled with the primary ink and carries a
`Count` of how many (its tooltip and label say `Filters: 2 on`).

- **Filter menu.** One `MenuSurface` under the field, one submenu row per
  filter: Project, Status (Running, Idle, Parked, Needs you, Failed,
  Stopped; `Starting` counts as Running), Harness, Model, Pull request,
  Worktree group. Needs you matches approvals and unanswered plans, without
  removing plans from Idle, Parked or Stopped. It shows the project counter
  sum plus any matches outside projects separately (`4 + 1 other`). A blocked
  delegate counts once, not again for its parent's glyph.
  A filter that is on says `N on`. Values are checked rows
  with their session count; a click toggles one and the menu stays open.
  **Clear filters** ends the menu while any filter is on. Values are "any
  of"; filters combine with "and". The keyboard reaches it too: `tab` from
  the field to the button (the focus line), `enter` to open, then the
  shared menu keys (see [interaction](interaction.md#sidebar-search-and-filter)).
  Escape, Clear filters and a click away give the keyboard back where it
  was; the lit value is scrolled into view. The menu closes when the
  keyboard leaves it (`cmd-1`), leaving the keyboard where it went.
  The counts are one pass over the sessions, made when the menu opens and
  after each change, never per frame.
- **Match.** An ordered subsequence of the query's characters, ignoring case
  and spaces; the shortest span wins. A session matches by its title and
  every filter; a project, group, worktree or directory matches by its name
  only while no filter is on (filters are about sessions).
- **Results keep their hierarchy.** A match keeps every ancestor (project,
  group, worktree, parent sessions, `Idle Agents`); siblings that do not
  match are dropped; ancestors are open. A matching container with no
  matching rows under it shows without a chevron.
- **Bold, nothing else.** Matched characters take `typography::MEDIUM` (the
  transcript's bold) through `StyledText` highlights: no underline, no ink
  change, no fill. A project name is already medium, so its match has no
  extra mark.
- **Nothing matches.** The list shows `EmptyState` (`Search`, "No sessions
  match.") with **Clear search and filters**. The field never says it.
- Escape in the field clears the query and keeps the keyboard there.
