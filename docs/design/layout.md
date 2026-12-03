# Layout and surfaces

Back to [DESIGN.md](../../DESIGN.md). Page header and facts: [pages](pages.md).

## Hierarchy

- Build hierarchy with placement, measure, spacing and type before adding a
  surface or border.
- Equal things look equal: items with one role share one style and alignment
  everywhere.
- Align repeated controls, labels, values and actions to shared edges and
  baselines.
- Reading text gets a comfortable measure; the detail page column is at most
  720px and centered. Evidence (the transcript, diffs) gets the width it needs.

## Spacing

- One spacing owner per group: the parent's `gap`, never competing child
  margins. Do not add `mt_*`/`mb_*` between siblings.
- One component keeps one rhythm: equal inset on every side, one gap value.
- Judge spacing by drawn ink, not layout boxes.
- Within one surface, everything that meets an edge uses one inset.
- Gaps take a role from `ui::space`, not a number:

| Role      | px | Separates                                          |
| --------- | -: | -------------------------------------------------- |
| `TIGHT`   |  4 | a label and its description, an icon and its text  |
| `INLINE`  |  8 | controls in one row                                |
| `ITEM`    | 12 | items in one group, a heading and its box          |
| `GROUP`   | 16 | groups in a card, fields in a form                 |
| `BLOCK`   | 20 | blocks inside a side panel or card body            |
| `SECTION` | 24 | sections of a page                                 |
| `PAGE`    | 32 | major regions of a page, its top and bottom room   |

Other sizes (2, 6, 10, 14, 28 and up) are not layout spacing: move them to the
nearest role, or keep them inside the control component that owns them (a row's
6px inset, a tab's 12px padding).

## Radii

Component-owned and restrained (`theme::radius`):

| Token        | px  | Used by                                               |
| ------------ | --: | ----------------------------------------------------- |
| `radius::SM` |   4 | compact tags                                          |
| `radius::MD` |   8 | controls that are not capsules                        |
| `radius::LG` |  12 | surfaces: facts groups, notices                       |
| `radius::ROW`|  10 | list rows: between a control and a surface            |
| full         | 999 | buttons, badges, counts, dots (capsules)              |

Corners nest: a rounded control inside a rounded surface uses the surface radius
minus its inset, or is a full capsule. A large radius never makes a label more
meaningful.

## Do I need a card or border?

```
Can whitespace, alignment or type express the grouping?
 ├── Yes → no surface
 └── No
      ├── Does a light boundary suffice? → a hairline divider
      └── Does it signal interaction, selection, warning, elevation or an
          independently actionable group?
           ├── Yes → a surface from the shared component
           └── No → rethink the hierarchy, not the border
```

- Never nest cards in cards, or use borders to repair weak hierarchy.
- Never draw a thick rounded bracket border that curls over a row or tab.
- Never combine a full outline and a shadow unless the component owns both.

## Hairlines

A divider or border is one device pixel: `theme::hairline(window)` returns 0.5px
on a Retina display and 1px elsewhere. Use the `Hairline` methods
(`hairline_t`, `hairline_b`, `hairline`) with `border_color`, never `border_1()`.

## Lists and rows

- A sidebar row is `ListRow`: 32px, `radius::ROW`, inset 6px from the list edge,
  6px inner gap, indent 14px per depth. Unselected text is `fg_secondary`, hover
  `bg_subtle`, selected text `fg_primary` on `bg_muted`. The cursor stays an arrow.
- The row grid: chevron slot (16px, always reserved), leading icon or glyph,
  title (flexes, truncates), then quiet trailing items. A row that drops the
  chevron slot starts its title in a different column and reads as another kind
  of row.
- A worktree row is the chevron, the leading glyph (`GitBranch`, or with a pull
  request its state glyph in the same slot, so no column is added), the title
  (flexes, truncates first), the diff stat `+x −y`
  ([markers](markers.md#sidebar-row-marks)), then the other quiet marks. The
  stat never wraps; it is left out when nothing changed.
- A session row adds a second fixed 14px slot, the `HarnessMark`, between the
  state glyph and the title, and a quiet child count at the end (anatomy in
  [DESIGN.md](../../DESIGN.md#fleet-additions)). A tab has the same order:
  glyph, mark, title.
- An `Other Sessions` directory row is the chevron, the `Folder` icon, the
  shortened path in mono (full path in its tooltip) and a quiet count of its
  open sessions ([interaction](interaction.md#other-sessions)).
- The `Idle Agents` row folds a session's fully idle delegates (never inside
  another such row): the session row's chevron and state-dot slots, an empty
  14px where the harness mark would be (so its label lines up with the titles),
  tertiary text, a quiet count. The dot is the failed red when a failed
  session is inside. Rows change sides when state changes; that is the one case of an
  existing row moving ([interaction](interaction.md#sidebar-idle-agents)).
- A list inside a dialog (the plugins & skills panel) reuses `ListRow`. A row
  nothing answers (a read-only fact, an entry of something switched off) is
  `inert(true)`: no hover fill, so it does not look pressable. The 16px box of
  a switchable row is `CheckMark` (the same box `Checkbox` draws), never a
  hand-built square.
- A row of more than one line (a name with facts and notes under it) is
  `ListRow::grows(true)`: at least 32px, growing with its content, 6px above and
  below, the box and the controls on the first line. It needs a list that
  measures its rows (`gpui::list` with a `ListState`), never a `uniform_list`;
  reset the `ListState` only when the rows change shape, since visible rows are
  rebuilt every frame. The import checklist is the one such list.
- A heading between rows is `ListHeader`: 32px, the row's gutter and gap, the
  chevron slot first. Depth 0 is a section (medium, `fg_secondary`) with an
  optional count, disclosure chevron and one trailing control; depth 1 is a
  group inside it (quiet, indented). Clicking the heading, not its trailing
  control, toggles it.
- Show routine values plainly. A badge or pill only for a specific state that
  materially improves scanning ([markers](markers.md)).
- Adding an item never reorders existing ones; a new row joins in its natural
  place.
- When space runs out, the least important text gives way first: names
  truncate; identifiers, numbers and times keep full width.

## Managed lists

A list of things the user keeps and acts on (the plugin catalog, the endpoint
profiles), not data with
a value, is an `EntryList` (`ui/entry.rs`): `FactsSection`'s heading and
surface (hairline, `radius::LG`, `bg_primary`), entries divided by hairlines.
An entry is as tall as its lines: the title (an identifier, mono, with a quiet
version), one line saying what it is (`fg_secondary`; `summary_mono()` when it is an
address or a path), one quiet line of facts
(`fg_tertiary`, the least important last because it truncates from the end),
then its actions at the entry's end, always visible: `GhostQuiet` buttons, a
destructive one as an icon-only trash, apart from the routine one.

- Only the entry's text toggles its details (a `ChevronRight`/`ChevronDown`
  slot always reserved at its start); pressing an action never opens or
  closes the row. The row highlights on hover (`bg_subtle`).
- Details open in place, indented under the title, as groups with a small
  heading (`entry_group`) of labelled facts (`entry_fact`, `entry_link` when
  the value navigates) and members (`entry_member`: kind, mono name,
  description). A view never lays out its own details grid.
- Adding an entry never reorders the others; at most about 30 members are
  listed in a group, then a line says how many more there are.
- Use `FactsSection` for a fact with a value (label left, value right) and
  `ListRow` for a row of a virtualized or dialog list; an `EntryList` is for a
  handful of things with their own actions.

## Overflow and scroll

- Treat horizontal scrolling as an edge case. The tab strip is the one
  intended exception, and it scrolls under pinned controls, never over them.
- A scrolling page body gets its padding from the scrolled content, so the
  scrollbar sits at the pane's edge.
- Dynamic content reserves its space so it never shifts layout. Reserve only for
  content that will arrive.
