# Buttons and actions

Back to [DESIGN.md](../../DESIGN.md).

## Button

`Button` (`ui/button.rs`) for every action. A capsule. Navigation is a row or a
tab, never a button. A confirmation uses `Dialog` ([overlays](overlays.md)).

Variants (`ButtonVariant`): `Primary`, `Secondary`, `Ghost`, `GhostQuiet`,
`GhostDestructive`, `Destructive`. Nothing else exists; an unlisted variant is a
bug. Canopy also has `outline`, `ghost-overlay`, `ghost-accent`, `warning` and
`link`; fleet adds them with the first caller that needs them.

- `Secondary`: the default. Every routine action. `bg_quaternary` with a
  `line_secondary` hairline; hover blends `bg_subtle` over it.
- `Primary`: the single highest-priority action on the view. Solid `bg_accent`
  with `fg_emphasis`. One per view: two primaries means no hierarchy.
- `Destructive`: solid. Only when something is lost for good.
- `GhostDestructive`: a quiet destructive action beside others, where solid
  would outweigh the primary.
- `Ghost`: toolbar and icon actions on a page surface.
- `GhostQuiet`: actions repeated on every row of a list, or chrome that should
  recede (the status bar's theme switch); a step quieter at rest.

```
Is it the single most important action on the view?
 ├── Yes → Primary
 └── No
      ├── Does it destroy something for good?
      │    ├── It is the confirm action, or stands alone → Destructive
      │    └── It sits beside routine actions → GhostDestructive
      ├── Does it repeat on every row, or is it chrome? → GhostQuiet
      ├── Is it an icon or toolbar action? → Ghost
      └── Default → Secondary
```

Sizes (`ButtonSize`): `Sm` (28px, 14px label), `Md` (32px, default), `Lg`
(36px), `Compact` (28px, 13px label). 36px is the app maximum.

```
Is it a 28px action in a page header, a dense panel or a toolbar? → Compact
Otherwise → Md (Lg only where the surrounding controls are 36px)
```

Rules:

- One button family per surface: buttons on one page, panel or box share one
  size and shape.
- Icon-only: `Button::icon_only`. A circle as wide as it is tall; the glyph is
  centered. It needs a name for tooltips and assistive technology as soon as
  fleet has either; until then choose an unambiguous glyph.
- Disabled: a filled variant takes `bg_disabled`; a ghost keeps no fill and only
  its ink dims, so it never shows a grey disc. It ignores hover and press, shows
  the not-allowed cursor and swallows the click rather than passing it to a
  clickable row behind it. An unavailable action carries the reason as its
  tooltip, including while disabled.
- Selected: a toggle that is on (`Button::selected`) takes the neutral
  selection fill `bg_muted` and `fg_primary` ink, as a selected row does. A
  disabled toggle ignores it.
- Action buttons fit their labels; never stretch them to a field's width.
- The cursor over a button is the arrow. The pointing hand is for links inside
  text.
- Missing capability: add a typed variant to `ButtonVariant` and a test. Names
  describe meaning (`Destructive`), never looks (`Red`).
- A button's only wiring is `on_click`. It dispatches an existing action
  (`NewTab`, `ToggleTheme`) or calls a view method; it never owns state.

## Page actions

Worktree actions use their own top row, right aligned: refresh, **Open in**,
**Remove** (or **Detach**), **New session**. The title and rename pencil follow
on their own line. Other page-level actions sit at the end of the `PageHeader` title row, in this order:

```
[secondary…] [Primary]
```

Keep the row to the primary and the one or two secondaries used on most visits.
Rarer and destructive actions go in a `…` menu (an icon-only `Ghost` with
`Ellipsis`, an accessible label and the tooltip "More actions"), as the
session page does.
Progress, errors and per-row actions stay in the body next to what they act on.
Fleet's page actions: **New session** (`Secondary`, `Compact`, `Plus`) and
**Remove** (`GhostDestructive`, `Trash2`, apart from the routine ones) on a
worktree page; **Add project** and **New worktree** (`Secondary`, `Compact`) on
a project page. A session's header keeps only the Focus Mode toggle (when the
daemon serves it), the details toggle and its `…` menu: Edit label, Edit plugins, **Park** (**Resume** on a stopped session),
**Stop** and **Stop tree** are menu rows ([chat](chat.md#header-actions)). An attached worktree page shows **Detach**
(`Secondary`, `Compact`, no icon) instead of Remove: the checkout is the
user's and is never deleted. "Existing worktrees" starts with one **Scan for
existing worktrees** button (`Secondary`, `Compact`; disabled while the scan
runs, **Scan again** afterwards): nothing is looked up until it is pressed.
Scan results are picked with a `CheckMark` on the row (the row is the click
target, no per-row button); **Attach selected (n)** (disabled at 0), **Attach
all (n)** and **Open existing worktree…** are `Secondary`, `Compact`. The
composer's send button is the session page's one `Primary`, except while a
blocking question card stands in the composer's place: its Next/Submit is
the `Primary` then (the send is disabled). The Plugins page
([pages](pages.md#the-plugins-page)) is the one page with a `Primary` in its
header, **Add plugin**, beside **Add marketplace** (`Secondary`) and a refresh
icon (`Ghost`); a catalog entry's **Update** / **Refresh** is `GhostQuiet`
and its trash is an icon-only `GhostQuiet` (the confirmation carries the
`Destructive`). Every one of them disables while a catalog operation runs.
The empty detail pane offers **Add project** and **Import from Canopy…** (both `Secondary`, `Compact`), and the sidebar header's `+` ([overlays](overlays.md)) always does.

## Not built yet

Keyboard focus rings on most buttons: only a `Button` that gets a handle
(`track_focus`, the extension panel) takes the keyboard, with a 2px `line_focus`
border. Keyboard operation goes through actions and key bindings (`NewTab` is
`cmd-t`). Canopy's focus ring is `line_focus`, 2px, offset 2px; adopt it when
the first form or dialog needs tabbable controls.

`SplitButton` composes two Secondary Compact `Button` segments on one capsule,
with independent hover and click targets and a divider before the chevron.
`Button::leading` and `MenuItem::leading` accept a native application icon for
Open in; this is a product mark, not a state glyph. Missing icons keep the slot
empty rather than inventing one.
