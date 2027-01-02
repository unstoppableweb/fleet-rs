# Overlays: menus, popovers and dialogs

Back to [DESIGN.md](../../DESIGN.md). Adopted from Canopy's
`references/canopy/docs/design/overlays.md`, trimmed to what fleet has.
Components: `ui/overlay.rs` (`MenuSurface`, `MenuItem`, `Dialog`), `ui/form.rs`
(`Field`, `Checkbox`, `Choice`), `ui/dropdown.rs` (`Dropdown`), `ui/tooltip.rs`
(`Tooltip`); entities in `views/{overlay,new_session,add_project}.rs`; placement in
`views/workspace.rs`.

```
What opens?
 ├── A list of actions (tab right-click) → MenuSurface + MenuItem, at the pointer
 ├── A small form off a control (the tab bar's +) → MenuSurface, under the control
 └── A task the user completes or cancels, or a confirmation → Dialog, centred
```

- A view never positions an overlay. It sets `AppState::overlay` to an
  `OverlayRequest`; the workspace builds the entity, places it, draws the
  click-away layer (a scrim behind a dialog), focuses it and drops it when it
  emits `DismissEvent`.
- Escape and a click outside dismiss. Escape inside a field belongs to the field
  (it cancels the overlay too). In the group editor, Escape restores the
  current group name and closes without sending the draft; Enter and blur commit
  the name, and clicking outside commits before closing. In a row menu, Escape
  closes an open group submenu first; the next Escape closes the menu.
- Overlays float, so unlike in-flow surfaces they carry a shadow
  (`shadow_lg`): the one place fleet draws one.
- A menu row is 28px: a leading icon in `fg_tertiary`, the label, a quiet hint
  or a check. A removal row is `fg_destructive` and sits in its own group
  under a hairline. A disabled row dims, icon included, and ignores clicks.
- An action menu opened from a button (the session menu) takes the keyboard
  like a dropdown's: Up and Down move over the rows that can be chosen, from no
  highlight to the first or last and stopping at the ends; Enter chooses
  (`ui::menu_step`, bound in the `Menu` key context). The pointer moves the
  same highlight (`MenuItem::host_highlight`), so one row is lit at a time.
  On closing it hands the keyboard back where it was (an overlay a row opens
  gives it back when that closes), and it closes itself when the keyboard
  leaves it, the window loses the user's attention (the keyboard is then
  back where it was on return) or the page it acts on goes away. Context menus
  (tab, row, projects) close with Escape and have no arrows yet.
- The picker's choices (`Choice`) are neutral capsules: the selected one is
  `bg_muted` with primary ink, never the accent. The accent is the one
  `Primary` button of the surface.
- On a Gemini route, the picker scrolls its choices and account-risk notice
  when space is short. **Start session** stays visible below them.
- `Dialog` actions: Cancel first, the completing action last; a removal that
  loses something is `Destructive`, and stays disabled until its force option
  is ticked when the worktree has changes or live sessions.
- Fields use `Field` (`bg_primary`, hairline, `radius::MD`; the focus line when
  focused) with its label above and its description below. A field checked as it
  is typed passes `Field::error`: the reason replaces the description in
  `fg_destructive` and the box's line is `line_destructive` (Settings > Limits).
- A submenu row has a trailing `ChevronRight`. Hover or click opens its
  `MenuSurface` on the deferred overlay layer, so the side panel is not clipped
  by the menu or the sidebar. Its non-interactive section headings use
  `menu_label`; selecting an action dismisses both surfaces. Row menus,
  submenus and the group editor stay within an 8px vertical viewport margin.
  The group submenu's destination rows scroll within the remaining height,
  leaving **New group** visible after the list.
- The group configure popover reads its color and empty-group setting from the
  model each render. The Group name field is limited to 80 characters and is
  committed on Enter, blur or click-away; Escape restores the current model
  label and closes without sending the draft. A color swatch uses the theme's
  group color and its palette name for its tooltip and accessible label.
  **Ungroup** is a secondary action because the worktrees remain in the project.

## What exists

| Surface                   | Opens from                                   |
| ------------------------- | -------------------------------------------- |
| New-session picker        | the tab bar's `+`, `Cmd-T`, a worktree page's "New session": harness, model, optional ACP second model and thinking effort (dropdowns), permissions, an inline Google account-risk warning on a Gemini route, closed tabs to reopen |
| Tab menu                  | right-click a tab: Rename, Move left, Move right, Close tab |
| Worktree row menu         | right-click a worktree: Move up, Move down, then **Add to new group**, **Add to group ›**, or **Group ›** when the daemon supports groups; a grouped worktree's submenu has its group name, Edit group…, Collapse/Expand group, Remove from group, other group destinations under **Move to**, and New group |
| Group submenu             | click or hover **Group ›** or **Add to group ›**: a `MenuSurface` beside the row menu, flipped to the other side when space requires it; destination rows show an 8px dot in the group's theme color and scroll so **New group** stays visible |
| Group configure popover   | clicking a group header or a row menu's **Edit group…**: a 256px `MenuSurface` under the header's left content edge or at the row menu's clamped position, with Group name, seven color swatches, **Remove group when empty**, and **Ungroup** |
| Session menu              | a session header's `…`: Edit label, Edit plugins, Park (Resume when stopped), Stop, Stop tree (with delegates); a `MenuSurface` under the button at its right edge, the row explanations beside it (see [chat](chat.md#header-actions)) |
| Open in menu              | the worktree header split control: installed applications with native icons and a remembered-choice check; Copy path below a hairline. Keyboard, dismissal and focus follow the session menu; long application lists scroll inside the available height |
| Remove-worktree dialog    | a worktree page's "Remove"                   |
| Dismiss-plan dialog       | a stopped session’s plan card, or its menu if the proposal cannot load: Cancel and `Primary` Dismiss plan. A change of session, request or state cancels it. |
| Remove-project dialog     | a failed project page's "Remove" (a `Destructive` confirmation: fleet stops tracking it, the repository is not changed) |
| Detach-worktree dialog    | an attached worktree page's "Detach" (a `Primary` action: nothing on disk is lost; stopping live sessions needs the tick) |
| Open-existing-worktree form | a project page's "Open existing worktree…" (a path field) |
| New-worktree form         | a project page's "New worktree"              |
| Add-project dialog        | a project page's "Add project", `Cmd-Shift-O`, the sidebar "+" menu, the empty detail pane: one field for a path or a git URL, a "Browse…" button for the platform's folder chooser |
| Filter menu               | the sidebar search field's Filter button: a 224px `MenuSurface` under the field, one submenu row per filter, values beside it (see [search](search.md#sidebar-search)) |
| Projects menu             | the sidebar header's `+` (icon-only `Ghost`, tooltip): **Add project…** (`Plus`, `⌘⇧O`) and **Import from Canopy…** (`Folder`, `⌘⇧I`), a `MenuSurface` under the header at the sidebar's right edge. Both stay reachable however many projects exist; the app menu lists them too |
| Restart-daemon confirmation | the stale-daemon notice's **Restart daemon**, only while a session is mid-turn (running or awaiting approval): a `Dialog` with Cancel and a `Primary` **Restart daemon**; it says turns are cut off, resumable sessions are parked, the rest stopped. With no turn in flight the restart is not asked about |
| Endpoint form             | the account proxy section's **Add profile** and a stored profile's pencil: API, name, address, route, authentication and key reference, model map; **Save and test** and **Save** (see [Endpoint form](#endpoint-form)) |
| Remove-endpoint dialog    | a stored profile's trash (a `Destructive` confirmation; names how many sessions used it) |
| Import from Canopy dialog | the empty detail pane's "Import from Canopy…", the app menu's "Import from Canopy…" |
| Plugins & skills panel    | a session menu's **Edit plugins** (that session's selection); a project page's "Plugins" (the default for its new sessions) |
| Add-plugin form           | the Plugins page's **Add plugin**, and the panel's empty state |
| Add-marketplace form      | the Plugins page's **Add marketplace**, and the panel's empty state |
| Remove-plugin dialog      | a catalog entry's trash button (names who uses it; when the plugin has saved lists, their number and a tick to delete them) |
| Typeahead (`/`, `$`)      | typing a trigger in the composer: the session's skills and commands (see [Typeahead](#typeahead)) |

## Dropdown

A `Dropdown` replaces a text field wherever the valid answers are known (the
model of a session, its thinking effort). It is an entity: the owner passes the
options and the value through setters and hears `DropdownEvent::Changed`; the
dropdown never changes its own value, so the owner stays the source of truth.

```
Where does it sit?
 ├── In a form or a menu, full width → DropdownStyle::Field (28px, the field surface)
 └── In a toolbar or the composer footer → DropdownStyle::Chip (24px capsule)
Which way does the menu open? Below, unless the control is at the bottom of
the window (the composer), then Above.
```

- The trigger shows the current choice and a chevron. The menu is the shared
  `MenuSurface` with `MenuItem` rows: a check on the current one, quiet hint
  text at the end of a row (an id when the label is a name, what "Default"
  stands for), the longer description in a tooltip. It is drawn on a deferred
  layer, so the surface it sits in does not clip it.
- A first "Default" row is "no choice"; a custom-entry field under the rows is
  how an id nobody listed gets in (Enter chooses it). Both are options of the
  component, not of the call site.
- A dropdown whose choices belong to one harness names it (`set_header`): the
  harness's mark leads the trigger, and the menu opens on a `[mark] [name]` row
  (`Claude`, `Codex`) above the rows. The header is no choice: the keyboard never
  lands on it and a click on it does nothing.
- Up and Down move, Enter chooses, Escape closes the menu and stops there (an
  open dialog under it stays), a click anywhere else closes it. A menu never
  opens while its dropdown is disabled.
- **The keyboard comes back.** Opening a menu takes the keyboard; the dropdown
  remembers where it was (the composer's input, the picker) and hands it back
  when a row is chosen or the menu is closed, so typing goes on where it was and
  Enter does not reopen the menu. Escape works wherever the dropdown sits, not
  only inside a dialog (the `Dropdown` key context binds it). A menu closes with
  the keyboard leaving its dropdown (`cmd-1`, `cmd-t`, another surface opening),
  so a menu never floats over something else.
- **A control that cannot be used is disabled with the reason as its
  tooltip**, never just grey: "Claude has no thinking-effort setting", "Haiku
  has no thinking-effort setting", "This session has ended", "This fleetd
  cannot change a session's model or effort; update it". The reason is a
  fact from the daemon's capabilities, so it names the harness or model.
- Menus that change a live session say when the change lands: a quiet last
  line, "Takes effect with the next message" (a running turn is never touched).

## Tooltips

`ui/tooltip.rs`. Adopted from Canopy (`references/canopy/docs/design/
interaction.md`, "Tooltips"): a tooltip explains an icon-only control, or says
why a control is unavailable; it never repeats a visible label. One line of
`text-xs` primary ink on the fourth raised surface with a hairline and the
overlay shadow, at most 280px wide. GPUI's own `.tooltip(...)` shows it after
the pointer rests; build it with `Tooltip::text(...)`.

A **rich tooltip** (`Tooltip::rich(title, body)`) says what an action with
consequences will actually do: a short title that names the effect, not the
label (`End this agent` for Stop), at weight 450, over two or three plain
sentences in `fg_secondary`, in a fixed 300px column (`RICH_WIDTH`) with 12px
sides. Facts in it come from the daemon's behavior, never a guess.

A rich tooltip also explains a mark with no word of its own, on the sidebar's
rows: the title names the mark (`Uncommitted changes`), the body gives its
numbers and says what they mean. A line of counts may open the body on its own
line (`2 staged · 3 unstaged · 1 untracked`). The marks and their copy are in
[markers](markers.md#sidebar-row-marks).

A pull request's glyph is the one mark whose words are not built on hover. Its
title (the PR's own title and number) and body are cached in the model when the
PR arrives and handed to the same rich surface (`Tooltip::titled`), so hovering
only draws it.

GPUI draws a tooltip at the pointer, which in a menu would cover the rows
below. A menu row's explanation is therefore drawn beside the menu instead:
the same surface as a `TooltipCard`, in `MenuSurface::aside`, off the menu's
left edge and level with the row, for the lit row: the card and the
highlight are one state, so they always match. The pointer can light a
disabled row (its card shows, its fill does not); the keyboard skips it. The
card shows at once (the pointer is already on the row) and never covers the
menu. Where the window has no room on the left it goes to the right, then
under the menu (against its right edge) when the window is tall enough, then
over it (`AsideSide::fit`, which budgets `RICH_MAX_HEIGHT`), so a narrow or
short window does not cut it off.

The plugins & skills panel is a `Dialog` (540px) over a scrolling list of
`ListRow`s: a plugin row is a disclosure chevron, a `CheckMark`, the plugin's
name (mono), its description and a summary (`2 of 3 skills`); expanded, its
skills, commands and agents follow one level in, each with its own `CheckMark`
(dimmed and inert while the plugin is off), and its MCP servers as read-only
`inert` rows. A click flips one entry and is sent as a one-entry patch; nothing
reaches a running agent before its next turn, so a session's panel shows an
`Attention` `Notice` ("Applies at the next turn") while the daemon says the
harness is behind, and another when the harness cannot load plugins at all.
There is no Save: the dialog's completing action is **Done**, preceded by
**Manage plugins** (`Secondary`, `Puzzle`), which leaves for the Plugins page
([pages](pages.md#the-plugins-page)) and remembers which project or session it
came from, so what the user adds there can be switched on in one click. An
empty catalog offers **Add marketplace** and **Add plugin** in place of the CLI
hint it used to carry.

### Endpoint form

One `Dialog` (560px). Top to bottom: **API** (`Choice`s: Anthropic for Claude,
OpenAI Responses for Codex, OpenAI Chat, Gemini), **Name**, **Address**, **Route**
(`Through fleetd`, `Direct`, with one line saying what each means),
**Authentication** (`Bearer token`, `API key`, `No key`), **Key reference** (only
with a key), and the **Model map** (rows of `from` is sent as `to`, **Add
mapping**). Footer: Cancel, **Save and test** (`Secondary`), **Save**
(`Primary`; **Save changes** when editing), both off until the form has changed
and nothing is wrong.

- Problems are said under the field they belong to, in words, as soon as the
  field has been edited (and for every field after a save is tried): the
  address rules mirror the daemon's (scheme, a host, no credentials, query or
  fragment, a valid port, plain http only to this machine on either route). A
  suggestion that does not block (an Anthropic address ending in `/v1`, an
  OpenAI one that does not) is a `Warning` `InlineNote` under the address.
- **Deliberate deviation from a password field.** A profile never holds a key:
  it holds a *reference* (`env:NAME`, `file:PATH`, `keychain:SERVICE/ACCOUNT`)
  that names where fleetd reads one, so the field shows it (it is not secret and
  `fleet endpoint list` prints it). The risk is a key pasted into it: such input
  is refused, dropped from the form at once and cleared from the field, with an
  `InlineNote` saying why. The form never prints, logs or sends it, and a
  submitted form keeps no credential (`model/endpoint_form.rs`).
- A refusal from the daemon stays in the dialog as a `Destructive` `Notice` with
  its reason and the fields as typed; a save closes it and the page shows the
  outcome. **Save and test** tests the saved profile as soon as it lands.
- A profile declared in `config.toml` is read-only: it has **Test** and no
  pencil or trash, and its details say where to change it.

### Source forms

**Add plugin** and **Add marketplace** are one `Dialog` (520px) with a
`Choice` pair, **Folder** and **Git repository**. The subtitle ends with the
sentence that the CLI and MCP also show (`fleet_core::plugins::ADD_NOTICE`):
plugins can run programs with the person's rights. It is plain text, for every
plugin, with no extra press.

- Folder: a mono `Field` and **Browse…** (`Secondary`, `Folder`), which opens
  the platform's folder dialog through `picker::FolderPicker` (a stub in the
  headless harness and tests). A leading `~/` expands; a relative path is
  refused in the field's words before anything is sent.
- Git repository: the URL, an optional revision (branch or tag) and an
  optional subdirectory. Credentials are never echoed (the status line and the
  notices show the URL without scheme or userinfo).
- Footer: Cancel first, then the `Primary`: **Add plugin**, or **Read
  marketplace** for a marketplace. Reading shows a spinner and the operation's
  words ("Cloning the marketplace" and the source) in the dialog; closing the
  dialog does not stop the daemon, and the Plugins page keeps the status.
- A failure stays in the dialog as a `Destructive` `Notice` with the daemon's
  reason, the fields intact, and is not repeated on the page behind it.
- A marketplace then shows a tick list (`ListRow` with `CheckMark`, everything
  ticked): name (mono), description, and what adding it does (`New`,
  `Already added`, `Replaces`), **Select all** / **Select none**
  (`GhostQuiet`), an `Attention` `Notice` for directories that are not plugins,
  and the footer becomes Cancel, **Back**, **Add n plugins**.

The remove dialog is a `Destructive` confirmation: it says the plugin leaves
the catalog and every selection, and, when the daemon knows, an `Attention`
`Notice` names how many projects (by name) and sessions (and how many are
live) have it on.

The import from Canopy dialog is a `Dialog` (680px) whose body changes with the
phase of the flow (`model::import::ImportFlow`; the view only draws it):

- **Looking, reading**: one `InlineNote` with the `Working` tone and a fixed
  reserved box, so the dialog does not jump when the answer arrives.
- **Installs**: one `ListRow` (`grows`) per Canopy data folder (label, root in
  mono, what it holds, its notes); an `EmptyState` when none is found; both
  end with a `Field` ("Look in another folder"), **Browse…** (`Secondary`, `Folder`, the
  platform's folder dialog through `picker::FolderPicker`, which fills the
  field and looks there) and **Look here**. A leading `~` is the home folder;
  a path that is not full is refused under the field in words, before anything
  is sent. A lookup in that folder that fails keeps the list of what was found
  and shows the daemon's reason there, under the field, as a `Destructive`
  `InlineNote`; the bad folder is forgotten, so nothing repeats it.
- **Checklist**: the scan's problems as `InlineNote`s, then one measured `list`
  of `ListHeader`s (section with count, chevron, "n of m selected" and a
  `GhostQuiet` **Select all** / **Select none**; a group under it, quieter) and
  `ListRow`s (`grows`): a `CheckMark`, the name (mono for plugins, skills and
  servers), a state `Badge` (`In fleet` muted, `Conflict` warning,
  `Unavailable` muted), the daemon's facts as quiet mono lines with labels in
  one column, then the item's notes, warnings first. A row that cannot be
  imported is `inert` and its box is dimmed; the rest toggle on click. The
  "Also attach existing worktrees" `Checkbox` shows only while a ticked project
  has worktrees. Under the list, an `Info` `InlineNote` shows `ADD_NOTICE`. Actions: Cancel, Back, and the one `Primary`, **Import n
  items** (disabled at 0).
- **Importing**: "Importing n of m", a `ProgressBar`, the step being worked on,
  and the last few settled rows. The dialog may be closed; the import keeps
  running and reopening the dialog shows it again.
- **Results**: the summary sentence, an `Attention` `Notice` when imported items
  need the user to do something, then one row per item with a `StatusGlyph`
  and the outcome in words (`Needs setup` is a warning `Badge`). Failures come
  first, then items that need setup, then the rest. **Try again** (only while
  something failed) repeats just the failed items, with the `ADD_NOTICE`
  `InlineNote` under the list; **Manage plugins**
  (`Secondary`, `Puzzle`; only when something landed in the plugin catalog)
  closes the dialog and opens the Plugins page, where it is switched on;
  **Done** is the `Primary`. The results stay until **Done**: Escape, a click
  away or leaving for the Plugins page closes the dialog, and reopening it
  shows them again (what failed, what still needs setup), exactly as it does
  for an import that is still running.
- **Failed first lookup or scan**: a `Destructive` `Notice` with the daemon's
  reason; **Retry** is the `Primary`. (A failed lookup in a folder the user
  named is not this screen: see **Installs**.)

Deliberate deviation from the loading sequence in [feedback](feedback.md): the
lookup and the scan show their progress line at once, with no 200 ms delay,
because the user just asked for them and there is no content layout to hold
in the meantime.

## Typeahead

The list that opens over the composer when the user types `/` (or `$` on a
harness that takes it) and offers the session's skills and commands. Look and
behavior are Canopy's composer menu; components `ui/typeahead.rs`
(`TypeaheadPanel`, `TypeaheadRow`, `TypeaheadMore`, `typeahead_note`), model
`model/typeahead/`, view `views/composer/typeahead.rs`.

**Deliberate deviation from "a view never positions an overlay"** (above): the
composer owns this one. Reason: it is a completion of the field, not a surface
the user steps into. It never takes focus (the caret stays in the input the
whole time, so typing, IME and selection are untouched), it is placed against
the composer box rather than the pointer, and while it is open the input's own
arrows, Enter, Tab and Escape are its keys; routing those through a dismissal
contract with the workspace would need a focus handover on every keystroke. It
still obeys the rest of this page: `shadow_lg`, the raised fill, a hairline,
no motion, never inside another surface.

- **Focus.** The list belongs to the focused input: it closes when the input
  loses the keyboard (`cmd-1`, a footer menu or the new-session picker opening)
  and returns with the caret. It never outlives the field being typed in.
- **Placement.** Above the composer, full width, 8px clear of it, drawn after
  everything else (`deferred`) and out of the composer's layout flow, so
  opening it never moves the input or the transcript. At most 288px tall: the
  heading and eight 32px rows; longer lists scroll (`uniform_list`, only the
  visible rows are built).
- **Rows.** `ROW_HEIGHT` (32px), `radius::ROW`: a 14px kind icon in
  `fg_tertiary` (`Puzzle` for a skill, `Terminal` for a command), the name with
  its sigil in mono (`/review`, `$review`: what will be inserted), then the
  description in `fg_tertiary`, truncating first. No source column: a plugin's
  member already reads `plugin:member`. The highlighted row is `bg_muted`; the
  pointer and the arrows share one highlight.
- **Browsing** (just the trigger): everything, alphabetical, under a
  `Skills and commands` heading, uncapped. **Searching** (anything typed): one
  flat ranked list, at most 8 rows and 5 per group, then a `Show all N` row
  that is one more position for the arrows (Enter expands it; Tab never does).
- **Empty states** are one quiet line inside the panel, not an `EmptyState`
  (its art would triple the panel's height for a transient list):
  `Discovering skills and commands…` (the harness has not reported yet, shown
  for at most 15 s, then no list at all; a timer takes it down on time even
  when nothing else repaints), `No matching skills or commands`,
  `This agent has no skills or commands to offer`. With nothing to choose from
  the keys are not the list's: Enter sends and the arrows move the caret.
- **Keys** while open: `down`/`up` move (wrapping), `enter` accepts (or
  expands `Show all`), `tab` accepts (not `Show all`), `escape` closes this
  match (the same text stays closed; typing another character reopens), a
  click accepts. `shift-enter` and `cmd-enter` are not the list's. During an
  IME composition no key is the list's.
- **Accepting** replaces the trigger and what was typed after it (and one
  following space) with the harness's sigil, the name and a space, caret after
  it. A Codex session accepts `/` or `$` and inserts `$name` either way; Claude
  Code and ACP agents accept `/` only.

Lifecycle history uses `TooltipCard::body` for timestamped status transitions:
each change has its full local timestamp and the shared status glyphs. The
history scrolls when taller than 70% of the viewport; no intermediate change is
lost. Creation has the same rich surface with its original full timestamp.
Compaction uses the same history-row component and tooltip surface: full local
timestamp, action and the complete original notice detail (tokens/trigger when
provided), with no banner or separate row styling.

Merged account transitions use that same lifecycle tooltip list: full local
timestamp and the complete proxy move explanation for every account change.
Account and status runs remain separate; both keep all intermediate changes.
