# Pages

Back to [DESIGN.md](../../DESIGN.md). Spacing and surfaces: [layout](layout.md).
Actions: [buttons](buttons.md).

## Page header

Every detail page opens with `PageHeader` (`ui/page_header.rs`), in this order:

1. The worktree page first has a right-aligned actions row: refresh, **Open in**
   (split control), **Remove** (**Detach** when attached), **New session**.
   This deliberate layout differs from the other detail pages: long titles must
   never compete with these actions.
2. The title row: an optional glyph, the title at 20/28 and weight 450
   (truncating), a quiet state (`state()`), and the page's actions at the row's
   end: icon buttons and secondaries first, the one primary last.
3. An optional secondary line (`secondary()`): the identifier a human title
   stands in front of, in mono and `fg_secondary`. A worktree with a label
   shows the label as the title and its branch here; without one the branch is
   the title and there is no secondary line. The branch is the one git last
   reported (during a rebase, when HEAD is detached, the branch being
   rebased), else the one the row records.
4. A short description in `fg_tertiary`. One line.

The worktree rename pencil is immediately after the title, before its state.
The state beside the title (`Ready`, `Running`, `Local`) is quiet text, not a
`Badge`: the title already names the subject, so the state needs no capsule. Never
set a page title with local type styles.

The page sits in a centered column at most 720px wide with 32px (`PAGE`) side
and top gutters, and 24px (`SECTION`) between its sections. The tab bar, when
there is one, sits above the page and is never inside the scrolled column.

## Facts sections

A detail page's sections are `FactsSection`: a text-only heading (`type_s`, 450)
over one bordered group (`radius::LG`, hairline, `bg_primary`). A fact is a row:
its label on the left in `fg_primary`, its value on the right in `fg_secondary`.
Rows are at least 36px and divided by hairlines.

```rust
// Correct
FactsSection::new("Git")
    .fact(Fact::new("Head", sha).mono())
    .fact(Fact::new("Working directory", cwd).mono().stacked())

// Incorrect: a local heading and a hand-built key/value grid
div().child("Details").child(div().flex().child(label).child(value))
```

- `mono()` for an identifier value (id, path, branch, model). Dates, counts and
  words stay in Inter.
- `stacked()` puts the label above the value, for long paths and ids that need
  the width.
- `note()` adds one wrapping line under the label in `fg_tertiary`: what a
  control's setting does, when the label alone does not say (a setting source
  and what it loads). The value keeps its own width beside it; with
  `stacked()` too, the value goes below the label and its note (a row of
  choices too wide to sit beside them).
- `Fact::element` takes any element as the value (a `Badge` with its name).
- Group facts by the question they answer (`Repository`, `Git`, `Sessions`,
  `Location`, `Activity`), not by the order the daemon sends them. Collapse a
  family of counters into one sentence (`3 staged, 1 untracked`, or `Clean`)
  when they are usually zero.
- Never write a local section heading.

The worktree Git section includes a mono Base fact: the tracked `base_branch`
with `(tracked)`, or the observed diff base with `(default)`. A long base uses
the stacked fact layout. A Diff base fact names the measured comparison when
it differs from the tracked choice, including a disappeared ref's default
fallback and counts awaiting refresh. Before a base is observed it says so.
Editing uses `fleet wt base` or the base-branch tools; this fact is read-only.
`headless_worktree_page` includes default, tracked stack and disappeared-base
scenes in both appearances.

## Per-node pages

| Node      | Header                                         | Sections                                             |
| --------- | ---------------------------------------------- | ---------------------------------------------------- |
| Project   | `Repo` glyph, name, `Local` or `Remote`, **Plugins** (opens the default plugins & skills of its new sessions), **New worktree** | Worktrees (rows navigate), Existing worktrees (what the user's own repository already has, shown only after **Scan for existing worktrees**: rows with a `CheckMark` to pick, `Attached`/`Missing` badges on rows that cannot be picked, **Attach selected (n)**, **Attach all (n)**, **Scan again**; plus **Open existing worktree…**), Repository, Sessions, Identity |
| Worktree  | `GitBranch` glyph, label (else branch) with the branch under it when there is a label, state, project name, rename (pencil: the title becomes an inline field, Enter saves, Escape cancels; the new title shows once the daemon accepted it, an empty field clears the label), a separate top row with refresh status, **Open in**, **Remove** (**Detach** for an attached worktree), **New session** | Notice if failed or unobserved, Git (led by `Rebasing` with the branch, mono, while a rebase is in progress), Pull request (only when present: linked number, title, state glyph and words, checks, author, updated, linked URL), [Creation Origin](#creation-origin), Sessions, Details (Origin instead of Base ref when attached; Created is in Creation Origin) |
| Session   | `StatusGlyph` (20px, still), title, state, details (info), the `…` actions menu (Edit label, Edit plugins, Park or Resume, Stop, Stop tree, Remove…) | the [chat](chat.md) page: banners and Subagents in the header block above its hairline, then transcript, approval, composer; the facts open from the info button |
| Idle Agents | the idle `StatusGlyph` (20px; failed red when a failure is folded in), `Idle Agents`, `N delegates` (the sidebar row's count), and `Under <parent>: delegates with nothing running in or below them.` | Breakdown (Delegates with how many are nested below them, State `2 idle, 3 parked, 1 failed`, Harness, Model in mono, Last active as a range), then an `Agents` list: every folded session in tree order, indented by depth, each row glyph, harness mark, title and `State · ago`; a click opens the session. The list is a `uniform_list` filling the rest of the pane, so this page does not scroll as a whole. "By parent" is the indent, not a second list. No token or cost totals: sessions do not carry them. |
| Other Sessions, a directory | none: the detail pane stays empty, like a project's group rows | |

## Creation Origin

The worktree page's Creation Origin section (`creation_origin_section`,
`views/detail.rs`) says how the worktree came to be tracked. It sits after Pull
request and before Sessions and Details, and is a `FactsSection`:

- **Created by**: `GUI (as the client reported)`, `CLI (as the client
  reported)`, `Management MCP (as the client reported)`, `Agent
  (fleet_delegate)`, `Fleet daemon`, or `Unknown`. The first three are what the
  connecting program said it was (ARCHITECTURE §6, "Creation provenance"), so
  they say so.
- **How**: `New worktree`, `Attached checkout`, `Imported`, or `Unknown`.
- **Client**: mono, the asking client's name and version (`fleet 0.1.0`), when
  it recorded one.
- **Created**: the UTC time. It moved here from Details.
- **Parent session**, only when a session created the worktree: a link (the
  session's `HarnessMark` and title, in `fg_info`) that selects that session,
  leaving the keyboard where it is. A closed session is reopened first. When
  the app has no row for it (closed and not fetched), the link reads `Closed or
  not loaded` and still reopens it.

A worktree recorded before origins existed shows `Created by: Unknown` and the
time only; against a fleetd that does not record origins (no
`worktree.created_by` feature) it reads `Not recorded by this fleetd`. There is no How, Client or Parent session row, because nothing was
recorded to show.

Headless captures, inspected in both appearances:
[page dark](worktree-page/worktree-origin-dark.png),
[page light](worktree-page/worktree-origin-light.png),
[session gone, dark](worktree-page/worktree-origin-gone-dark.png),
[session gone, light](worktree-page/worktree-origin-gone-light.png),
[unrecorded, dark](worktree-page/worktree-origin-unknown-dark.png),
[unrecorded, light](worktree-page/worktree-origin-unknown-light.png).
`--example headless_origin` regenerates them and the sidebar captures in
[interaction](interaction.md#origin-gutter): `FLEET_GUI_SHOT_DIR=docs/design/worktree-page
cargo run --release -p fleet-gui --features headless --example headless_origin`.

## The Plugins page

Not a tree node: the sidebar's **Plugins** row (fixed under the tree, with the
catalog's size; also `cmd-shift-p`) shows it over the detail pane, and
selecting anything in the tree takes it away. It manages what exists in the
daemon's catalog; which plugin is on for which session or project stays in the
plugins & skills panel ([overlays](overlays.md)).

| Part      | Content |
| --------- | ------- |
| Header    | `Puzzle` glyph, **Plugins**, `n in the catalog`, refresh (icon), **Add marketplace** (`Secondary`, `Repo`), **Add plugin** (`Primary`, `Plus`) |
| Status    | One `Notice` for the one catalog operation: while it runs, its progress line with a spinner at the end; afterwards its outcome (`Positive`, `Neutral` for "up to date", `Destructive` with the daemon's reason), a dismiss `X`, and, when the user came from a project's or session's panel, **Enable for ...** for what was just added |
| Extension approvals | Paged `EntryList`, newest first, including switched-off copies. The heading shows the daemon's session totals. Pending rows show **Pending · on** or **Pending · off**. **Mark seen** changes the new count, not the list. **Remove approval** applies to one project or session. The project tooltip and confirmation count current session copies on and off, with a pending count when any copies are pending. The confirmation says that removal deletes the project's pending copies and keeps the other session approvals. An older daemon shows available rows and a notice instead of counts. The result of an action names the approval, its scope and the UTC time, because it stays when the page closes and can arrive after that. It goes when the person dismisses it, refreshes or starts another approval action. |
| Catalog   | `EntryList` ([layout](layout.md#managed-lists)): per plugin its name (mono), version, one-line description, one quiet line (what it provides, where it is used, where it came from), **Refresh** (folder) or **Update** (repository) and a trash icon; the entry opens in place to Source (kind, path or URL with `@revision#subdirectory`, layouts, added, content id), Provides (skills, commands, agents, MCP servers, hooks) and Used by (rows that navigate to the project or session), then warnings |
| Empty     | `EmptyState` with **Add marketplace** and **Add plugin** (`Secondary`: the header's `Primary` is the one on the view) |

**Older** continues the same snapshot. **Newest** or an edit starts a new list.
An expired cursor loads page one. A refresh after a catalog change keeps the
list and shows a notice if the request fails. A manual refresh clears the list
and closes any **Remove approval** dialog before it requests page one. A refresh
after a catalog change closes that dialog only if the row changes or is absent
from a complete list. Without snapshot support,
the app accepts only a complete first page. Otherwise it asks for a daemon restart.

While an operation runs every action on the page is disabled; the catalog is
the daemon's, so another client's change shows after the refresh icon (or the
next time the page opens).

The state a header already shows is not repeated as a fact (a session's `State`
row would restate the header).

Build-owned catalog entries say `Built-in: updated with fleetd` in their facts.
They keep **Refresh** (re-read this build's payload), and omit **Remove**: the
person turns them off through the session or project plugin selection.

## The Scheduled page

Not a tree node: the sidebar's **Scheduled** row (above Plugins, with how many
messages are still to be sent; shown only while some are) shows it over the
detail pane, like Interrupted Sessions, and selecting anything in the tree
takes it away.

| Part   | Content |
| ------ | ------- |
| Header | `Clock` glyph, **Scheduled Messages**, `n messages`, one sentence on what they are |
| List   | A measured list, soonest due first: per message the session's title, the due time in local time (trailing, quiet), the message's first line (quiet, `2xs`), then **Edit** and **Cancel** (`Secondary`, compact) as on the session's chips |
| Empty  | `EmptyState` with `Clock`: how messages get scheduled (the CLI, an agent's tool) |

What the daemon refuses (a message that was sent or changed meanwhile) is the
page's action error. **Edit** opens a dialog that stays until the daemon has
taken the change: its fields are dim during the wait, and a refusal shows under
**Message** with the text as typed. Only a dialog that was closed during the
wait leaves the refusal to the page.

## The Settings page

Not a tree node either: the sidebar's **Settings** row (under **Plugins**, a
`Settings` gear; also `cmd-,` and the app menu's **Settings…**) shows it
over the detail pane, and selecting anything in the tree takes it away. Its
sections are peer views of one context, so they are the shared `TabBar`
(`ui/tabs.rs`) above the page, never inside the scrolled column; `ctrl-tab` and
`ctrl-shift-tab` step through them. The header is `Settings` with a `Settings`
glyph and one description line that follows the section; only the account proxy
section adds header actions (refresh, **Add profile**).

| Section       | Content |
| ------------- | ------- |
| General       | `Appearance`: **Theme** (`Choice`s: System, Dark, Light) and **Reduce motion** (On/Off `Choice`s); `Sidebar`: **Worktrees an agent created** (stacked `Choice`s: Each on its own, the default; Under the worktree that created it; Under the first worktree of the chain; a `note()` says what they list, and a change re-lists the sidebar at once; see [side worktree grouping](interaction.md#side-worktree-grouping)). `Harness pickers`: **Show developer harnesses**. `Sessions` (stored in the daemon, each shown only by one that has it): **When the daemon restarts** (Resume interrupted sessions / List them for me to resume) and **When a usage limit stops a turn** (Continue when the limit resets / Leave it for me; a `note()` says the continue shows under Scheduled and a message sent first replaces it); `Saving…` while a change is out, the daemon's refusal after. A value fixed by a launch flag or the environment is shown as text with its cause (`On, set by FLEET_REDUCE_MOTION`), not as a control that would lie. A quiet line says where the choices are kept (`$FLEET_HOME/gui.json`) and that flags and the environment win |
| Daemon        | `Status` facts (connection with a `Dot`, version, build, process id, uptime, memory) and **Restart daemon** (the existing confirmation when turns are running); `Files` (data root, socket, `config.toml`, with **Open in editor** through the OS opener, or **Show folder** while it does not exist); `Services` (HTTP MCP). fleetd reports no configuration over the wire, so the page says `config.toml` is the source |
| Account proxy | First the connection card (`model/account_proxy.rs`, `views/settings_proxy.rs`): **Proxy URL** and **Client key (optional)** (a reference, `env:` / `file:` / `keychain:`; a pasted key is dropped at once), one Primary **Connect** (**Save** once connected; `Checking…` while fleetd checks). Connected: `Address`, `Routes` (Claude, Codex), `Version`, `Last checked` and the models grouped by provider, with **Refresh models** and **Disconnect** (the removal confirmation). A failure is one sentence under the field it concerns (URL, key, or under the buttons for a server error), and the typed values and the previous connection stay. A `config.toml` connection is read-only (`Set in config.toml`, **Open config.toml**, **Refresh models**). Then the disclosure **Advanced: other endpoints** (open when generic profiles exist): notices, `Defaults` and the `Profiles` `EntryList` ([layout](layout.md#managed-lists)) of generic profiles: name (mono), wire API, address (mono), one quiet line (last test, default, source), **Test**, and for a stored profile a pencil and a trash; profiles derived from the connection are not listed. An older fleetd (no `account_proxy.connection` feature) gets the previous page unchanged |
| Canopy        | One card per state (`model/canopy.rs`, `views/settings_canopy.rs`). **Signed out:** `Account` with the origin (mono), one note, Primary **Sign in**; when fleetd says `storage_unavailable` the note is a warning that the OS keychain is unavailable or locked, with a Ghost link to the README's **Secure storage and the OS keychain**, and **Sign in** is disabled. **Signing in:** the origin, `Waiting for your browser…` (working), **Copy link** (only while this app holds the consent page) and **Cancel**. **Signed in:** `Account` (`Name`, `Email`, `Organizations`, `Key`, `Canopy` origin), **Refresh** (`Refreshing…`) and **Sign out**, which confirms (`Sign out of Canopy?`, the key is revoked; Destructive **Sign out**). **Expired:** the same facts, the warning `Canopy no longer accepts this sign-in…`, Primary **Sign in again** and **Sign out**. A failure is one Destructive note under the card in fleet's words (never a server body); a sign-out Canopy did not confirm says so; a fleetd without the methods gets `This fleetd is older than the app…; restart it.` Opening the page and **Refresh** ask Canopy (`refresh_canopy_account`); every `catalog_changed{canopy}`, and a re-list, read fleetd's memory (`get_canopy_account`, never the network) whatever page is open, for the account-change toast ([feedback](feedback.md)). Every read and action is numbered and an older answer is dropped. **Usage data** (signed-in and expired cards, only on a fleetd that serves `set_canopy_telemetry`): **Count turns I start**, On/Off `Choice`s, with the note "Canopy gets a one-way hash of each turn you start; no prompt, code, path, project, model or token count." (D5). It fails closed: when an organization prohibits the signal, a policy is unreadable or duplicated, or Canopy could not compute enforcement (`turn_signal_prohibited()`), or the sign-in has expired, the value is the text `Off` (never a control that would lie), with why (`Your organization doesn't allow this`, `fleet can't read your organization's policy, so it stays off`, `Paused until you sign in again`) and the person's own choice (`(your setting: on)`); while another action is out it is text too, and `Saving your choice…` shows. A change's reply is only a note (`Saved your choice: On.`); the cached read that follows sets the card. `--example headless_settings` also writes `settings-canopy-turn-signal-{on,off,prohibited}-{dark,light}.png` and `settings-canopy-turn-signal-unreadable-dark.png`. **Open Canopy web** (Secondary, first in the signed-in card's buttons; hidden when signed out, signing in or expired, and on a fleetd that does not serve `open_canopy_web`) asks fleetd for a single-use signed-in link to `/` and hands it straight to the browser through `opener::open_secret_url`: GPUI's `open_url` on macOS (no process is spawned), and on Linux `xdg-open` with every stream closed (the link is briefly in its argv, as for the CLI). The link is a credential: it is kept in no page state, note, log or clipboard, and its `Debug` is redacted. One request at a time (`Opening…`), numbered like every action, so a stale reply opens nothing, and so does a link that answers after the account changed (signed out, expired, or another `key_id` in the newest read: `The Canopy account changed; try again.`); a refused or failed request is one note (`Couldn't open Canopy web (…).`, never echoing anything that looks like a link), and success says `Opened Canopy web in your browser.` `--example headless_settings` writes `settings-canopy-open-web-{dark,light}.png` and `settings-canopy-open-web-{opening,failed,account-changed}-dark.png` The consent page's address is kept only while the sign-in waits and is never shown or logged. `--example headless_settings` writes `settings-canopy-{signed-out,signing-in,signed-in,expired,keychain,sign-out-confirm}-{dark,light}.png` and `settings-canopy-{loading,refreshing,refresh-failed,signed-out-unrevoked,old-daemon}-dark.png` |
| Harnesses     | An `EntryList` of what fleetd offers: capabilities, models (default marked) and effort levels. Read-only. The open entry marked as the built-in Antigravity preset adds a `Sign-in` group: **Program** (`agy acp`, set by `[antigravity] binary` in `config.toml`; fleetd does not report the path), **Sign-in** (`Needed`, `Signed in`, or `Not checked yet`): the newest sign-in evidence of its sessions, which the model keeps as rows arrive (O(1) each, no scan per render) and carries across re-lists (a listing may add newer evidence, never drop the kept one); a turn counts at its end time (`LastTurn.ended_at`, the same value in a listing and in the row the daemon publishes after each turn): a start refused for want of a sign-in (the reason begins `failed to start: the agent requires authentication`) or a turn refused for one (its message begins `the agent requires authentication`) is `Needed`; a completed turn is `Signed in`; an opened session, an interrupted turn, a limit or another failure shows nothing, and a later row never takes evidence back; a refusal wins a tie. Unless signed in, **Command** is always the fixed `agy acp --login` (mono) with one wrapped line (`entry_fact_wrapped`): `If [antigravity] binary names another program, use its path in place of agy.` No text from a failure reason or message is ever shown; it only sets the state. fleetd runs no sign-in check of its own. When fleetd runs Claude, `Claude setting sources`: one fact per source (**User**, **Project**, **Local**) with On/Off `Choice`s and a `note()` saying what it loads; **In force from** (`Chosen here, stored by fleetd`, `config.toml`, `Default: none`) with **Use config.toml** (**Reset** when config.toml does not set it) while a stored choice exists. Then `InlineNote`s: `Saving…` (working) while a change is out, the refusal, `Project is off: …` when it is, a warning that hooks and allow rules in loaded files can approve tool calls (a default permission mode in them does not apply), and that a change applies to sessions started or resumed after it. An older fleetd (no `claude.setting_sources` feature) gets one note instead of the switches |
| Limits        | The daemon's agent limits (`get_limits`) in four `FactsSection`s: `Delegation`, `Prompts and messages`, `Delegate reports`, `Sessions`. One fact per limit: its label, a `note()` saying what it bounds (and `Applies when fleetd restarts.` for the session caps), and as the value the number in its unit, where it comes from (`Default`, `config.toml`, `Set here`, plus `, 256 until restart` while a stored session cap waits for a restart), a pencil, and **Reset** while a stored value exists. The pencil turns the value into an inline `Field` (300px; Enter or **Save** saves, Escape or **Cancel** cancels) whose description is the range and default and whose error line says, as each key is typed, why the text would be refused (`Use 1 to 1024.`, `Not a whole number.`); **Save** is disabled while it would be. The range is the one fleetd reported (the app has none of its own). What fleetd notes about the values together (a concurrency above a quarter of the live budget) is a `Warning` `InlineNote` under the groups; nothing is refused. One change at a time: `Saving…` (working) while one is out, the refusal in the daemon's words after. Two quiet notes: a stored value wins over `config.toml` and lowering a limit stops nothing running; agents cannot change these. An older fleetd (no `daemon.limits` feature) gets one note instead |
| MCP servers   | Header actions refresh and Primary **Add server**. `Managed`: an `EntryList` of fleet's MCP servers (`model/mcp_servers.rs`, `views/settings_mcp.rs`): name (mono), command or URL (mono), one quiet facts line (transport · auth · what is missing, named as the person wrote it · source), a status badge (`Ready` quiet; `Needs value`, `Needs sign-in`, `Signing in`, `Refresh failing` warning; `Unknown state` neutral for a newer fleetd), **Sign in** / **Sign out** where they apply, a pencil and a trash; a row discloses its transport, values (where each is kept, never the value), auth and source. `From plugins`: read-only rows. The add/edit dialog (`views/mcp_form.rs`) takes name, description, transport (stdio command, arguments, environment; or HTTP URL, headers) and auth (none, bearer, OAuth with scopes, client id, client secret, fixed callback); every secret is a write-only `Value` or a `Reference` (a stored value reads `Stored by fleet: type to replace`, with **Clear**). Removal confirms with where the server is used. Hidden on a fleetd without `mcp_servers.catalog` |
| Plugins       | A link row to the Plugins page with the catalog's size |

The Antigravity preset's **Sign-in** group always shows a `Warning`
`InlineNote` with the native terms, data-use warning and per-account quota note.
The Harnesses list shows an unavailable reason separately from the agent's name.

fleet does not run or supervise a proxy and does not manage its accounts: the
page configures and checks the address a proxy answers on (and lists the models it serves), and shows how
sessions have used it. A test result is one `InlineNote` (what happened, naming
the host), the measured facts, and, for a failure, one next step; the copy is in
`model/endpoint_report.rs` and follows Canopy's account-proxy errors. The
`Sessions` group counts the sessions that recorded the profile and, for the
most recent live ones, sums their routes: requests, answered, refused, key
rejections, the proxy's version and which of its accounts served them.

An unselected detail pane is an `EmptyState`: art, one sentence, what to do.

## Worktree Open in

The Secondary Compact split capsule has a primary **Open in** segment (with the
last-used installed app's native icon and a tooltip naming it) and a chevron
segment that always opens the picker. With no valid remembered choice, the
primary opens the picker too. The pencil belongs to the title, never this row.

The picker uses `MenuSurface` / `MenuItem`, the installed app's own icon and
name, and a check on the remembered choice; **Copy path** is last, below a
hairline. Escape and clicking away close it; arrows and Enter choose a row.
The menu refreshes installation on opening, off the UI thread. A missing app
at launch returns to the picker; an OS launch failure is the worktree's action
notice. A successful launch remembers its stable id in `$FLEET_HOME/gui.json`
through the same serialized writer as General preferences and window state.
No worktree metadata, GitHub requests or polling change.

macOS uses Canopy's bundle candidates and global/user Applications search
order: Finder, VS Code, Cursor, Sublime Text, Xcode, WebStorm, IntelliJ IDEA,
Terminal, iTerm2, cmux, Ghostty, Warp, Alacritty, Kitty, Sourcetree and Fork.
Actual labels preserve Canopy's `kitty` spelling. Icons are extracted from the
installed bundles with `defaults` and `sips`, as in Canopy; absent icons leave
an empty slot. Launch is `/usr/bin/open` with argument vectors at the selected
worktree's directory; Ghostty, Alacritty and kitty receive their directory
arguments. Detection, icon conversion and launch run on the background executor.
Fleet's supported desktop is macOS (ARCHITECTURE §13); other platforms have an
empty application picker with Copy path until desktop support is added.

Provenance: Canopy `apps/desktop-app/src/main/lib/app-detection.ts:30-216`
(candidates), `:312-330` (probe), `:332-372` (icons), `:840-850` (macOS launch),
`apps/desktop-app/src/main/ipc/open-in.ts:106-138` (cwd / launch validation), and
`apps/desktop-app/src/renderer/src/components/worktree/OpenDropdown.tsx:51-85`
(preferences), `:115-224` (split control / menu). Fleet falls back to the menu
when a remembered app is missing, per the owner's request.

Headless captures, inspected in both appearances:
[page dark](worktree-page/worktree-page-dark.png),
[page light](worktree-page/worktree-page-light.png),
[menu dark](worktree-page/worktree-open-in-dark.png),
[menu light](worktree-page/worktree-open-in-light.png).
The full-size and long-title/no-PR cases are regenerated by
`--example headless_worktree_page` with `FLEET_GUI_SHOT_DIR` set.

The worktree-specific headless run covers the page, picker, long title and no
PR in both themes, with a fake launcher. Six GPUI workspace interaction tests
cover the real action order and title/pencil geometry, conditional PR section,
keyboard choice, persistence/reload, missing-app fallback, launch refusal and
menu dismissal. Target discovery and shell-free launch arguments have pure
unit tests; window preference round-trips also retain the last app.

`headless_idle` drew zero extra frames, state notifications or requests across
150 simulated seconds per worktree lifecycle state (and the fleet, session,
setup-off-page, row-error and idle-agents scenes). Daemon settings drew only
its three owed clock frames. A back-to-back 10,000-session / 600-frame bench
against the starting commit `7227619` measured frame mean/p95 **1.46/2.40 ms
before, 1.46/2.38 ms after**; RSS **65.2/65.3 MiB**. These are CPU render-to-paint
measurements on a shared host, not GPU or presentation timings.

The broader `headless_shots` captures also cover project and session headers.
Its typeahead scenario clicks the actual laid-out picker row and refuses a
missing row before sending a click (see [process](process.md)); transcript
clicks intentionally take focus and close the picker.

Local verification used `CARGO_TARGET_DIR=target/agents/worktree-page`: fleetd
build, formatting and both workspace/headless-GUI clippy checks passed.
`cargo test --workspace --no-fail-fast` recorded **3,603 passed, 1 failed,
47 ignored** (132 result lines; GUI **800 passed**). The broker timing test
`an_unanswered_async_question_does_not_make_a_running_tab_count_as_stuck`
observed Running instead of Idle under the parallel run; its isolated rerun
passed (**1/0**, 7.36s). No broker code or timeout was changed. The final
worktree interaction run includes the additional dismissal test (**6/0**,
801 GUI tests compiled). CI must be green before merging.

Review run 1 scored **7/10**. Its picker-selection race is corrected by keeping
an application id or `CopyPath` as the highlighted action, including in pointer
callbacks, rather than resolving an old row index against a refreshed catalog.
The delayed-discovery regression reproduced an unintended app launch before the
fix and passes after it. The missing-app test now asserts the picker immediately
after the asynchronous launch refusal, without a synchronous call masking it.
The updated full GUI suite passes **802/0**.
