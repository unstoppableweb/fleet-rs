# Process and verification

Back to [DESIGN.md](../../DESIGN.md).

## Workflow

For any UI change:

1. Identify the user's task and what must stay visible while they act.
2. Find the closest shipped view and the `ui/` component that already solves part
   of it.
3. Choose semantic roles and shared components before writing local styles. If a
   component is missing capability, extend the component and these docs.
4. Build the smallest complete behavior, including the non-happy states: empty,
   failed, disconnected, ended session, very long titles, thousands of rows.
5. Inspect the rendered result in dark and light.
6. Run the checks below and the performance gate.

## Screenshots

**Agents never open a window** (`AGENTS.md`): do not run the `fleet-gui` binary.
Screenshots come from the headless harness (`fleet_gui::headless`), which runs
the real `Workspace` in GPUI's `HeadlessAppContext` with the platform text
system and a headless GPU renderer, and never touches the window server:

```bash
CARGO_TARGET_DIR=target/agents/gui FLEET_GUI_SHOT_DIR=target/screenshots \
  cargo run --release -p fleet-gui --features headless --example headless_shots
```

It writes `design-{dark,light}-{session,worktree}.png` (a 400-session demo fleet
in a 1360x860 window at 2x, with a failed session and the first worktree
selected; `FLEET_GUI_SHOT_SESSIONS` changes the size) and the session-view set
on an 80-session fleet: `session-`, `approval-`, `picker-`, `remove-worktree-`,
`tab-menu-` in dark and light, and `rename-`, `picker-closed-tabs-`,
`project-page-`, `form-new-worktree-`, `worktree-page-` in dark, and the plugins
& skills panel (`plugins-session-` dark and light, `plugins-unsupported-`,
`plugins-project-`, `plugins-empty-` dark), the plugin manager
(`plugins-manager-` dark and light, `plugins-manager-empty-`, `plugins-add-folder-`,
`plugins-add-git-`, `plugins-add-progress-`, `plugins-add-error-`,
`plugins-clone-running-`, `plugins-marketplace-preview-` dark and light,
`plugins-marketplace-added-`, `plugins-updated-`, `plugins-added-enable-offer-`,
`plugins-remove-` dark and light; `--example headless_plugins` renders the
plugins sets, and checks the click paths on the way), and the composer's `/`
typeahead (`typeahead-open-`, `-filtered-`, `-navigated-`, `-show-all-`,
`-show-all-highlighted-`, `-empty-`, `-discovering-`, `-codex-dollar-`,
`-codex-slash-` in dark and light; `--example headless_typeahead` renders only
these, after driving the keyboard path through the real bindings with
`HeadlessApp::press` and clicking the first picker row at its laid-out bounds.
A missing row fails before dispatching a click; no coordinate sweep may click
the transcript, which correctly takes focus and closes the picker. The macOS
checks in `docs/agents/rust.md` run this focused headless example as well as the unit tests), and attachments (`attachments-drop-target-`,
`-composer-`, `-sent-` in dark and light; `--example headless_attachments`
renders only these, after dropping files through GPUI's file-drop events,
pasting image data and text with `Cmd-V`, a drop after typing, and Backspace
removal, failing the run when any step does not behave). The session header has GUI tests and its own example. The tests
(`views/session_menu_tests.rs`, in `cargo test -p fleet-gui`) run the real
workspace in GPUI's test app (a test platform with a no-op text system, no
window) and click, type and check what is sent, where the keyboard is and when
the menu closes. `--example headless_header` writes
`header-{subagents-open,subagents-closed,menu,menu-keyboard}-{dark,light}.png`,
`header-tip-{park,stop,stop-tree}-{dark,light}.png`, `header-menu-stopped-dark`,
`header-tip-stop-disabled-dark`, `session-failed-{dark,light}`, `header-plain-dark` and
`header-narrow-tip-{park,stop-tree}-{dark,light}.png` (the header block and
its hairline with the Subagents box open and closed, the `…` menu opened by a
click, each lifecycle row's explanation, the menu walked with the arrows, a
stopped session's Resume and dimmed Stop, a session with no delegates, a 520px
window with the explanation under the menu), and
fails the run when the menu's rows, order, ink or availability, or what a row
sends, differ from the header's rules. The sidebar's session rows have their own example: `--example headless_sidebar` writes
`sidebar-{trees-open,tree-collapsed,tree-reopened}-{dark,light}.png` (a worktree with a
six-delegate Claude tree and a two-delegate Codex tree, every harness mark, the
child count, a tree auto-collapsing through the real event path, a tree held open
by its selected delegate, and a collapsed tree opened again), and asserts the
collapse rules on the way. The same example writes
`sidebar-idle-{collapsed,expanded,nested,regrouped,failed}-{dark,light}.png` (a
working session whose delegates are a mix of working, idle, parked and stopped,
one idle with a working delegate of its own: the closed `Idle Agents` row, the
row open with a member selected, a member's delegates listed directly with no
second row inside the group, the row taking in a delegate that finished, and the
row with its red dot after two sessions inside it fail) and asserts the grouping
and the failure count on the way. `sidebar-silent-{open,closed}-{dark,light}.png` and
`sidebar-tip-silent-dark.png` show two delegates with no sign of work, then their mark on the
closed `Idle Agents` row; it asserts which rows have the mark, the closed parent too. It also
writes the row marks' rich tooltips:
`sidebar-tip-rows-dark.png` (every mark at rest),
`sidebar-tip-{changes,conflict}-{dark,light}.png` and
`sidebar-tip-{rebase,ahead,behind,attached,background,live,attention,delegates,background-below,project-totals,project-background,project-attention}-dark.png`;
it sweeps each row with pointer moves, reads which tooltip GPUI built at every
step (`ShownTooltip`, headless builds only), and fails when a mark has no
tooltip, says the wrong thing, answers over less than 16px or overlaps its
neighbour's target, or when clicking a mark does not select its row. Worktree labels have theirs: `--example headless_labels` writes
`label-{page,page-attached,page-plain,page-long,edit,project-page}-{dark,light}.png`
(the label as the title with the branch under it, an attached worktree, the
plain branch title, a label too long for its row, the inline field, the project
page's list; the sidebar rows are in every shot) and drives the pencil, Enter,
Escape, a refusal and clearing through the real state on the way. The Settings page has its own: `--example headless_settings` writes
`settings-{general,daemon,harnesses,plugins,account-proxy}-{dark,light}.png`,
`settings-harnesses-antigravity{,-sign-in}-{dark,light}.png` (the Antigravity
entry's sign-in group, not checked and needed), the
endpoint form (`settings-endpoint-form-*`: filled in dark and light, with
problems, after a pasted key was dropped, refused by the daemon, editing), the
test outcomes (`settings-endpoint-test-{ok,unreachable,unauthorized,not-found,old-proxy}-*`),
the removal (`settings-endpoint-remove-*`, `-removed-`), and the empty, older
daemon and failed-listing states, in a 1360x1400 window so an open profile
shows whole. The Canopy cards come from the same example:
`settings-canopy-{signed-out,signing-in,signed-in,expired,keychain,sign-out-confirm}-{dark,light}.png`
and `settings-canopy-{loading,refreshing,refresh-failed,signed-out-unrevoked,old-daemon}-dark.png`.
On the way it opens the page with a real click on the sidebar row
and with `cmd-,`, steps sections with `ctrl-tab`, adds a profile through the
form, saves and tests it, and removes one through the confirmation, failing
the run when any step does not behave. The question card has its own example: `--example headless_questions` writes
`question-{single,answered,stepper-multi,preview,secret,stepper-last,async}-{dark,light}.png`
(Canopy's planet question in the composer's place, the transcript's record
after answering, five questions mid-stepper with multi-select ticks, a long
described option focused with its preview, a masked secret, the required last
question, an async question above a usable composer) and checks on the way,
through the real key bindings, that key `2` answers, picks and drafts make
one answer per question in order (Back keeps a secret's draft), a required
question cannot be skipped, an async question neither shuts the composer nor
takes the keyboard, and the close button dismisses. The plan card has its own example: `--example headless_plans` writes
`plan-{codex,shown,claude,transcript,parked}-{dark,light}.png` and `plan-{feedback,unloaded}-dark.png`
(a Codex proposal on an idle session with the composer usable and the plan in the
transcript only, the transcript scrolled to it by Show plan, the field filled for keep
planning, the "Proposed plan" row once answered, Claude's `ExitPlanMode` with its plan on the
card, a parked session that keeps a plan with its `NeedsYou` glyph and "needs you" count, a
plan whose row is not loaded shown on the card) and
checks that implement and keep planning (with the field's text) send the offered options,
that Show plan stops the tail-follow at the plan with its row clear of the pinned user
message, and that the parked session counts as
needing the person. A turn that did not complete has its own: `--example headless_turn_end` writes
`turn-end-{limit,failed}-{normal,focus}-{dark,light}.png`,
`turn-end-long-{dark,light}.png` and `turn-end-cleared-dark.png` (a session opened after
its turn stopped early, with the banner, the row where it stopped and the red idle dot, in
the normal view and in Focus Mode; an interrupted turn, an error notice and a long reason;
the flag cleared by a later success), checking the banner, the glyph and its words, and that
a closed banner stays closed. Background work has its own example: `--example headless_background` writes
`background-{closed,open}-{dark,light}.png` (an idle session waiting on tasks, the
drawer closed and open, the sidebar's `Waiting` glyph and the collapsed roll-ups),
`background-none-dark.png` (no drawer when there is none) and
`background-running-dark.png` (a running turn with tasks). The import from Canopy dialog has its own example:
`--example headless_import` writes `import-*.png` (looking, installs, reading, empty, checklist in dark and
light, checklist with sections closed and warnings, importing, results in dark
and light, a failed scan), walks the Try again click path, and prints the
frame time of a 4,096-item checklist (one item ticked per frame; release
build, p95 is about 1.1 ms). Sidebar reordering has its own example:
`--example headless_reorder [-- OUT_DIR]` writes
`reorder-{drag,idle-drag,result}-{dark,light}.png` (a top-level session dragged
between two others with its preview at the pointer and the insertion line, an
idle member dragged inside the `Idle Agents` group, and the tree after the
daemon's move event, the moved session's delegates still under it). It drives a
real drag with dispatched mouse events and fails the run when the target, the
sent move, Escape, a plain click, the busy/idle partition or the feature gate
does not behave. Choosing a session focuses its composer
([interaction](interaction.md#choosing-a-session)): `--example headless_focus`
checks it through clicks and keys, with no screenshots, and prints a pass line.
For another state, build
a `HeadlessApp` yourself (`HeadlessApp::new` takes any `Model`; `select_first`,
`toggle_theme`, `push`, `screenshot`) in a new example: it needs the main thread,
so it is not a `#[test]`. Capture dark and light for every change that touches
appearance, and one each of project, worktree and session selections. Read the
images. Check the sidebar (row height, selected fill, trailing counts), the tab
strip with its accent underline, the quiet header, the activity cards and the
capsule controls against the rules in the topic files.

## Performance

Fleet's mandate is performance at scale, so a UI change is not done until its
frame time is known.

```bash
CARGO_TARGET_DIR=target/agents/gui cargo run --release -p fleet-gui --features headless \
  --example headless_bench [-- SESSIONS FRAMES EVENTS_PER_FRAME]
```

`headless_bench session [ITEMS [FRAMES [APPENDS_PER_SEC]]]` is the transcript
gate: a 10,000-item session tail-following while 50 items per second arrive
and the last row streams text; record its frame mean and p95 too.
`headless_bench session-tables [ITEMS ...]` is the same with replies holding
20-row markdown tables (400 items is 200 tables), the gate for table layout.
`--example headless_markdown` writes the markdown shots
(`markdown-{table,table-wide,audit-text,audit-lists,audit-blocks,audit-tables}-{dark,light}.png`
and `markdown-stream-{header,delimiter,row}-dark.png`): the owner's table, a
table that scrolls, every construct of the GFM audit, and a table arriving.

The default bench renders 600 frames of the 10,000-session demo fleet in the headless window,
applying 33 synthetic events (about 2,000/s) before each, and prints mean/p50/p95
CPU time for the frame (render to paint), the batch apply, and the whole step,
plus RSS. GPU time and presentation are not included, and nothing opens a
window. Compare against the same
command on the previous commit, back to back, on a quiet machine: absolute
numbers move with load. Record before and after in the change. Rules that keep
it cheap:

- No entity per row, no per-row state, no `Vec` per row when a `SmallVec` or an
  iterator will do.
- Components are `RenderOnce` structs built each frame for the visible range
  only. They allocate a handful of small values; they never clone model data.
- Anything animated forces a frame per vsync. Animate one thing, not a list
  ([motion](motion.md)).
- An idle window draws nothing: notify only on a visible change, and text
  that reads the time asks the clock for one wake
  ([motion](motion.md#an-idle-window-draws-nothing)). `headless_idle` checks
  it.

## Verify

- Dark and light, with equal hierarchy and contrast.
- Narrow (the sidebar at its 220px minimum) and wide windows: no clipped labels,
  controls or content; names truncate, identifiers keep their width.
- Keyboard: every sidebar action reachable without the mouse.
- Reduced motion: `FLEET_REDUCE_MOTION=1`.
- Long titles, empty projects, failed sessions, disconnected daemon.

## Commands

```bash
cargo fmt --all --check
cargo clippy -p fleet-gui --all-targets -- -D warnings
cargo clippy -p fleet-gui --all-targets --features headless -- -D warnings
cargo test -p fleet-gui
```

All with `CARGO_TARGET_DIR` set per `docs/agents/rust.md`. Tests in `src/theme`
and `src/ui` pin the token table, the icon manifest, the glyph mapping and the
button geometry; change them with the doc.

## Components as an API

- Components are `RenderOnce` structs with a builder interface. Hosts (views)
  inject state and callbacks; a component never reads the model.
- A view-local wrapper may connect behavior (`tab_bar` maps the model onto
  `Tab`s); it never recreates the visual primitive.
- Prefer composition and slots (`child`, `leading`, `trailing`, `action`) over
  long config structs or boolean combinations.
- Promote a feature-only composition to `ui/` only after it repeats.

`--example headless_worktree_page` captures the new worktree actions/title
header, separate PR facts, long-title and no-PR cases, and application picker
in dark and light. It reads installed icons but uses a fake launcher.

`--example headless_session_auth` writes `session-auth-{native,proxy,endpoint,
switching,busy,refused,older-daemon}-{dark,light}.png`, an unavailable-catalog
state, 520px narrow dark/light views and project/worktree selections. It checks the same-session native/proxy
request, refusal feedback and the absence of catalog reads during rendering.
`session_auth` GUI tests click the real info toggle and native switch, and cover
busy/background refusals, feature gating and compatible profile selection.
