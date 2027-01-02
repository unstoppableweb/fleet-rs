# Chat: the transcript, approvals and the composer

Back to [DESIGN.md](../../DESIGN.md). Look reference: Canopy's clean chat
(`references/canopy/docs/chat-message-bubbles.md`,
`packages/ui-shared/src/components/chat/StepRow.tsx`). Components:
`ui/chat.rs` (`StepRow`, `CodeBlock`, `Bubble`, `ApprovalCard`),
`ui/question.rs` (`QuestionCard`, `QuestionOptionRow`, `QuestionField`),
`ui/text_input` (`TextInput`), views
`views/{session,transcript,composer,question}.rs`.

## The session page

The fixed header sits above the transcript. Below the transcript, session
banners, scheduled messages and notices share a scroll area capped at 144 px.
Taller stacks scroll inside that area. The approval card and background work
drawer sit below it when present, with the composer at the bottom. The
header block is the page header (status glyph, title, state, the details
toggle and the `…` menu), the details when open and the **Subagents** summary row (opens to a list
of children; clicking one navigates). It ends in one full-width `line_base`
hairline, 8px under its last row, whether Subagents is open, closed or absent:
the line is what parts the fixed header from the scrolling history. The old
Session / Location / Activity facts sit behind the header's info button, so
the transcript has the room. The column is 800px, centred;
the transcript list scrolls the full pane width.

### Extension panel

A session with an approved extension panel shows a tab strip under the header
block: **Chat**, then the titles of the extension's tabs. The strip has its own
hairline, so the header block draws none. A session opens on **Chat**. A session
without a panel has no strip.

- The panel takes the place of the transcript. The header, banners, cards and
  composer stay. **Show plan** selects **Chat** first.
- An agent can write the texts. Draw them as plain text inside one framed box
  (`line_base`, `radius::LG`) in the 800px column. Fleet's own words, such as a
  `Notice`, stay outside the box.
- When the person takes the approval back, the strip and the list go at once.
- Empty: an `EmptyState`. Loading without a list: the transcript's loading
  sequence. A failed read: a destructive `Notice` with **Try again** above the
  last list. If the first read fails, show the notice on **Chat**, without a
  checklist tab. If the connection or events are lost, or the approval may have
  changed, hide the old list until a new read confirms it. Keep an open panel
  on its selected tab, with the loading sequence and **Chat** still available.
- **Done** is a compact `Secondary` button inside the list. Use the handle and
  version of the list the person saw. Disable all panel buttons when offline
  and from the click until the next read answers. Never repeat a press.
- The panel and the transcript share one keyboard target, so the keyboard stays
  on the page when one replaces the other. A button that goes away gives it back
  to the list. A button's accessible name adds the item's text: "Done: <text>".
- Show the result in a session `Notice` outside the list, with a dismiss button.
  It stays with the session of the press: another session never shows it, and it
  is there when the person comes back or the app reconnects. Distinguish a
  changed list, a refusal, a failed save and a lost answer. A lost answer can
  mean the change was saved. Read the list again so the person can check it. A
  refusal removes the strip and reads once more, because a change of another
  plugin also refuses a press. Its notice stays on the session page.

### Scheduled messages

In the scroll area, each scheduled message that is pending or being sent has
one `Neutral` `Notice`. Scheduled messages appear in due-time order, soonest
first, above the other notices. The title is **Sends at** and the due time in
local time with its offset, the body
the message's first line (cut at 120 characters, an ellipsis when there is
more), and `trailing` holds **Edit** and **Cancel** (`Secondary`, compact).
**Edit** opens the edit dialog (a time field: a local `HH:MM`, an RFC 3339
time or a duration such as `15m`, the same forms as `fleet session schedule`;
and the message, multi-line), which saves against the revision it opened at
and only what changed. A chip leaves when its message is sent, fails or is
cancelled, by its event; nothing counts down, so nothing animates.

The daemon's own resume after a usage limit stopped a turn (`created_by`
`usage_limit`) is the same chip, titled **Resumes after the usage limit
resets ·** and its time, so it reads as fleet's doing rather than the
person's. Its **Cancel** is the way to keep the session waiting; a message the
person sends first replaces it without asking. On the Scheduled page its line
starts `After a usage limit ·`.

## Background work drawer

While the agent has background work (shell jobs, background subagents) or a
delegate is working, a **work drawer** sits below the banner scroll area and
above the composer (`ui/work_drawer.rs`, built in `SessionView::background`). Closed it is
one 36px line: the `Waiting` glyph (`NeedsYou` when a delegate waits on a
decision), "3 running in the background" (plus "· 1 needs input"), and a
disclosure chevron; clicking anywhere on it opens the list above it. The list is
capped at 268px and scrolls, with group labels (`Needs you`, `Running`) once more
than one group has rows. A row is 32px: kind icon (or a delegate's status glyph),
the name in primary ink (mono for a command), the agent type or delegate state in
tertiary, and the elapsed time (tabular). A delegate row selects that session.
No work, no drawer: there is no empty drawer. Nothing in it animates; the times are
refreshed once a second only while it is open. Canopy's Stop, output view and
Escape-to-close are not built (see ARCHITECTURE section 7).

The page header states it as well: `Idle · 2 background tasks`, with the
`Waiting` glyph, so the answer does not depend on the drawer being in view.

## Rows

User turns are objects you scan for; agent output is document flow; every agent
step is the same quiet row.

| Item                | Treatment                                                              |
| ------------------- | ---------------------------------------------------------------------- |
| User message        | The same cached markdown as assistant text, inside `Bubble`: `bg_tertiary`, `fg_secondary`, `radius::LG`, 14px. Source clamped to 24 lines or 16 KiB with "Show N more lines" |
| Assistant message   | Flat markdown at 14/20, `fg_primary`, no surface                       |
| System message      | An `Info` glyph and secondary text                                     |
| Reasoning           | `StepRow` "Thinking" with its first line (a Codex `**Heading**` without its markers); closed until opened. Without text it is not a disclosure: no chevron, the detail "not shared by the model" (nothing while it is the newest item, which may still stream), and a run of them shows only its first |
| Tool call           | `StepRow`: kind icon, tool name (450), title in mono (commands, paths), a status glyph only when not completed; opens to input and output `CodeBlock`s |
| Question            | The tool call that carried it (Claude `AskUserQuestion`, Codex `request_user_input`): `StepRow` "Question" with the first question as the detail ("+2 more" when several); open, it shows the exact name, the questions and the answer |
| Plan                | `StepRow` "Plan, N of M done", open, one `StatusGlyph` per entry       |
| Proposed plan       | A plan item with its `markdown` (Codex plan mode): `StepRow` "Proposed plan" with the plan's first heading as the detail, open, the plan as markdown under it |
| Subagent items      | Items with a parent indent 18px per level behind a hairline; the parent tool call's disclosure shows or hides them (open by default) |

- `StepRow` is 26px, `type_xs`, a 16px chevron slot that is always reserved
  and always visible on a disclosure, an icon in `fg_tertiary`, the label at 450
  in `fg_secondary`, the detail in `fg_tertiary`.
- A collapsed row is always one line: a tool's detail is the first non-empty
  line of its command (a `<shell> -c "<script>"` wrapper, as Codex reports
  shell calls, is unwrapped first) with whitespace runs collapsed, ellipsized
  to the row's width, and a quiet "+N lines" trailing label counts what was
  left out. The open row shows the full command in a `CodeBlock`. `StepRow`
  also clips to its 26px and cuts any label or detail at a line break, so no
  caller can paint outside the row. Summaries are cached per item revision in
  `views::transcript::Caches`.
- A completed tool call shows no glyph: done is the quiet default. Pending,
  awaiting approval, running, failed and denied use the shared `StatusGlyph`.
  Running is the still green dot, in line with [motion](motion.md).
- A tool row's label is the tool's name; an MCP name `mcp__<server>__<tool>`
  reads `server · tool words` (a `<server>_` prefix on the tool dropped,
  underscores as spaces: `fleet · delegate output`) and the exact name is the
  first line of the open row. The detail is the call's title, or for an MCP
  call without one a summary of its arguments (the most salient string, else
  `key: value`). A detail never repeats the label or the name: until a call's
  input streams in the harness titles it with its bare name, and the row then
  shows the label alone.
- Claude's rate-limit notices are worded by the harness
  (`fleet-harness-claude`, `rate_limit.rs`), so every client shows the same
  plain sentence: "Approaching your weekly usage limit (91% used). Resets in 3
  days" as a warning, "You have reached your …" as an error.
- A usage limit has one banner above the composer, per window (a 5-hour and a
  weekly limit each may have one). More usage replaces its text in place. It
  opens where the window crosses 80, 90, 95 or 99 percent, or is used up (the
  daemon marks those notices `Crossed`), and at a held notice the user has not
  dismissed at that tier. A dismissed banner stays hidden until the window
  reaches a higher tier or resets, also across closing and reopening the
  session. It is taken down when the window resets, and it stays up across turns
  until then. The threshold state is the daemon's (`sessions/usage.rs`), so every
  client and `fleet follow` agree.
- What fleet puts in front of a user message (delegate reports, messages from
  other agents) is not in its bubble: it is one `Info` `InlineNote` above the
  bubble and its "Sent from" line. It folds like the bubble, and the "Show more"
  of the bubble opens both. Its words say where the hidden lines are: "Show 80
  more lines above", or "Show 80 more lines above and 16 here". The
  focus view leaves the note out. The app
  finds these blocks by the marks it shares with the daemon
  (`fleet_core::handoff::split_held`), so older transcripts look the same. A
  marked block is taken out only when another text follows it. So a mark that a
  person types stays in the bubble, with files, too. A report that is a message
  of its own, or that stands in front of files without a text, also stays there.
- User bubbles use the assistant's CommonMark/GFM renderer and bounded document
  cache. Markdown is parsed only when the shown source changes; the preview's
  cut and hidden-line count are cached per item revision. Expanding and folding
  change the source passed to that same renderer. Attachments remain pills below
  the text. This applies to every `Role::User` message, including steers, queued
  and scheduled sends, delegate reports and messages from other agents. A
  `Role::System` message or a notice retains its own presentation.
- CommonMark determines whether paths, globs and pasted text contain markup:
  intraword underscores remain literal; deliberate literal markup can be escaped
  or enclosed in code. Four leading spaces produce indented code; unfenced soft
  line breaks become spaces. `@` mentions and slash commands are ordinary text
  after sending; rendering never executes them or changes the sent content.
- Markdown: bold is weight 450 (the system has no heavier face), inline code is
  mono on `bg_muted`, links are `fg_info` and underlined and clickable: a click
  opens an `http`, `https` or `mailto` address in the default browser
  (`opener.rs`), the pointer is the pointing hand, and a hover shows the address
  in a tooltip. A link to any other destination (a relative path, `file:`,
  `javascript:`) is plain text, not styled as a link, so nothing looks clickable
  that is not,
  fenced code is a `CodeBlock` (mono, `bg_primary`, hairline, `radius::MD`)
  clamped to 40 lines or 16 KiB with a "N more lines" note.
- Markdown tables (GFM) are one `ProseTable` (`ui/prose_table.rs`), set in
  `type_xs` (dense data), on a `radius::MD` box with a hairline in `line_base`.
  The header row is `bg_subtle` at weight 450; body rows and columns are
  separated by hairlines; `:--`, `:-:` and `--:` align a column's text.
  Cells hold inline code, bold, italic, strikethrough, links and a `<br>`.
  A row with too few cells gets empty ones, extra cells are dropped, `\|` is a
  pipe in a cell. Column widths come from the content, estimated once when
  the block is parsed: each column has a preferred width (its widest cell on
  one line) and a floor (its longest word, at most 180px). A table is as wide as
  its content and no wider; when the message column is narrower, columns shrink
  in proportion to their preferred widths, so a long cell wraps and short
  columns stay close to what they need. **Below the sum of the floors the
  table scrolls horizontally inside its own box** (it never widens the message,
  the list or the page, and only sideways wheel input moves it, so the
  transcript still scrolls vertically under the pointer). Wrapping harder
  would break words; scrolling keeps every cell readable. At most 100 body
  rows are drawn, then "N more rows" (the code-block rule: bounded work per
  row). A table copies as TSV (`Table::to_tsv`; see
  [Selecting text](#selecting-text)).
- Streaming: an assistant message that is still arriving re-parses only its
  last top-level block (`transcript::markdown::Document`; the blocks before
  the last one that follows a blank line are kept, checked by hash), and a
  lone line that starts a table (`| a | b |`) already shows as a table with a
  header and no rows, so the message does not flip from a paragraph of pipes
  to a table when the delimiter row arrives. Final text parses as written.
- Other constructs: footnote references read `[1]` in `fg_info` and the
  definitions follow as `[1] text` in secondary ink; raw HTML is shown as a
  code block labelled `html`, never interpreted; an image shows `image: alt`
  (or its address) as a label that links to the address (a click opens it in
  the browser; fleet never fetches it); a bare `http(s)://` address is a link;
  nested lists indent by one step; headings
  five and six are secondary ink. Not built: task-list checkboxes (`[x]` stays
  text), italic (the system has no italic face), GFM alerts, definition lists.
- Tool output beyond the inline preview shows `Output truncated. Full output:
  sha256:...` under the preview.
- Rows allocate nothing that outlives the frame except through the bounded
  caches in `views::transcript::Caches` (256 markdown documents; 256 tool
  previews and 256 user-preview cuts, least recently used). Assistant documents
  update incrementally; user documents parse once per revision and folded or
  expanded variant. The pinned preview keeps one separate clamped document.

## Collapsed turns

The transcript is a sequence of sections, one per top-level user message. A
section is the user's message and the agent's work on it, as in Canopy.

When a section's turn has ended, it folds to what the reader needs:

- **The user message**, as in [Rows](#rows).
- **One summary row** under it. It has a chevron, then one chip per tool family
  the turn used, each an icon, a label and a count, separated by ` · `, for
  example `Read 4 · Bash 3 · Edit 2`. Chips appear in the fixed family order
  Bash, Read, Edit, Glob, Grep, Web, Agent, Todo, Skill, MCP, Tool (Tool is the
  catch-all). The row is flat on the transcript background, with no surface.
  It is a `StepRow` whose `body` slot holds the chips in place of the icon,
  label and detail, so it keeps the step rows' height, chevron slot and hover.
- **The final agent messages.** These are the longest run at the end of the
  section in which each message is separated from the next by at most one tool
  call. Two tool calls in a row end the run. The one tool call inside the run
  is hidden and counted in the row.

Everything else hides behind the row: tool calls, intermediate messages,
thinking, to-do plans and subagent steps.

Clicking the row expands the section in place. The row stays on top with its
counts, and clicking it again collapses the section. The clicked row does not
move, even while the list follows the tail. The expand state belongs to
each section, lives only while the session view is open, and is not saved.

Never hidden, even when collapsed:

- **Failed tool calls.** A failed call stays in view as its own row (and is
  still counted with its family); the summary row shows no separate error tally.
  A failure inside a subagent keeps the call that holds it in view too.
- **System messages and notices**, including the rows a turn that did not
  complete leaves (`turn_end`: failed, interrupted, limit reached) and an
  error notice the harness raised: the reason a section ended is never behind
  its summary row (`transcript/turns.rs`, `Part::Keep`).
- **Anything waiting for the user's approval or answer**, with the steps that
  lead to it.
- **A proposed plan** (a Codex plan-mode proposal, the "Proposed plan" row): it
  is the turn's answer, and the plan card's **Show plan** scrolls to it. A plan
  written as a `<proposed_plan>` block of a message folds like any message; the
  card then shows the plan itself, as it does for a row that is not loaded.

How a turn stopped early is also a notice banner outside the list: the reason of
a failure, or the limit that stopped it and what to do ("Stopped: the turn limit
is reached. Send a message to go on."). A row inside the section says it, too.
The banner comes from the session's last turn (`Session.last_turn`), so it is
there again when the session is opened later. It goes when the next turn starts
or the user closes it; closed, it stays closed for that turn until the app
restarts. A turn that somebody stopped has none, and a failed session shows only
its own banner when it opens. A used-up budget says "A new message can stop again
at once", because Claude counts the budget over more than one turn. A
usage-limit banner is the exception to the turn: it survives the
next turn's start.

Sections that do not collapse:

- A **running turn** shows everything. A steered turn, with two user messages in
  one section, is still running and shows everything.
- A section with **nothing to hide** has no row.
- A section whose **user message is not loaded** (the window starts mid-turn)
  never collapses. When scrolling up loads that message, the section opens
  expanded, so the rows being read stay in place.
- A new turn that has started but whose message has not arrived yet leaves the
  previous turn folded.

## Following the tail

The list follows the tail while the user is at the bottom. Scrolling up stops it
and shows **Jump to latest** (a `Secondary` compact button) over the list's
bottom edge; clicking it, or sending a message, follows again. Reaching the top
loads the previous page and keeps the rows the user is reading in place; a
quiet pill says "Loading earlier messages" while it does.

## Sticky user message

While the reader scrolls within a section, the section's user message is pinned
at the top of the transcript viewport, as an overlay. It pins once the real
message's row has scrolled out of view (a copy over a message still partly in
view would hide some of it), and it stays pinned while the turn runs, too.

- **Scrolling up** past the section's head lets the pinned message scroll away.
  The previous section's message then pins in its place.
- **The next section's head** pushes the pinned copy up as it arrives, the way a
  section header does in a sticky list.
- **The pinned copy** renders the same markdown, with its own one-document
  cache of the clamped source (so it cannot evict or reparse the real row), and
  retains the existing height cap and fading edge; Markdown block spacing
  counts toward that cap. It has an opaque background, so the text under it does not show
  through. Its links and tables remain part of the single reveal-message target.
- **What fleet put in front** of the message is not in the pinned copy.
- **Its sender**: in the whole history it shows the same "Sent from" line as
  the row ([Focus Mode](#focus-mode)), so an agent's message never pins as the
  person's own. The line is cached with the copy's text.
- **Clicking it** scrolls to the real message. The pinned copy has no "Show
  more" of its own; the real message keeps its own "Show more lines".
- A section whose user message is not loaded has nothing to pin.

The overlay is not part of the list's layout. Adding or removing rows does not
re-lay out the list, and finding the pinned section takes a lookup, not a scan
of the transcript.

## Selecting text

Text in the transcript selects like text on a page. A drag runs from the press
to the pointer, across rows and messages. Rows scrolled out of view stay
selected, and text streamed in below leaves the selection alone. The selection
is held as model positions (a row's item, a text run within the row in drawing
order, a byte offset), not as screen positions.

Selectable:

- User messages; assistant markdown (paragraphs, headings, lists, quotes,
  tables, footnotes, code blocks); system messages.
- Tool rows (label and detail) and their open bodies: the exact name, the input
  and output `CodeBlock`s, the waiting hint.
- Thinking rows and their text; plans and plan entries; proposed plans; the
  turn summary chips; turn-end and notice notes.

Not selectable (controls and chrome): Show more and Show less; attachment pills;
chevrons and icons; the trailing "+N lines" and "N steps"; "N more lines" and
"N more rows" notes; list markers. The pinned user message is a control: a
press on it selects nothing, and a click still scrolls to the message. The
real message is selectable.

Gestures:

- Double-click selects a word. Triple-click selects a paragraph in prose, and a
  line in code and tool output. User Markdown follows the same prose/code rule.
  Shift-click extends.
- A press lands on the nearer edge of the glyph under it, in centred and
  right-aligned table cells too. A double or triple click, and a drag after
  one, read the word or line around the glyph under the pointer.
- A press that moves 3 px is a drag. Its release is not a click: it opens no
  link and toggles no row, Show more or summary. A drag inside one link's text
  opens no link.
- Dragging pauses tail following. Within 24 px of the transcript's top or
  bottom edge, or past it, the transcript scrolls on a 16 ms timer. The timer
  runs only during that drag.

Keyboard and focus:

- A press in the transcript gives it the keyboard (key context `Transcript`).
  On macOS, Cmd+C copies, Cmd+A selects the loaded transcript, Escape clears,
  and Cmd+V pastes into the composer. Elsewhere the same keys use Ctrl.
- Typing still goes to the composer. A printable key moves the keyboard there
  and is typed into the composer. While the transcript has focus, the composer's
  input is the window's text input handler, so IME works. The composer's draft,
  caret and own selection are unchanged.
- Cmd+A selects the transcript as loaded at that moment. Text that streams in
  afterwards is not selected, wherever it lands: the last turn's rows (the
  only ones that can still grow) are held to their text's lengths at the time. When following the tail evicts the oldest rows,
  a selection that started in them starts at the first loaded row instead.
- Escape clears the selection, as does a press outside the transcript.

Copy:

- Cmd+C copies assistant text as drawn, not markdown source. Rows and blocks are
  separated by a blank line. List items are `- ` or `N. `. Code is verbatim,
  without fences. A table is TSV. A step row is `label detail`. Summary chips
  are joined by ` · `.
- User text copies its original source, preserving markdown markers, link
  destinations, indentation and line breaks. A whole selected bubble copies the
  shown source byte for byte (expand first to include folded text). A partial
  selection maps back to the corresponding source slice; enclosing markup is
  included when all its visible text is selected. Glyphless user markdown (a
  rule or reference-only message) keeps an unpainted Cmd+A copy anchor. Source mapping is built only
  during copy, never per frame. Assistant selections still match the highlight.
- A copy that starts at a list item's start and goes on past it keeps its
  `- ` or `N. `; a word double-clicked there copies as the word. A
  table cell's line breaks copy as spaces, and an empty cell keeps its tab.
- A step row copies its label and its detail whole, even where the row cuts the
  detail short.
- Copy renders the selected rows once, when Cmd+C is pressed.

Highlight and cost:

- Selected text is painted in `bg_accent_subtle`, the composer's selection
  colour, as quads over the laid-out text. Nothing is shaped again. The quads
  sit between a run's background and its glyphs, and over the text for a run
  with links.
- Only runs on screen are hit-tested. A run registers when it paints, clipped to
  the content, so a press or drag costs the visible runs.
- An idle selection draws no frames. Only presses, drags and the edge-scroll
  timer redraw it.
- Known limit: a streaming message whose last block changes structure (a table
  becoming a paragraph) can shift a selection inside that block.

## Approval card

`ApprovalCard` sits above the composer while the daemon has an open request: a
neutral surface (never tinted), the `NeedsYou` glyph, the tool and what it wants
("Bash wants permission to run a command"), the input in a `CodeBlock`, an
optional one-line message field, then one button per offered option in the
daemon's order; an option with a label of more than 40 bytes goes last and
wraps. `Allow once` is the one `Primary`; `Always allow` is
`Secondary`; denials are `GhostDestructive`. The message goes to the agent with
a denial. While a request is pending the composer is disabled and says why
(a proposed plan excepted: see the plan card).

A session opened while blocked (a tab switched back to, a reconnect) gets the
request from the `open_session` snapshot, which lists the pending approvals the
subscription would not replay, so the card is there with the same options for
every harness. Only when the daemon lists no request for a session that says it
is waiting (it lost it, or it is an older daemon) does the page show a
neutral-attention `Notice` naming the tool call, with an `Interrupt` button; the
composer says the same and offers `Interrupt` too, so the session is never left
with nothing to press.

## Plan card

A plan the agent proposes is answered on the plan card, after Canopy's
"Implement this plan?" prompt
(`references/canopy/packages/ui-shared/src/components/chat/PlanApprovalPrompt.tsx`):
a Codex proposal (an approval whose subject is `plan`, see ARCHITECTURE
section 3 "Proposed plans") and Claude's `ExitPlanMode` permission request
(the plan in its input) get the same card, so a plan reads the same whichever
harness wrote it.

- **Anatomy.** The `ApprovalCard` (neutral surface, the `NeedsYou` glyph):
  title "Implement this plan?" with the plan's first heading as the detail, a
  one-line field "What should change? (sent if you do not implement it)",
  then the offered options in the daemon's order and, for a Codex plan whose
  row is loaded, a `Ghost` **Show plan** that scrolls the transcript to the
  "Proposed plan" row (its top just under the pinned user message, so the
  copy does not cover it; a row already wholly in view is not moved) and
  opens it if the person closed it. The allowing option ("Yes, implement this plan"; Claude's "Allow") is
  the one `Primary`; the others ("No, keep planning"; Claude's "Deny") are
  `Secondary`, not destructive: keeping planning is not a refusal. The
  field's text goes with a denying option. Each request has its own field, here
  and on the card of a tool approval: the text stays when the answer is refused,
  and is there again after another card or another chat. It lives in memory only,
  for at most 32 requests; the text of the oldest falls out first.
- **Dismiss plan.** Only a stopped session’s unanswered proposal gets the
  `Ghost` action. If the daemon cannot load the proposal, the session menu
  offers it instead. Confirmation leaves the transcript and agent alone.
- **One home for the plan.** A Codex plan lives in the transcript only (the
  "Proposed plan" row), as in Canopy, whose prompt asks and opens the plan
  rather than repeating it. The card shows the plan itself (markdown, the
  transcript's renderer, scrolling in place inside 240px) only when the
  transcript cannot: Claude's `ExitPlanMode` (its tool row holds JSON), or a
  Codex plan whose row is not loaded (an older page) or that names none; then
  there is no Show plan.
- **Order.** What blocks the turn is answered first: a tool approval takes
  the card ahead of a waiting plan, and a blocking question's card hides it
  until answered.
- **Needs you.** A session with a plan nobody answered shows the `NeedsYou`
  glyph on its sidebar row and tab. It counts toward "Needs you" on project
  and worktree pages and "needs you" in the status bar while idle, parked
  or stopped. A parked session's header says "Parked · plan to review".
  The daemon still lists its plan, so the card stays visible. Answering
  the plan brings the session back.
- **The composer stays usable** for a Codex proposal: the turn is over, and a
  message the person sends keeps planning (the daemon settles the plan). For
  Claude the turn waits, so the composer is disabled as for any approval.
- **Sending.** As on the approval card: "Sending your answer..." in the
  detail until the daemon confirms; the field clears once the answer is
  taken.
- Not built: Canopy's number keys and Escape to close the prompt, "Implement
  the revised plan?", Copy plan, Open plan, and "Run it as a workflow".

## Question card

An agent's questions (an approval whose subject is `questions`, see
ARCHITECTURE section 3) are answered on their own card, after Canopy's
(`references/canopy/apps/web/src/components/chat/cloud-interactions-dock.tsx`),
not on the approval card.

- **Where.** A **blocking** question (the turn waits: Claude's
  `AskUserQuestion`, Codex's `requestUserInput`) takes the composer's place:
  the composer keeps only its footer row (attach, harness, model, effort and
  mode chips, the disabled send) on the page surface under the card, so what
  the session runs on stays in view. An **async** question (a Codex message
  that asks while the agent keeps working) sits above the whole composer,
  which stays usable; its card says "The agent keeps working; your answer is
  sent as a message from you", and its Next/Submit is `Secondary` because the
  composer's send stays the page's one `Primary`. A blocking question is shown
  before an async one.
- **Anatomy** (`QuestionCard`): the composer's surface (`bg_tertiary`,
  `radius::LG`, hairline). The title row is the question's header as a
  neutral `Badge` (when the agent gave one), the question at `type_s` 450
  (at most four lines, then it scrolls in place, so a long prompt cannot push
  the transcript away), a quiet "Optional" when it may be skipped, then "2 of 5" (tertiary, tabular)
  when there are several and the close `X` (`GhostQuiet`, tooltip "Close
  without answering"), which dismisses every question unanswered (an async
  one is simply cleared: nothing is sent).
- **Options** (`QuestionOptionRow`): a 24px numbered circle (the key that
  picks it), the label in primary ink and the description under it in
  tertiary, wrapping (never cut, never past the card); at least 32px, growing
  with the description. Picked is `bg_muted` with a `line_selected` ring;
  the active row (pointer or keyboard) is `bg_subtle`, including when picked
  (its selected ring and check remain). A multi-select row ends with a
  `CheckMark`. The list scrolls inside 288px, so no number of options pushes
  the transcript away. A single pick answers (or moves to the next
  question); multi-select picks toggle and Next/Submit finishes.
- **Preview.** A question that offers any option previews reserves a 160px
  slot under its options for the whole step; taller snippets scroll inside
  it. The pointer and arrow keys move one active row: its highlight and
  `CodeBlock` preview always agree. Leaving a row keeps that active option;
  an active option without a preview leaves the reserved slot empty. Hover
  never changes layout or restores a different option on mouse-out, so the
  bottom-anchored card cannot move its rows out from under the pointer.
  Questions without previews reserve no slot.
- **Typed answers** (`QuestionField`): "Or type your own answer" with a
  pencil in the number column, where the question takes text (a choice that
  allows "other"); for a text, number or date question it is the answer
  field. Enter takes it as the answer (for a single pick it replaces the
  pick) and moves on; Shift+Enter adds a line, and Cmd/Ctrl+Enter submits as
  Enter does, as in the composer. A free answer grows with its text to six
  rows, then scrolls in place; the pencil and **Skip** (`Secondary`, at the
  field's end, or in the footer for a question without a field, and only on
  optional questions) stay on its first line. A required question keeps
  Next/Submit disabled until it has an answer. A single-line text, a number
  or a date is one line.
- **Secrets.** A secret question's field is masked (`TextInput::set_masked`:
  one `*` per byte, no copy or cut, masked to the platform's text services),
  and it is always one line; the daemon stores and shows the answer as
  `[hidden]`.
- **Many questions: a stepper.** One question at a time with "n of N",
  **Back** (`Secondary`) and **Next** (the last one says **Submit**), not a
  stacked form. Reasons: the card stands where the composer stood and must
  stay short enough to keep the transcript in view whatever the agent asks
  (fleet sets no cap on questions or options); the number keys always mean
  the options in view; and the person reads one question with its options and
  previews at a time. Each question keeps its draft (picks and typed text)
  until the set is submitted, so Back loses nothing.
- **Sending.** The answer goes as one `answers` decision; the card stays,
  inert, with "Sending your answer…" until the daemon confirms, and comes back
  as it was if the daemon refuses.
- **Keys** (key context `QuestionOptions`, the options' focus target):
  `1`-`9` pick, `up`/`down` move, `enter`/`space` pick the row moved to. The
  field is outside that context, so digits typed there stay text. A blocking
  question takes the keyboard when it arrives (its options, or the field for
  a question without options), **unless the person is typing a message** (the
  composer has the keyboard or holds unsent text): then the keyboard waits on
  the card's surface (key context `QuestionCard`), where no key picks
  anything, so "...version 1" cannot pick option 1 and submit; `tab` or a
  click moves into the options. An async one leaves the keyboard where the
  person is typing until they step through the card.

## Composer

A `bg_tertiary` surface on `radius::LG` with a hairline (Canopy's composer
without its shadow): a multi-line `TextInput` that grows to 8 rows, then a row
with `Chip` dropdowns for the harness, model and thinking effort at the left,
and actions at the right.

- Enter sends; Shift+Enter inserts a newline; Cmd/Ctrl+Enter also sends.
- A long draft scrolls with the wheel or trackpad, and the view stays where the
  scroll put it. The caret comes back into view on an edit, on a caret or
  selection move, when the composer gains the keyboard, and when the text grows
  while the caret is at its end. A drag past the edge still autoscrolls.
- The one `Primary` is the round send button (disabled and muted when empty or
  blocked). While a turn runs, the same button steers where the agent can take
  input mid-turn (Codex, Claude), and an `Interrupt` `Secondary` appears beside
  it. An agent that cannot (an ACP agent) says so in the placeholder; the box still takes a
  draft and Send stays off until the turn ends or is interrupted. A message
  sent to a running turn is refused by the daemon and never queued.
- A parked session says "Send a message to resume this session", and so does a
  stopped one that can resume: sending reopens it and runs the message as the
  turn (the header menu's **Resume** brings it back without sending anything). A
  stopped session that cannot resume, a failed or starting one, or one
  awaiting approval, disables the input and states the reason in its place.
- A failed session whose conversation is known has **Resume** in its **Session
  failed** notice, beside the reason. It opens the agent again and sends
  nothing. It is not a Retry: the failed turn does not run again.
- A message is held in the box (read-only) from Send until the daemon answers.
  An acceptance empties the box; a refusal leaves the text for another try and
  shows the daemon's reason as the page's failure `Notice`. Nothing typed is
  cleared before the daemon has taken it.
- Typing `/` (or `$` on Codex) after whitespace or at the start of the text
  opens the **typeahead** over the composer: the session's skills and
  commands, filtered as the user types ([overlays](overlays.md#typeahead)).
  Accepting one inserts `/name ` (`$name ` on Codex, whichever trigger was
  typed); the message is sent as plain text, as typed.
- The harness chip shows the current harness and its mark. Its menu checks
  the current harness and lists the daemon's choices with their marks. The
  fake harness requires the dev option. Picking another harness queues a
  handoff for the next message. Pick the current harness again to cancel.
  The chip is disabled with a reason on older daemons and for failed,
  starting or closed sessions. Delegates can use it.
- If the session has background work, the harness menu warns above its
  choices that the handoff stops that work, and a pick opens a confirmation
  ("Stop background work?"). Only its **Change harness** sends the handoff
  with `force`; Cancel sends nothing. A pick with no background work sends
  no `force`, so the daemon still refuses if work started meanwhile. While a
  handoff is pending, a warning icon after the harness chip explains what
  history fleet sends, whether the target resumes an earlier conversation,
  and what stops; for a handoff queued without the stop accepted, it says
  fleet refuses the next message while the work runs, until the person
  picks the target again and accepts. The composer hides Interrupt while
  only a handoff edit is on its way and no turn runs. The harness chip and the pending
  model chip wait (disabled, with the reason) while a handoff edit or a
  message for the session is unanswered, so edits and sends land in the
  order chosen. Picking the pending target again keeps its model and effort. Background work always shows as a count per kind and when
  the oldest started, never as a task's description (one can hold a command
  line with credentials). The composer holds Send until the daemon answers
  each handoff edit, so a message never arrives before the edit it follows.
  The model menu shows the target harness and its models. A model pick
  changes the pending handoff, not the model on the current harness.
- The model and effort chips (`views/session_controls.rs`) show what the daemon
  says the session is set to and open their menus upward. A choice is sent as
  `update_session_settings`; it lands before the next turn and never touches a
  running one (the menus say so). Picking a model whose efforts do not include
  the effort in force resets the effort to its default in the same step. A chip
  that cannot be used is disabled with its reason as a tooltip (see
  [overlays](overlays.md#dropdown)).
- A speed chip beside model and effort appears only for a harness advertising
  `capabilities.speed` and a daemon advertising `session.speed`. It offers
  Normal and Fast, plus Ultra fast only when an explicitly selected model
  advertises it for the native account. With Default, the footer asks the user
  to choose a model first: resumed threads can keep an older saved model.
  A custom endpoint's native catalog cannot establish eligibility. Choices
  apply with the next message; the menu says so. If a saved Ultra fast choice
  loses availability, the chip reads "Ultra fast (unavailable)" and the menu
  offers Normal and Fast to recover. Model changes preserve speed and the
  daemon refuses a model/speed pair it cannot honour. Claude speed support is
  deferred and Claude sessions have no speed chip.
- The permission-mode chip beside them (Ask / Accept edits / Plan / Full
  access, the modes the harness offers) is sent the same way but takes effect
  **now** when the agent can switch in place, even mid-turn (its menu says so);
  Full access on a session not started in it restarts the agent before the
  next message (the option's tooltip says so). It has no Default row, and it
  is disabled when fleetd lacks the `update_session_settings.permission_mode`
  feature. The chip is hidden for ACP agents that advertise exactly one
  permission mode. Session Details shows the current mode.
- Drafts are kept per session (32 at most) while the user looks at others,
  each with its caret and selection: coming back restores them, and the
  composer takes the keyboard when the user chose the session (see
  [choosing a session](interaction.md#choosing-a-session)).
- **Attachments** (Canopy's three ways in, `views/composer/attachments.rs`):
  files dropped from Finder onto the composer, pasted (files copied in
  Finder, or image data such as a screenshot; text on the clipboard stays
  text) or picked with the footer's paperclip (`Ghost`, tooltip "Attach files
  (⌘U)") or `Cmd-U` while the composer has focus. They sit in a tray above
  the input as `AttachmentPill`s (`ui/attachment.rs`): 28px, `bg_primary`,
  hairline, `radius::MD`; a 20px thumbnail for an image (decoded off the UI
  thread, cached by GPUI) else the `Image` or `Paperclip` icon, the name
  (truncated at 240px), the size in tertiary figures, and an `X` that removes
  it (tooltip "Remove NAME"). Backspace in an empty box removes the last one.
  What could not be attached (a folder, a file over 32 MB, more than 10 files
  or 64 MB, a pasted image over 6 MB, an agent that takes no files) is one
  destructive `InlineNote` under the tray until the next change; an agent that
  takes images only as files says so in an info note. While files are dragged
  over it the box is covered by the drop target: `line_focus` border,
  "Drop files to attach" with the paperclip. The drop is taken on mouse-up
  inside the box, not with GPUI's `on_drop`, because GPUI counts nothing as
  hovered after a key press until the mouse moves and a Finder drag moves no
  mouse. Files are held and cleared with the text, and kept per session like
  drafts; Send is on with files and no text.
- A sent user message shows its files as pills under the text in the bubble
  (no `X`); an image shows its thumbnail, and a click opens the file with the
  system's default app. Canopy draws images as large pictures in the bubble
  and has a hover preview popover; fleet keeps the pill (a list of thousands
  of rows stays light) and does not build the popover.
- `Cmd-L` focuses the composer; a session the user chooses or creates focuses
  it itself, unless it cannot take text (see
  [choosing a session](interaction.md#choosing-a-session)).

## Header actions

Icon-only `Ghost` buttons at the end of the title row, each with a tooltip
and an accessible label: **Focus Mode** (`Focus`, only when the daemon lists
`session.focus`; see [Focus Mode](#focus-mode)), **details** (`Info`; shows
and hides the facts) and **more actions** (`Ellipsis`), which opens the
session menu
(`views/session_menu.rs`) under itself, against its right edge:

```
[Pencil]  Edit label      the title becomes a field; Enter saves, Escape cancels
[Puzzle]  Edit plugins    the plugins & skills panel
─────────
[Pause]   Park            off unless the session is live
  or [Play] Resume        in Park's place while the session is stopped or failed
─────────
[Square]  Stop            destructive; off unless live or parked
[Network] Stop tree       destructive; only for a session with delegates
```

The rows keep the rules the header buttons had and send the same requests.
Park and Stop, when they cannot be used now, are dimmed (and still explain
themselves); Stop tree is not there at all for a session without delegates,
and on a stopped session Resume takes Park's place. Stop acts on the session
only; its subagents keep running. Park, Resume, Stop and Stop tree carry a
rich tooltip (a title over two or three sentences, see
[overlays](overlays.md#tooltips)) that says what choosing them does, disabled
or not; the words follow `docs/ARCHITECTURE.md` ("Session lifecycle") and the
daemon, so change them together. Up and Down walk the rows that can be chosen
and the pointer lights the row it is on: one highlight for both, and the
explanation is always the lit row's. Enter chooses, Escape or a click away closes.

The menu lives only as long as its page. It closes itself when the session is
no longer the one the page shows (another row selected, Plugins or Settings
opened, the tab closed, the session gone) and when the keyboard leaves it
(`cmd-1`, a shortcut that opens something else), so it never acts on a
session the user no longer sees. It takes the keyboard while open and gives
it back where it was (the composer, typically) when it closes after a row,
Escape, a click away or the user switching to another app (Cmd-Tab). Edit
label keeps it in the title field; Edit plugins hands it to the panel, which
gives it back when it closes. The status text beside the title is not part of the
menu.

## Focus Mode

The **Focus Mode** toggle sits left of **details**. Its tooltip is "Focus
Mode: show only your messages and focused responses". On, it is `selected`
(the neutral `bg_muted` fill). Its state is the daemon's session row
(`Session.focus`), never a GUI copy, and the focus view applies only while
the connected daemon lists `session.focus`: a stored flag from a daemon
without it (which offers no toggle) shows the whole history. When the daemon refuses it
(`Unsupported`), the toggle is disabled for that session (also after the
person switches away and back) until its row turns Focus Mode on, its harness
or native thread changes, the session goes away or the app makes a new
connection (also a new client installed with no disconnected state between:
the bridge counts the clients its subscription moved to, and a new count
re-reads the daemon's manifest; a retry on the same client after a lag is not
a new connection, so the transcript and refusals stay). A request names its
route (harness, native thread and connection) when it is sent, and a refusal
that arrives after that route changed is ignored: no disabled toggle and no
error. Its tooltip gives the daemon's reason, and the page shows the refusal
as a session action error, which goes when the refusal does (any other action
error stays). Turning it off always works. A toggle
clears a text selection: the header lines it adds or removes would shift
what the selection copies.

The focus view filters the history only: it shows user messages whose
`source` is the desktop app (`gui`; also the words that a person types in a
Codex plan card or in the answer to a question that does not stop the turn), the
person's own scheduled sends that
they scheduled from the app (`scheduled` with `by_person` and client `gui`,
recorded when the send was scheduled: fleet verifies `by_person`, the person
as the caller; the client kind is what the person's program reports, which
is display only and gives no extra authority, since a program that holds the
person's own token already acts as the person), the notice that one of these
messages was not delivered or may not have arrived, what the person answered in
the app on a card that stopped the turn, and focused responses. Everything else
hides (tool rows, assistant text, reasoning, other notices, lifecycle rows, other
senders' messages), with no turn summary rows. The composer, the banners above
it, approvals and questions do not change. With nothing to show it is an
`EmptyState` "No focused messages yet". It never pages back by itself:
**Load earlier messages** (`Secondary`, `Compact`) is a button in its own
row above the list, so it never covers a message (the whole history's pill
floats over the list instead). A click loads a page only while it fits in the
transcript's window with a page of room left for live items, so live appends
never evict the page just loaded. A page that arrives after live appends
moved the oldest loaded item, or that no longer fits, is dropped, and the
next click asks for the page before what is loaded then. At that limit the
row says "Turn off Focus Mode to load earlier messages" in `fg_tertiary`,
also after a failed page (a Retry there would ask for nothing). While the
transcript is not live (loading, or stale after a lost connection until it
reopens) the row offers no button: a page is asked for only then. The whole
history still pages back past it. The focus view keeps its history within the
window also while the reader is not at the tail (live appends evict its oldest
pages, through the same list operations, which keep the scroll anchor), and a
larger history loaded in the whole history is trimmed when Focus Mode turns on.
The slot classifies an item in O(1) as it is upserted and keeps the focus rows
in its display projection; a toggle rebuilds that projection once over the
loaded window.

An answer on a card that stopped the turn (a question, Claude's plan) has no
message of its own. The focus view shows the question or the plan in one muted
line (`CircleHelp`, the "Sent from" line's ink, cut at the width; "2 questions"
when there are several) and the person's answer in their bubble under it. A plan
answered without words reads "Yes, implement this plan" or "No, keep planning".
With several questions, each question and its answer stand on their own lines.
The whole history draws nothing for it: the tool row of the card is there. An
answer to a form of an ACP agent reads `[hidden]`, because Fleet hides all
answers to such a form, and a form that names no tool call has no row in the
whole history. Words typed with a Deny of a permission do not show.

A focused response renders as an assistant message (the same Markdown
renderer and caches). In the whole history a small muted "Focused Response"
line (`type_xs`, `fg_tertiary`, the lifecycle rows' ink) stands above it; the
focus view leaves that line out. It always stays in view when its turn
collapses. The raw `fleet_send_focused_response` call stays in the whole
history as an ordinary tool row: an agent names its own tools (an ACP agent
reports the name, and the kind follows from it), so no rule can tell
Fleet's call from an agent's own call of the same name, and hiding a row by
its name would let any tool hide itself. The focus view shows no tool rows
at all.

In the whole history, a user message that was not typed in the desktop app's
composer gets the same kind of muted line above its bubble, with an icon
([icons](icons.md)), one fixed wording per source kind (the daemon decides
who sent it; the interface it names is what the sender's program reports):

| Source | Line | Icon |
|---|---|---|
| the CLI | Sent from the CLI | `Terminal` |
| the CLI with a label | Sent from <label> | `SquareKanban` |
| MCP | Sent from MCP | `Puzzle` |
| Remote Control | Sent from Remote Control | `Globe` |
| the person's send, scheduled from the app | Sent from the app, scheduled | `Clock` |
| the person's send, scheduled from the CLI | Sent from the CLI, scheduled | `Clock` |
| the person's send, scheduled from MCP | Sent from MCP, scheduled | `Clock` |
| any other scheduled send (an agent's, fleet's, another client, an old record) | Sent from a scheduled send | `Clock` |
| fleet | Sent by fleet | `RefreshCw` |
| peer mail | Sent from session <title> | `Bot` |
| the CLI used by an agent | Sent via the CLI from session <title> | `Terminal` |
| MCP used by an agent | Sent via MCP from session <title> | `Puzzle` |
| a parent's task | Sent from parent session <title> | `Network` |
| a delegate's report | Report from delegate <title> | `Network` |

The title, an agent's own text, always comes last, so no title can make one
kind read like another or like the person's own CLI, MCP or labelled sends.
A session the app does not know or shows as closed (or an old record without
one) reads "another session" ("Sent from another session", "Sent via the CLI
from another session", "Sent from a parent session", "Report from a
delegate"). The pinned copy of a user message shows the same line above its
bubble. A session title
and the label are display text only: the app cleans both like a label (no
control, line-break or bidi characters, 40 characters at most) and decides
nothing from them. A message from the desktop app, or from a source the app does not know,
has no line. The words are cached per item revision and sender title.

## Empty and failure states

No messages: an `EmptyState`. Opening: nothing for 200 ms, then quiet bars in
the transcript's final layout. Open failed: a destructive `Notice` with Retry.
Connection lost: an attention `Notice`; the loaded rows stay and reload when
`fleetd` is back. A failed action: a destructive `Notice` on the page it came
from, with the daemon's reason.

## Session authentication

The existing info drawer, above the transcript, begins with an **Authentication**
facts section. **Current** reads **Native** for the harness's own sign-in,
**Proxy · profile name** for an account-proxy-derived endpoint, or **Endpoint ·
profile name** for a generic endpoint. An unresolved endpoint keeps its ID
visible until the catalog is available; generic endpoints never claim to be an
account proxy.

Compact secondary buttons offer **Use native** and the compatible account-proxy
profiles. The current route remains visible while **Changing authentication...**
waits for fleetd. Drafts remain editable, but sending waits for the switch. The
next message resumes the same conversation using the chosen route; switching
never creates a tab or starts a turn. A running turn, pending approval or plan,
background work, missing resume reference, unsupported harness, disconnected
connection or older daemon disables switching with a visible reason. A refusal
uses the existing session action error, preserving the current route.

Opening the drawer reads the shared endpoint catalog once. Catalog events
refresh it only while the drawer is visible; rendering performs no requests or
fleet-wide usage/route scan. A failed catalog read has **Try again**. The
`headless_session_auth` example captures native, proxy, generic endpoint,
pending, busy, refused and older-daemon states in dark and light without opening
a native window, and checks that rendering sends no catalog requests.

## Lifecycle history

`LifecycleRow` shows creation and state changes in muted, selectable text with
local timestamps. Every consecutive state run merges into one row; the rich
tooltip retains each timestamp and old/new status glyph. Creation remains its
own first row. These rows stay visible in collapsed turns and use the existing
sticky-message, selection and tail-following paths. See
[the lifecycle contract](transcript-state-rows.md) for the rules and evidence.

Compaction notices use that same row as `Context compaction · <local time>`,
with a muted `RefreshCw` glyph. The tooltip has the full event timestamp and
the original notice detail. They replace compaction banners, remain visible
inside collapsed turns, and break consecutive status runs. This is a GUI
projection of existing notices; no compaction event or store shape changes.
One compaction has one row: Codex's stored `compaction_observed` item has it,
and its later `context_compacted` notice draws nothing.

Account transitions use `LifecycleRow::points`: `Switched to <account> · <local
time>`, with RefreshCw and the same muted ink and selection behavior. Consecutive
account transitions merge into one row; a status change or any other raw item
ends the run. Every move has its full original timestamp and explanation in
the scrollable tooltip. Labels come from the daemon's cached credential
inventory on local GUI output, with the short id as fallback. The new daemon
retires account-switch banners. See [the account transition contract](transcript-account-rows.md).

Each harness handoff has its own lifecycle row:
`Handed off from <harness> to <harness> · <model> · <local time>`, with
`ArrowRightLeft`. Its tooltip names both harnesses and models, shows how much
history fleet sent and left out, and lists each background task that
stopped under "Stopped background work:", one line per task (its kind, a
short id and its start time; never its description). The pending warning
and the confirmation summarize work by count per kind instead. It also
shows the old conversation
ID, if known, and says when an applied handoff resumed an earlier
conversation. A failed handoff uses error ink and states
why in the row itself; after a failure from a harness that cannot resume, its
tooltip says that harness opens fresh and gets the history again on the next
message (the record comes before that recovery runs, so it never says it is
done). Each handoff ends a state run and stays visible in a collapsed turn.
