# Feedback: notices, toasts, errors, empty states, loading

Back to [DESIGN.md](../../DESIGN.md).

```
What are you telling the user?
 ├── A state to know about while they keep working → Notice
 ├── An outcome to see once, then lose → a toast (ToastStack)
 ├── There is nothing here yet → EmptyState
 ├── Content is on its way → the loading sequence
 └── Something failed → "Which failure container?"
```

Confirmation dialogs are a Canopy topic fleet has not needed. When it does,
adopt Canopy's `ConfirmDialog` rules (`references/canopy/docs/design/feedback.md`)
and add them here.

## Notice

`ui/notice.rs`. For a failed worktree, a failed session, git status not yet
observed, a transcript that is not available.

Intents (`NoticeIntent`): `Neutral`, `Attention`, `Destructive`, `Positive`.
Nothing else exists.

- One neutral surface for every intent (`bg_primary`, hairline, `radius::LG`).
  The leading glyph's ink carries the meaning; never tint the box, the copy or
  the buttons.
- Lead with the state, then the explanation on the same line: **Session failed**
  in 450 `fg_primary`, then the reason in `fg_tertiary`. Never stack a heading
  over a subtitle to say one thing.
- A live value or an action goes in `trailing`, never in the title.
- A long reason wraps inside the notice (the body shrinks to the box); it
  never runs past the border.
- An operation the user started and that takes a while (a clone) is a
  `Neutral` notice with the operation's words and a spinning `LoaderCircle` in
  `trailing`: the spinner belongs to the work that runs. Its outcome replaces
  it in place (`Positive`, `Neutral` for "nothing changed", `Destructive` with
  the daemon's reason), with a dismiss icon and, where one click follows
  naturally, one `Secondary` action in `trailing`. A dialog that is still
  open shows a failure itself, once.
- On detail pages, notices sit between the page header and the facts. In a
  session, notices share the scroll area below the transcript with banners and
  scheduled messages.

```rust
// Correct
Notice::new(NoticeIntent::Destructive, "Session failed").body(reason)

// Incorrect: a hand-built tinted box
div().bg(t.bg_destructive_subtle).text_color(t.fg_destructive).child(reason)
```

## ToastStack

`ui/toast.rs`, placed by `views/toasts.rs`; the cards and their clock are
`model/toasts.rs` and `state/toasts.rs`. Canopy's `ToastStack` rules, cut to
what fleet uses. The stack owns the surface, order and timing; never build a
toast surface or timer in a view.

- **One corner.** The top-right corner of the page area, 8px under the tab
  bar and 16px from the right edge, over whatever page is open; 344px wide
  (a macOS notification banner), cards 8px apart, newest on top. Nothing
  renders while no card shows.
- **A notice's anatomy on the floating surface.** The card is the raised
  fill, a hairline and a shadow (it floats, like a menu), `radius::LG`, 16px
  to the copy. The leading glyph's ink carries the intent (`NoticeIntent`'s
  glyph); never tint the card or the copy. The title (450, `fg_primary`)
  stacks over the message (`fg_tertiary`, at most three lines): read at a
  glance away from the work, the headline scans faster on its own line.
- **A close button** (`GhostQuiet` `X`, "Dismiss") in the top-right corner.
- **Timing.** A card leaves 6s after it shows (`TOAST_LIFETIME`, Canopy's
  `toastStackLifetimeMs`); its clock holds while the pointer is over the
  stack or no window of the app is active, so a card is seen. At most three
  cards (`MAX_TOASTS`): a fourth drops the oldest.
- **Not done (yet):** Canopy's deck (cards resting stacked and spreading on
  hover), enter and leave motion, swipe, actions on a card, failure toasts
  that stay until closed, and announcements. Adding one extends `ToastStack`
  and this section.

Fleet's one toast is a committed Canopy account change
(`CanopyAccount.last_change`): **Signed in to Canopy** / *email · organization*,
**Canopy account changed** / *previous email → email · organization*, **Signed
out of Canopy** / *email · organization*, the organization left out when
there is none, and *(latest of N changes)* when it missed some. Whoever made
the change (the person in Settings, the CLI, an agent), it toasts the same
way: an account change the person did not make must be visible. The first
account read from a daemon process (each read carries the daemon that
answered it) is the baseline and toasts nothing; a reconnect to the same
daemon keeps the baseline, so a change made while disconnected still toasts.
A pending or cancelled sign-in never toasts (fleetd records only committed
changes).

## A turn that did not complete

The row a failed, interrupted or limit-stopped turn leaves in the transcript, and
an error notice the harness raised, are an `InlineNote` at the place it happened
(`ItemBody::TurnEnd` / `ItemBody::Notice`, `views/transcript.rs`): `Destructive`
for a failure or an error ("Turn failed: <the daemon's reason>", with
"(retryable)" when trying again may help), `Warning` for a limit ("Stopped: the
turn limit is reached", the words of the banner without its advice), `Info` for an
interruption, the text `mono()` because it is the provider's own message. It is
a row, because it must stay at its place in the history; the dismissable banner
above the composer says it for the last turn only, also when the session is
opened later ([chat](chat.md)). A session that is idle because its last turn
failed or stopped at a limit also shows the `IdleFailed`
dot on its row and header ([markers](markers.md#statusglyph)).

## InlineNote

`ui/note.rs`. A line of context inside a row or at the head of a list: a 12px
glyph and wrapping text, no surface. Use a `Notice` for a state the whole view
should know about; an `InlineNote` for one row or one list.

Tones (`NoteTone`): `Info` (quiet ink), `Warning` (the user has something to do:
orange glyph), `Destructive` (something failed here), `Working` (a turning
glyph, still under reduced motion: the one line that says what the control or
list around it waits for). `mono()` shows a tool's own message as given. Nothing
else exists.

## Progress

`ProgressBar` (`ui/progress.rs`): a determinate 6px bar, a `bg_muted` track and
a `bg_accent` fill (ordinary progress). The words ("Importing 3 of 12") are the
caller's, above it. Work of unknown length has no bar; it is a `Working`
`InlineNote` or a spinner in the control that runs it.

### The stale-daemon notice

A daemon that is not the build the app came with (a different or missing
build id, or a call it refused as unsupported) shows one `Attention` `Notice`
above the whole window, not in a page: **fleetd is running an older build**
(or *a different build*, *older than this app*), then when it started and what
a restart does, with **Restart daemon** (`Secondary`, `Compact`, `RotateCcw`)
in `trailing`. It is persistent and non-modal (no dismiss: it goes when the
daemon is current), and a failed action's own notice says the same in its
words ("The running fleetd is older than this app and cannot do that. Use
Restart daemon to update it.") instead of naming a protocol method. Copy says
only what a graceful shutdown does: resumable sessions are parked and continue
on the next message; it never promises a turn survives.

## Which failure container?

```
What failed?
 ├── The connection to fleetd → the status bar's Dot and message; the app keeps
 │     showing the last known model
 ├── One entity (a worktree, a session) → a Destructive Notice on its page, with
 │     the daemon's reason
 └── An action → the failure names the problem and the recovery path, in a
       Notice on the page the action came from (fleet has no failure toasts)
```

A project or worktree action from the sidebar can fail while another page is
open. Keep the last failure with its target: a still `CircleAlert` mark in the
row has an accessible "Action failed" label and a rich tooltip with the reason.
Selecting the row shows its dismissible Notice. Keep the current page selected;
never show another row's failure on it. The mark uses the shared row-mark hit
target and disappears with the Notice when dismissed or its precondition changes.
Removing the target clears its failure too. This retains one last action error.
A session start that is refused because Fleet cannot use the checkout shows
only this Notice: it names that state, too. "Checkout not available" returns
when it is dismissed. With any other failure both show.
For a batch attach that partly succeeds, keep the per-path refusals until they
are dismissed or retried: a successful path's upsert does not resolve another
path's failure. Wholly failed Conflict batches follow the project's lifecycle.

Errors name the problem and give a specific recovery path. Never "Error:" plus a
protocol or transport name.

An action whose answer is lost with the connection may have been done. Do not say
"Could not": say that it is unclear, and to check before a second try.

Plugin-manager Enable uses the same numbered operation and completion notice as
add/update/remove. Show Enabled only after the daemon accepts it. A refusal
keeps its reason and dismiss control on both the standalone manager and
Settings Plugins; an older reply cannot settle a newer operation.

## A project being prepared

A project's mirror is made in the background after it is added, so the project
exists before it is usable (`ProjectState`). Its sidebar row shows the
`Queued` circle or the still `Running` dot and says "Queued" or "Preparing…"
(nothing in the list animates, see [motion](motion.md)); its page is the header, a neutral `Notice` ("Making
fleet's copy", or "Copying from your local clone" when the project is being
seeded from one; with a spinner as its `trailing`), the source and the
identity, and nothing that needs a mirror (no worktrees, no plugins). When the
daemon attached a note to the preparation (a local clone it could not use, so
it is downloading instead) the note leads the Notice's body: it is the answer
to "why is this taking so long". A failed one has
a `Destructive` `Notice` with the daemon's reason and `Retry` / `Remove` as its
`trailing`, and a quiet retry icon on its sidebar row. An add that the daemon
refuses outright (not a git repository, a bad URL) never makes a project: the
reason shows inside the Add-project dialog, under the field that caused it.

## A worktree being set up

A `Creating` worktree is visible before it can host sessions. Its page shows
one neutral notice, **Setting up this worktree…**, with “You can start a session
when it is ready.” and the shared still `Running` status glyph in `trailing`.
The notice is rendered only on that page; it disappears on `Ready`. A removing
worktree says **This worktree is being removed** in the same treatment.
**Worktree deviation:** this working indicator stays still,
because the current spinner asks for frames during layout even when clipped
by scrolling. No animation or timer is needed to communicate this state.
A failed worktree shows **Worktree failed** with the daemon's
reason; its existing Remove (or Detach) page action remains available. There
is no retry-worktree action.

The sidebar uses quiet **Setting up…**, **Failed**, **Removing…** or **Archived**
text; it never animates. New session, the tab-bar plus and the picker's Start
session are disabled while the worktree is not Ready, with the reason in a
tooltip; Cmd-T observes the same gate. A picker already open follows state
changes too.

Action failures have a dismiss icon. A not-ready session refusal expires when
its worktree's lifecycle changes. Project conflicts follow project lifecycle;
only project removal also follows live-session and worktree counts. A create's
own temporary row and rollback must not erase a branch/path refusal. Worktree
conflicts follow lifecycle, checkout availability/dirty state and live-session
count, including on a re-list. Replayed events and edits to labels/rank do not clear
these failures. Other failures (validation, transport) remain
until dismissed or another action is taken. A not-ready refusal that arrives
after the worktree's Ready event is already resolved and shows no banner.
A removal refusal is different: the daemon can be draining a still-Ready row.
Keep that failure visible in plain words until its context changes or it is
dismissed.

## Empty states

`EmptyState`: explain why the state exists and the next available action. It has
no frame: no dashed outline, no filled or bordered box. It sits in the content's
place like the content would. A hand-written "No … yet" line is not an empty
state.

## Loading

Every load follows one sequence:

1. **0–200 ms:** nothing shows, in a box reserved from the first render, so a
   fast load never flashes.
2. **After 200 ms:** the content's final layout with the real headings and rows,
   and only the values as quiet placeholders. The content replaces it in place.
3. **After 8 s:** one quiet line below says what is still coming.

Never "Loading…" text and never a page-sized spinner. A spinner lives only inside
the control whose work runs. Fleet's connection state is the one exception: the
status bar says `Connecting…` and the sidebar stays empty until the first list
arrives, because there is no content layout to hold yet.
