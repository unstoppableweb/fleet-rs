# Motion

Back to [DESIGN.md](../../DESIGN.md).

Default to stillness for frequently repeated interactions.

```
Does the motion explain a state change, keep spatial continuity, or confirm an
action?
 ├── No → no motion
 └── Yes → the smallest motion that does it, with a static fallback
```

## Rules

- Hover and selection feedback (color, fill) is always instant. GPUI's
  `.hover()` swaps a style with no transition; do not add one.
- Only reveals, expand and collapse, drag, and a genuinely running process
  animate.
- Content changes never resize the space they sit in; reserve it first.
- Direct manipulation follows the hand 1:1 (the sidebar splitter).
- Motion is interruptible: new input cancels or supersedes it at once.
- Respect reduced motion. GPUI exposes `App::reduce_motion()`, and
  `AnimationExt::with_animation` already renders the static state when it is
  set; `Icon::spin` goes through it. The platform layer does not read the OS
  setting yet, so fleet sets it at startup from `FLEET_REDUCE_MOTION` (any
  value but `0`). The experience is complete without animation.
- Continuous motion only for a genuinely active process, and it stops at the
  terminal state. Never stack a second spinner or pulse on one state.

## Session state does not move

**Fleet deviation.** Canopy turns a spinner on every visible active
indicator. Fleet's `Running` status glyph is a still dot in
`fg_success_strong` ([colors](colors.md#state-colors)) in every place: sidebar
rows, tabs, the page header, a running tool call. Nothing animates for
session state, and `StatusGlyph` has no animated mode.

Reason: a spinner forces a frame every vsync, and a sidebar screenful of
running sessions would hold the window at 60 fps. Every frame re-renders the
whole view tree (no view is cached), so slowing the spinner to a stepped one
shared timer still costs a full frame per tick, for as long as any running
glyph is on screen. A still, colored dot costs nothing while nothing else
changes: a screen of running sessions schedules no frames. The owner also read
a still spinner as broken, so the shape that cannot move is not a spinner.

The color is not the only cue: the header says "Running" in words, and rows
and tabs name the state in a tooltip and the accessible label
(`StatusGlyph::labelled`).

**Where a spinner still turns.** Only on work the user is looking at, with an
operation of its own: a `Notice` whose `trailing` is a `LoaderCircle` (a
project's mirror being made, a plugin operation), `InlineNote` working, a
control that is running a request. It stops at the outcome and is static
under reduced motion.

**A project being prepared.** Its sidebar row draws the dashed `Queued` circle
while it waits for one of the daemon's three mirror slots, and the `Running`
dot once it is being cloned or seeded, next to the words "Queued" or
"Preparing…". The spinner is on the project's own page, in its `Neutral`
notice.

**A worktree being set up or removed.** Its page uses the same still `Running`
status glyph beside the operation notice. This is a static working indicator:
the existing animated icon requests frames during layout even when clipped by
scrolling. The worktree notice adds no timer, and nothing in the sidebar
animates ([feedback](feedback.md#a-worktree-being-set-up)).

## An idle window draws nothing

A frame happens only when something on screen changed. A daemon that idles
still talks (a `daemon_status` poll every 2 s, events that re-send what the
app already holds), and none of that may draw.

Reason: every frame re-renders the whole view tree, and on Apple GPUs every
Metal render pass also wakes the driver's per-process render heap. On the
owner's M3 Ultra (macOS 26) that heap is about 384 MB whatever the window
size: a bare Metal program that only clears a 200x200 texture shows the same
386 MB of "owned physical footprint (unmapped) (graphics)". The driver marks
it volatile about a second after the last frame, so `footprint` flips between
~76 MB and ~470 MB when a window redraws every few seconds. GPUI cannot avoid
it; not drawing can. (Measured: `headless_idle gpu` below.)

How it is kept:

- **Notify only on a visible change.** `AppState::apply_updates` notifies
  only when an update changed something shown. The model returns
  `Applied::Ignored` for an entity or worktree status re-sent unchanged; a
  connection state equal to the current one, or a transcript delivery for a
  slot no longer open, is no change.
- **Status at the precision it is shown.** Views read the poll through
  `DaemonReadout`, which compares equal from poll to poll while the daemon
  idles: memory follows the daemon's RSS only once it moved by 5 % (shown
  without decimals from 10 MB up), "events/s" is said only while there are
  some (like "background" and "needs you"), and uptime is not in it at all.
- **Clock text asks for one wake.** Text that reads the time ("Last active
  3m ago"; the background drawer's elapsed times; the Daemon settings'
  uptime, minutes at most) is read on `clock::now` and
  asks `clock::redraw_in` for the moment it next reads differently. At the
  end of each frame the clock keeps exactly one timer for the earliest such
  moment, and none when nothing on screen asked. The status bar shows no
  uptime, because it is always on screen and would draw an idle app once a
  minute; a still screen draws nothing at all. No view runs its own
  repeating timer.
- **Checked.** `headless_idle` simulates minutes of an idle, connected
  daemon over three screens (the fleet, a session, the Daemon settings) and
  fails unless the frames drawn are exactly the clock's minute wakes (none on
  the fleet and session screens; the uptime's on the Daemon settings), with
  no notification of the app state:

  ```bash
  CARGO_TARGET_DIR=target/agents/gui cargo run --release -p fleet-gui \
    --features headless --example headless_idle
  # what one frame costs the GPU (macOS), at WIDTH x HEIGHT logical pixels:
  CARGO_TARGET_DIR=target/agents/gui cargo run --release -p fleet-gui \
    --features headless --example headless_idle -- gpu [WIDTH HEIGHT]
  ```

  Run it after any change that adds a notify, a timer or time-relative text.

## Never

- Bounce, parallax, simulated typing, decorative pulses or autoplay.
- An entry animation on anything that is rebuilt on navigation (a page header,
  a placeholder): it replays on every switch and reads as a blink.
- Animation on a menu; it appears at once.
