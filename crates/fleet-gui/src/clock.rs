//! The UI's clock: what time-relative text reads, and the one wake that
//! redraws the window when such text next changes.
//!
//! An idle window draws nothing (`docs/design/motion.md`, "An idle window
//! draws nothing"): a frame happens only when something on screen changed.
//! Text that reads the time ("up 5h 07m", "3m ago", a drawer row's "42s")
//! changes on its own, with no event to say so. The view that renders such
//! text asks for a redraw at the moment it will next read differently
//! ([`redraw_in`]); at the end of the frame ([`frame_end`]) the clock keeps
//! exactly one timer, for the earliest of those moments, and none when
//! nothing asked. So a status bar reading "up 5h 07m" draws once a minute, not
//! once per poll, and a window with no clock text on screen draws nothing.
//!
//! Time is the executor's: real time in the app, simulated time under the
//! headless harness, which can then step through minutes deterministically.

use std::cell::Cell;
use std::time::{Duration, Instant};

use fleet_core::Timestamp;
use gpui::{App, AppContext as _, Global, Task, Window};

/// How late a pending wake may be against a frame's request and still serve
/// it (about a frame).
const SAME_WAKE: Duration = Duration::from_millis(16);

/// The clock (a GPUI global; installed by the app and the headless harness).
/// Without it, [`now`] is the system clock and [`redraw_in`] does nothing.
pub struct Clock {
    /// Executor time at [`Clock::new`].
    origin: Instant,
    /// Wall time at [`Clock::new`].
    wall_origin: Timestamp,
    /// The earliest redraw asked for while the current frame renders.
    wanted: Cell<Option<Instant>>,
    /// The pending wake and its deadline.
    scheduled: Option<(Instant, Task<()>)>,
}

impl Global for Clock {}

impl std::fmt::Debug for Clock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Clock")
            .field("wanted", &self.wanted.get())
            .field("scheduled", &self.scheduled.as_ref().map(|(at, _)| *at))
            .finish_non_exhaustive()
    }
}

impl Clock {
    /// A clock that reads the system's wall time now and follows the
    /// executor's time from here on.
    #[must_use]
    pub fn new(cx: &App) -> Self {
        Self {
            origin: cx.background_executor().now(),
            wall_origin: Timestamp::now(),
            wanted: Cell::new(None),
            scheduled: None,
        }
    }

    /// The deadline of the pending wake, if one is scheduled.
    #[must_use]
    pub fn scheduled(&self) -> Option<Instant> {
        self.scheduled.as_ref().map(|(at, _)| *at)
    }
}

/// The wall time, on the UI's clock.
#[must_use]
pub fn now(cx: &App) -> Timestamp {
    let Some(clock) = cx.try_global::<Clock>() else {
        return Timestamp::now();
    };
    let elapsed = cx
        .background_executor()
        .now()
        .saturating_duration_since(clock.origin);
    let ms = i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX);
    Timestamp(clock.wall_origin.0.saturating_add(ms))
}

/// Asks for the window to be drawn again `after` from now: call it from a
/// `render` that shows text which will read differently then. Only the
/// earliest request of a frame is kept, and a frame that asks for nothing
/// cancels the pending wake.
pub fn redraw_in(cx: &App, after: Duration) {
    let Some(clock) = cx.try_global::<Clock>() else {
        return;
    };
    let at = cx.background_executor().now() + after;
    let earliest = clock.wanted.get().map_or(at, |wanted| wanted.min(at));
    clock.wanted.set(Some(earliest));
}

/// Ends a frame (the root view's trailing paint): schedules one wake for the
/// earliest redraw asked for while it rendered, replacing the previous one, or
/// cancels it when nothing asked.
pub fn frame_end(window: &Window, cx: &mut App) {
    let Some(clock) = cx.try_global::<Clock>() else {
        return;
    };
    let wanted = clock.wanted.take();
    // Each frame asks for the same boundary from a slightly later "now"; a
    // wake already due at it (or up to a frame after) stands, so a busy
    // window does not replace its timer every frame. Never keep an earlier
    // one: it would draw before the text changed.
    let keep = match (clock.scheduled(), wanted) {
        (None, None) => true,
        (Some(at), Some(want)) => at >= want && at - want <= SAME_WAKE,
        _ => false,
    };
    if keep {
        return;
    }
    let handle = window.window_handle();
    let wake = wanted.map(|at| {
        let delay = at.saturating_duration_since(cx.background_executor().now());
        let timer = cx.background_executor().timer(delay);
        let task = cx.spawn(async move |cx| {
            timer.await;
            // Drawing again re-renders the clock text and asks for the next
            // wake; a closed window has nothing to draw.
            cx.update_window(handle, |_, window, _| window.refresh())
                .ok();
        });
        (at, task)
    });
    cx.global_mut::<Clock>().scheduled = wake;
}

/// How long until text that shows a time measured in steps of `step_ms`
/// (a second, a minute, an hour, a day) next reads differently, given the
/// `elapsed_ms` it measures now.
#[must_use]
pub fn until_next_step(elapsed_ms: u64, step_ms: u64) -> Duration {
    let step = step_ms.max(1);
    Duration::from_millis(step - elapsed_ms % step)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_next_step_is_the_next_boundary_never_now() {
        assert_eq!(until_next_step(0, 60_000), Duration::from_secs(60));
        assert_eq!(until_next_step(59_999, 60_000), Duration::from_millis(1));
        assert_eq!(until_next_step(60_000, 60_000), Duration::from_secs(60));
        assert_eq!(until_next_step(61_500, 1_000), Duration::from_millis(500));
        // A zero step cannot spin.
        assert_eq!(until_next_step(5, 0), Duration::from_millis(1));
    }
}
