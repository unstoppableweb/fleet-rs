//! Event-driven geometry capture: no render hooks, polling or idle wakes.

use std::time::Duration;

use gpui::{App, Context, Entity, Task, Window};

use super::AppState;
use crate::window_state;

impl AppState {
    pub(crate) fn track_window(state: &Entity<Self>, window: &mut Window, cx: &mut App) {
        state.update(cx, |_, cx| {
            cx.observe_window_bounds(window, |state, window, cx| {
                if !state.capture_window(window, cx) {
                    return;
                }
                // Restart one trailing timer. Capturing is cheap; only disk I/O waits.
                state.window_save = Some(cx.spawn(async |this, cx| {
                    cx.background_executor()
                        .timer(Duration::from_millis(500))
                        .await;
                    this.update(cx, |state, cx| {
                        state.window_save.take();
                        state.persist_prefs(cx);
                    })
                    .ok();
                }));
            })
            .detach();
        });
        let on_close = state.clone();
        window.on_window_should_close(cx, move |window, cx| {
            on_close.update(cx, |state, cx| {
                state.capture_window(window, cx);
            });
            true
        });
        // Retain the state until quit, including after the last window closes.
        let state = state.clone();
        let handle = window.window_handle();
        cx.on_app_quit(move |cx| {
            handle
                .update(cx, |_, window, cx| {
                    state.update(cx, |state, cx| {
                        state.capture_window(window, cx);
                    });
                })
                .ok();
            state.update(cx, Self::flush_preferences)
        })
        .detach();
    }

    fn capture_window(&mut self, window: &Window, cx: &App) -> bool {
        let saved = window_state::capture(window, cx, self.settings.prefs.prefs().window.as_ref());
        self.settings.prefs.set_window(saved)
    }

    fn flush_preferences(&mut self, cx: &mut Context<'_, Self>) -> Task<()> {
        self.window_save.take();
        self.prefs_quitting = true;
        self.prefs_resave = false;
        let pending = self.prefs_write.take();
        let prefs = self.settings.prefs.prefs().clone();
        let path = self.settings.prefs.path().map(std::path::Path::to_owned);
        cx.background_executor().spawn(async move {
            // An older Settings or geometry write must finish before this snapshot.
            if let Some(pending) = pending {
                let _ = pending.await;
            }
            if let Some(path) = path
                && let Err(error) = prefs.save(&path)
            {
                tracing::warn!(%error, "failed to save GUI preferences on quit");
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    use super::*;
    use crate::bridge::{MAILBOX_CAPACITY, Mailbox};
    use crate::model::{ExpandDefaults, PrefsState};
    use crate::prefs::{Locks, Prefs, ThemePref};
    use crate::theme::ThemeMode;
    use gpui::{AppContext as _, Context, IntoElement, Render, TestAppContext, px, size};

    struct Root;
    impl Render for Root {
        fn render(&mut self, _: &mut Window, _: &mut Context<'_, Self>) -> impl IntoElement {
            gpui::div()
        }
    }

    fn state(cx: &mut TestAppContext, path: std::path::PathBuf) -> Entity<AppState> {
        cx.new(|cx| {
            let mut state = AppState::new(
                cx,
                Mailbox::new(MAILBOX_CAPACITY),
                ExpandDefaults::default(),
                true,
            );
            state.settings.prefs = PrefsState::new(
                Prefs::default(),
                Locks::default(),
                ThemeMode::Dark,
                Some(path),
            );
            state
        })
    }

    #[gpui::test]
    fn window_state_resize_saves_only_after_the_last_event(cx: &mut TestAppContext) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = crate::prefs::path_in(dir.path());
        let state = state(cx, path.clone());
        let notifies = std::rc::Rc::new(std::cell::Cell::new(0));
        let observed = notifies.clone();
        cx.update(|cx| {
            cx.observe(&state, move |_, _| observed.set(observed.get() + 1))
                .detach();
        });
        let window = cx.open_window(size(px(1000.), px(700.)), |window, cx| {
            AppState::track_window(&state, window, cx);
            Root
        });
        cx.simulate_window_resize(window.into(), size(px(1100.), px(750.)));
        cx.run_until_parked();
        cx.executor().advance_clock(Duration::from_millis(400));
        cx.run_until_parked();
        assert!(!path.exists(), "no eager write");
        cx.simulate_window_resize(window.into(), size(px(1200.), px(800.)));
        cx.run_until_parked();
        cx.executor().advance_clock(Duration::from_millis(400));
        cx.run_until_parked();
        assert!(!path.exists(), "second resize resets the timer");
        cx.executor().advance_clock(Duration::from_millis(100));
        cx.run_until_parked();
        let saved = Prefs::load(&path).expect("load").window.expect("geometry");
        assert_eq!(saved.normal.width, 1200.);
        assert_eq!(saved.normal.height, 800.);
        assert_eq!(
            notifies.get(),
            0,
            "geometry persistence must not request idle frames"
        );
        // Quit before the next debounce expires, with the temporary home still alive.
        cx.simulate_window_resize(window.into(), size(px(1300.), px(820.)));
        cx.run_until_parked();
        cx.update(App::shutdown);
        let final_state = Prefs::load(&path)
            .expect("quit flush")
            .window
            .expect("geometry");
        assert_eq!(final_state.normal.width, 1300.);
        assert_eq!(final_state.normal.height, 820.);
    }

    #[gpui::test]
    async fn window_state_quit_flush_follows_pending_settings_write(cx: &mut TestAppContext) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = crate::prefs::path_in(dir.path());
        let state = state(cx, path.clone());
        let flush = state.update(cx, |state, cx| {
            state.settings.prefs.set_theme(ThemeMode::Light);
            state.persist_prefs(cx);
            // This change arrives while the older write is in flight.
            state.settings.prefs.set_theme(ThemeMode::Dark);
            state.flush_preferences(cx)
        });
        flush.await;
        cx.run_until_parked();
        let saved = Prefs::load(&path).expect("load");
        assert_eq!(saved.theme, Some(ThemePref::Dark));
    }
}
