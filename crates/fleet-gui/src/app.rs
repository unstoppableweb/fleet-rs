//! Application setup: globals, bridge, window, actions.
//!
//! This opens a real on-screen window. Humans run it; agents and CI never do
//! (see `AGENTS.md`): they use [`crate::headless`] (`--features headless`).

use std::time::Duration;

use fleet_client::{Paths, SpawnOptions};
use gpui::{App, AppContext as _, Menu, MenuItem, TitlebarOptions, WindowOptions, px, size};

use crate::actions::{
    self, AddProject, ImportFromCanopy, OpenSettings, Quit, Refresh, ToggleTheme,
};
use crate::assets::{self, Assets};
use crate::bridge::{Bridge, Mode};
use crate::config::Config;
use crate::model::{DaemonPaths, ExpandDefaults, PrefsState, SettingsModel};
use crate::perf::Perf;
use crate::prefs::{self, Effective, Locks, Prefs};
use crate::state::AppState;
use crate::theme::Theme;
use crate::views::Workspace;

/// How often frame statistics are logged.
const REPORT_EVERY: Duration = Duration::from_secs(5);

/// Runs the app until it quits. Opens a window; agents must not call this.
pub fn run(config: Config, build_id: &'static str) {
    gpui_platform::application()
        .with_assets(Assets)
        .run(move |cx: &mut App| start(&config, build_id, cx));
}

fn start(config: &Config, build_id: &'static str, cx: &mut App) {
    crate::app_icon::install();
    gpui_tokio::init(cx);
    if let Err(error) = assets::load_fonts(cx) {
        tracing::warn!(%error, "bundled fonts failed to load; falling back to system fonts");
    }
    // The app's own preferences (Settings > General), under what the launch
    // flags and the environment fix. Nothing is read or written in the demo.
    let demo = config.demo.is_some();
    let paths = Paths::resolve(config.home.as_deref());
    let prefs_path = (!demo).then(|| prefs::path_in(&paths.home));
    let mut saved = prefs_path
        .as_deref()
        .map(Prefs::load_or_default)
        .unwrap_or_default();
    // The scripted harness is for developing fleet: a launch option, or demo.
    let locks = Locks {
        theme: config.theme_explicit,
        // GPUI does not read the OS setting yet; honour the explicit opt-out.
        reduce_motion: Locks::reduce_motion_from_env(
            std::env::var_os("FLEET_REDUCE_MOTION").as_deref(),
        ),
        dev_harnesses: demo
            || config.dev_harnesses
            || crate::config::dev_harnesses_from_env(
                std::env::var_os(crate::config::DEV_HARNESSES_ENV).as_deref(),
            ),
    };
    let effective = Effective::resolve(&saved, locks, config.theme);
    cx.set_reduce_motion(effective.reduce_motion);
    cx.set_global(Theme::resolve(effective.theme, cx.window_appearance()));
    cx.set_global(Perf::new());
    cx.set_global(crate::clock::Clock::new(cx));
    // A clicked transcript link opens in the user's default browser.
    crate::opener::set_opener(cx, crate::opener::NativeOpener);

    let defaults = ExpandDefaults {
        projects: !config.collapsed,
        worktrees: !config.collapsed,
    };
    let mode = match config.demo {
        Some(sessions) => Mode::Demo {
            sessions,
            events_per_sec: config.events_per_sec,
        },
        None => Mode::Live {
            build_id,
            paths: paths.clone(),
            spawn: SpawnOptions::default(),
        },
    };
    let bridge = Bridge::start(cx, mode, defaults);
    let mailbox = bridge.mailbox();
    cx.set_global(bridge);

    actions::bind_keys(cx);
    cx.on_action(|_: &Quit, cx| {
        cx.global::<Perf>().report_total();
        cx.quit();
    });
    cx.on_action(|_: &ToggleTheme, cx| Theme::toggle(cx));
    cx.on_action(|_: &Refresh, cx| cx.global::<Bridge>().refresh());
    cx.set_menus(vec![Menu {
        name: "fleet".into(),
        items: vec![
            MenuItem::action("Add Project\u{2026}", AddProject),
            MenuItem::action("Import from Canopy\u{2026}", ImportFromCanopy),
            MenuItem::separator(),
            MenuItem::action("Settings\u{2026}", OpenSettings),
            MenuItem::separator(),
            MenuItem::action("Refresh", Refresh),
            MenuItem::action("Toggle Theme", ToggleTheme),
            MenuItem::separator(),
            MenuItem::action("Quit", Quit),
        ],
        disabled: false,
    }]);

    // Closing the window quits (macOS keeps apps alive by default).
    cx.on_window_closed(|cx, _| {
        if cx.windows().is_empty() {
            cx.global::<Perf>().report_total();
            cx.quit();
        }
    })
    .detach();

    let select = config.select;
    let daemon_paths = (!demo).then(|| DaemonPaths::under(&paths.home));
    let Some(frame_inset) = crate::window_state::native_frame_inset() else {
        tracing::error!("window geometry requires the main thread");
        cx.quit();
        return;
    };
    let restored = crate::window_state::restore(saved.window.as_ref(), frame_inset, cx);
    let window_bounds = restored.bounds();
    let display_id = restored.display_id;
    let minimum = window_bounds.get_bounds().size.min(&size(
        px(crate::window_state::MIN_WIDTH),
        px(crate::window_state::MIN_HEIGHT),
    ));
    saved.window = Some(restored.saved);
    let settings = SettingsModel::new(
        PrefsState::new(saved, locks, config.theme, prefs_path),
        daemon_paths,
    );
    let mut settings = Some(settings);
    let opened = cx.open_window(
        WindowOptions {
            window_bounds: Some(window_bounds),
            display_id,
            window_min_size: Some(minimum),
            titlebar: Some(TitlebarOptions {
                title: Some(if demo { "fleet (demo)" } else { "fleet" }.into()),
                ..TitlebarOptions::default()
            }),
            ..WindowOptions::default()
        },
        move |window, cx| {
            let select = select;
            let state = cx.new(|cx| {
                let mut state = AppState::new(cx, mailbox, defaults, demo);
                state.dev_harnesses = effective.dev_harnesses;
                if !demo {
                    state.open_in = crate::open_in::OpenIn::new(std::sync::Arc::new(
                        crate::open_in::NativeApps,
                    ));
                    state.detect_open_apps(cx);
                }
                if let Some(settings) = settings.take() {
                    state.settings = settings;
                }
                if let Some(ix) = select {
                    state.select_initially(ix);
                }
                state
            });
            if !demo {
                AppState::track_window(&state, window, cx);
            }
            cx.new(|cx| Workspace::new(state, window, cx))
        },
    );
    if let Err(error) = opened {
        tracing::error!(%error, "failed to open window");
        cx.quit();
        return;
    }

    // Periodic frame statistics.
    cx.spawn(async move |cx| {
        loop {
            cx.background_executor().timer(REPORT_EVERY).await;
            cx.update(|cx| cx.global::<Perf>().report());
        }
    })
    .detach();

    if let Some(after) = config.exit_after {
        cx.spawn(async move |cx| {
            cx.background_executor().timer(after).await;
            cx.update(|cx| {
                cx.global::<Perf>().report_total();
                cx.quit();
            });
        })
        .detach();
    }
    cx.activate(true);
}
