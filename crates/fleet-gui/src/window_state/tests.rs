use super::*;
use crate::prefs::{Prefs, ThemePref};
use fleet_test_tempdir as tempfile;

fn rect(x: f32, y: f32, width: f32, height: f32) -> NormalBounds {
    NormalBounds {
        x,
        y,
        width,
        height,
    }
}

fn display(id: u64, area: NormalBounds) -> DisplayArea {
    DisplayArea {
        id: DisplayId::new(id),
        uuid: Some(format!("display-{id}")),
        area,
    }
}

fn saved(normal: NormalBounds) -> SavedWindow {
    SavedWindow {
        normal,
        mode: WindowMode::Windowed,
        display: Some("display-1".into()),
    }
}

#[test]
fn geometry_and_each_mode_round_trip_with_settings() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = crate::prefs::path_in(dir.path());
    for mode in [
        WindowMode::Windowed,
        WindowMode::Maximized,
        WindowMode::Fullscreen,
    ] {
        let mut window = saved(rect(-1500., 50., 1200., 800.));
        window.mode = mode;
        let prefs = Prefs {
            theme: Some(ThemePref::Dark),
            last_open_app: Some("cursor".into()),
            window: Some(window),
            ..Prefs::default()
        };
        prefs.save(&path).expect("save");
        assert_eq!(Prefs::load(&path).expect("load"), prefs);
    }
    assert!(Prefs::load(&path).expect("load").window.is_some());
    assert_eq!(
        serde_json::from_str::<Prefs>("{}")
            .expect("old file")
            .window,
        None
    );
}

#[test]
fn corrupt_geometry_and_corrupt_json_fall_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = crate::prefs::path_in(dir.path());
    for json in ["{broken", r#"{"window":{"normal":"bad"}}"#] {
        std::fs::write(&path, json).expect("write");
        assert!(Prefs::load_or_default(&path).window.is_none());
    }
    let displays = [display(1, rect(0., 24., 1920., 1030.))];
    for normal in [
        rect(1., 24., 799., 700.),
        rect(1., 24., 1000., 499.),
        rect(f32::NAN, 24., 1000., 700.),
        rect(1., 24., f32::INFINITY, 700.),
    ] {
        assert!(
            clamp_saved(&saved(normal), &displays, Size::default()).is_none(),
            "{normal:?}"
        );
    }
}

#[test]
fn off_every_screen_and_missing_display_fall_back() {
    let displays = [display(1, rect(0., 24., 1920., 1030.))];
    let mut state = saved(rect(2400., 100., 1000., 700.));
    assert!(clamp_saved(&state, &displays, Size::default()).is_none());
    state.display = Some("unplugged".into());
    assert!(clamp_saved(&state, &displays, Size::default()).is_none());
    assert!(clamp_saved(&state, &[], Size::default()).is_none());
}

#[test]
fn partial_bounds_fit_work_area_without_covering_dock_or_menu() {
    let displays = [display(1, rect(0., 24., 1920., 1030.))];
    for (normal, expected) in [
        (
            rect(1500., 800., 1000., 700.),
            rect(920., 354., 1000., 700.),
        ),
        (rect(-200., -100., 1000., 700.), rect(0., 24., 1000., 700.)),
        (rect(100., 100., 2500., 1500.), rect(0., 24., 1920., 1030.)),
    ] {
        let mut state = saved(normal);
        state.mode = WindowMode::Maximized;
        let (restored, id) = clamp_saved(&state, &displays, Size::default()).expect("visible");
        assert_eq!(restored.normal, expected);
        assert_eq!(restored.mode, WindowMode::Maximized);
        assert_eq!(id, DisplayId::new(1));
    }
}

#[test]
fn missing_display_uses_visible_overlap_and_negative_coordinates_work() {
    let displays = [
        display(1, rect(0., 24., 1920., 1030.)),
        display(2, rect(-1920., 0., 1920., 1080.)),
    ];
    let mut state = saved(rect(-1800., 40., 1200., 800.));
    state.display = Some("unplugged".into());
    let (restored, id) =
        clamp_saved(&state, &displays, Size::default()).expect("visible on second display");
    assert_eq!(restored.normal, state.normal);
    assert_eq!(restored.display.as_deref(), Some("display-2"));
    assert_eq!(id, DisplayId::new(2));
}

#[test]
fn stable_display_wins_when_maximized_window_moved_from_its_normal_display() {
    let displays = [
        display(1, rect(0., 24., 1920., 1030.)),
        display(2, rect(-1920., 0., 1920., 1080.)),
    ];
    let mut state = saved(rect(100., 50., 1200., 800.));
    state.display = Some("display-2".into());
    state.mode = WindowMode::Maximized;
    let (restored, id) = clamp_saved(&state, &displays, Size::default()).expect("visible");
    assert_eq!(id, DisplayId::new(2));
    assert_eq!(restored.normal, rect(-1200., 50., 1200., 800.));
}

#[test]
fn maximize_and_fullscreen_retain_normal_bounds_until_unmaximized() {
    let previous = saved(rect(80., 90., 1024., 700.));
    let filled = rect(0., 24., 1920., 1030.).bounds();
    for (native, maximized, expected) in [
        (WindowBounds::Windowed(filled), true, WindowMode::Maximized),
        (
            WindowBounds::Maximized(previous.normal.bounds()),
            true,
            WindowMode::Maximized,
        ),
        (
            WindowBounds::Fullscreen(filled),
            false,
            WindowMode::Fullscreen,
        ),
    ] {
        assert_eq!(
            capture_geometry(native, maximized, filled, Some(&previous)),
            (expected, previous.normal)
        );
    }
    let resized = rect(120., 150., 1100., 750.);
    assert_eq!(
        capture_geometry(
            WindowBounds::Windowed(resized.bounds()),
            false,
            resized.bounds(),
            Some(&previous)
        ),
        (WindowMode::Windowed, resized)
    );
}

#[test]
fn title_bar_does_not_grow_the_window_across_restarts_or_overflow_the_work_area() {
    let inset = size(px(0.), px(28.));
    let displays = [display(1, rect(0., 24., 1920., 1030.))];
    let mut state = saved(rect(80., 90., 1024., 728.));
    for _ in 0..10 {
        let (saved, id) = clamp_saved(&state, &displays, inset).expect("usable frame");
        let restored = RestoredWindow {
            saved,
            display_id: Some(id),
            frame_inset: inset,
        };
        let content = restored.bounds().get_bounds();
        assert_eq!(content.size, size(px(1024.), px(700.)));
        // Model macOS's initWithContentRect: adding its title bar to the frame.
        let actual_frame = Bounds::new(content.origin, content.size + inset);
        let (mode, normal) = capture_geometry(
            WindowBounds::Windowed(actual_frame),
            false,
            actual_frame,
            Some(&state),
        );
        state = SavedWindow {
            normal,
            mode,
            display: state.display,
        };
        assert_eq!(state.normal, rect(80., 90., 1024., 728.));
    }
    state.normal = rect(100., 100., 2500., 1500.);
    let (saved, id) = clamp_saved(&state, &displays, inset).expect("clamped frame");
    let restored = RestoredWindow {
        saved,
        display_id: Some(id),
        frame_inset: inset,
    };
    let content = restored.bounds().get_bounds();
    assert_eq!(content.origin, point(px(0.), px(24.)));
    assert_eq!(content.size + inset, size(px(1920.), px(1030.)));
    state.normal = rect(80., 90., 1024., 500.);
    assert!(
        clamp_saved(&state, &displays, inset).is_none(),
        "minimum applies to content, not the frame"
    );
}
