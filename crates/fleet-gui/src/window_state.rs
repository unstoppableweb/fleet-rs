//! Per-machine window geometry, stored with the GUI preferences.

use gpui::{App, Bounds, DisplayId, Pixels, Size, Window, WindowBounds, point, px, size};
use serde::{Deserialize, Serialize};

/// The main window's layout floor, also applied to native window resizing.
pub(crate) const MIN_WIDTH: f32 = 800.;
/// The main window's minimum logical height.
pub(crate) const MIN_HEIGHT: f32 = 500.;

/// The native presentation to restore.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowMode {
    /// A movable, resizable window.
    #[default]
    Windowed,
    /// Filled work area, retaining normal geometry.
    Maximized,
    /// Native fullscreen, retaining normal geometry.
    Fullscreen,
}

/// Normal (unmaximized) outer-frame geometry in logical screen pixels.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct NormalBounds {
    /// Left edge.
    pub x: f32,
    /// Top edge.
    pub y: f32,
    /// Width.
    pub width: f32,
    /// Height.
    pub height: f32,
}

impl From<Bounds<Pixels>> for NormalBounds {
    fn from(bounds: Bounds<Pixels>) -> Self {
        Self {
            x: bounds.origin.x.into(),
            y: bounds.origin.y.into(),
            width: bounds.size.width.into(),
            height: bounds.size.height.into(),
        }
    }
}

impl NormalBounds {
    fn bounds(self) -> Bounds<Pixels> {
        Bounds::new(
            point(px(self.x), px(self.y)),
            size(px(self.width), px(self.height)),
        )
    }

    fn valid(self, frame_inset: Size<Pixels>) -> bool {
        [
            self.x,
            self.y,
            self.width,
            self.height,
            self.x + self.width,
            self.y + self.height,
        ]
        .into_iter()
        .all(f32::is_finite)
            && self.width >= MIN_WIDTH + f32::from(frame_inset.width)
            && self.height >= MIN_HEIGHT + f32::from(frame_inset.height)
    }

    fn overlap(self, other: Self) -> f32 {
        ((self.x + self.width).min(other.x + other.width) - self.x.max(other.x)).max(0.)
            * ((self.y + self.height).min(other.y + other.height) - self.y.max(other.y)).max(0.)
    }

    fn clamped(self, area: Self) -> Self {
        let width = self.width.min(area.width);
        let height = self.height.min(area.height);
        Self {
            x: self.x.clamp(area.x, area.x + area.width - width),
            y: self.y.clamp(area.y, area.y + area.height - height),
            width,
            height,
        }
    }
}

/// Restorable main-window state; never stores minimized or occluded state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SavedWindow {
    /// The rectangle to return to when leaving maximized/fullscreen mode.
    pub normal: NormalBounds,
    /// Current presentation.
    pub mode: WindowMode,
    /// Stable GPUI display UUID, when the platform provides one.
    pub display: Option<String>,
}

pub(crate) struct DisplayArea {
    pub id: DisplayId,
    pub uuid: Option<String>,
    pub area: NormalBounds,
}

/// Validates before clamping: geometry wholly off today's screens is unusable.
fn clamp_saved(
    saved: &SavedWindow,
    displays: &[DisplayArea],
    frame_inset: Size<Pixels>,
) -> Option<(SavedWindow, DisplayId)> {
    if !saved.normal.valid(frame_inset) {
        return None;
    }
    let visible = |display: &&DisplayArea| saved.normal.overlap(display.area) > 0.;
    if !displays
        .iter()
        .any(|display| saved.normal.overlap(display.area) > 0.)
    {
        return None;
    }
    let display = displays
        .iter()
        .find(|d| saved.display.is_some() && saved.display == d.uuid)
        .or_else(|| {
            displays.iter().filter(visible).max_by(|a, b| {
                saved
                    .normal
                    .overlap(a.area)
                    .total_cmp(&saved.normal.overlap(b.area))
            })
        })?;
    Some((
        SavedWindow {
            normal: saved.normal.clamped(display.area),
            mode: saved.mode,
            display: display.uuid.clone(),
        },
        display.id,
    ))
}

pub(crate) struct RestoredWindow {
    pub saved: SavedWindow,
    pub display_id: Option<DisplayId>,
    frame_inset: Size<Pixels>,
}

impl RestoredWindow {
    pub(crate) fn bounds(&self) -> WindowBounds {
        let frame = self.saved.normal.bounds();
        // GPUI opens a content rectangle at the saved frame's top-left corner.
        let normal = Bounds::new(
            frame.origin,
            size(
                (frame.size.width - self.frame_inset.width).max(px(1.)),
                (frame.size.height - self.frame_inset.height).max(px(1.)),
            ),
        );
        match self.saved.mode {
            WindowMode::Windowed => WindowBounds::Windowed(normal),
            WindowMode::Maximized => WindowBounds::Maximized(normal),
            WindowMode::Fullscreen => WindowBounds::Fullscreen(normal),
        }
    }
}

pub(crate) fn restore(
    saved: Option<&SavedWindow>,
    frame_inset: Size<Pixels>,
    cx: &App,
) -> RestoredWindow {
    let displays: Vec<_> = cx
        .displays()
        .iter()
        .map(|display| DisplayArea {
            id: display.id(),
            uuid: display.uuid().ok().map(|uuid| uuid.to_string()),
            area: display.visible_bounds().into(),
        })
        .filter(|d| d.area.width > 0. && d.area.height > 0.)
        .collect();
    if let Some((saved, id)) = saved.and_then(|saved| clamp_saved(saved, &displays, frame_inset)) {
        return RestoredWindow {
            saved,
            display_id: Some(id),
            frame_inset,
        };
    }
    let fallback_display = saved
        .and_then(|saved| {
            displays
                .iter()
                .find(|d| saved.display.is_some() && saved.display == d.uuid)
        })
        .and_then(|display| cx.find_display(display.id))
        .or_else(|| cx.primary_display());
    let normal = NormalBounds::from(Bounds::centered(
        fallback_display.as_ref().map(|d| d.id()),
        size(px(1360.), px(860.)) + frame_inset,
        cx,
    ));
    RestoredWindow {
        saved: SavedWindow {
            normal,
            mode: saved.map_or(WindowMode::Windowed, |saved| saved.mode),
            display: fallback_display
                .as_ref()
                .and_then(|d| d.uuid().ok())
                .map(|uuid| uuid.to_string()),
        },
        display_id: fallback_display.map(|d| d.id()),
        frame_inset,
    }
}

/// GPUI does not expose the decorations its macOS constructor adds to content.
/// Query the same native style once at startup, without creating a window.
#[cfg_attr(
    not(target_os = "macos"),
    expect(
        clippy::unnecessary_wraps,
        reason = "macOS queries MainThreadMarker and can return None"
    )
)]
pub(crate) fn native_frame_inset() -> Option<Size<Pixels>> {
    #[cfg(target_os = "macos")]
    {
        use objc2::MainThreadMarker;
        use objc2_app_kit::{NSWindow, NSWindowStyleMask};
        use objc2_foundation::{NSPoint, NSRect, NSSize};

        let marker = MainThreadMarker::new()?;
        // Matches GPUI's normal, resizable window with an opaque title bar.
        let style = NSWindowStyleMask::Titled
            | NSWindowStyleMask::Closable
            | NSWindowStyleMask::Resizable
            | NSWindowStyleMask::Miniaturizable;
        let content = NSRect::new(NSPoint::new(0., 0.), NSSize::new(1000., 1000.));
        let frame = NSWindow::frameRectForContentRect_styleMask(content, style, marker);
        Some(size(
            (frame.size.width - content.size.width).into(),
            (frame.size.height - content.size.height).into(),
        ))
    }
    #[cfg(not(target_os = "macos"))]
    Some(Size::default())
}

pub(crate) fn capture(window: &Window, cx: &App, previous: Option<&SavedWindow>) -> SavedWindow {
    let native = window.window_bounds();
    let (mode, normal) = capture_geometry(native, window.is_maximized(), window.bounds(), previous);
    SavedWindow {
        normal,
        mode,
        display: window
            .display(cx)
            .and_then(|d| d.uuid().ok())
            .map(|uuid| uuid.to_string()),
    }
}

fn capture_geometry(
    native: WindowBounds,
    maximized: bool,
    bounds: Bounds<Pixels>,
    previous: Option<&SavedWindow>,
) -> (WindowMode, NormalBounds) {
    let mode = if matches!(native, WindowBounds::Fullscreen(_)) {
        WindowMode::Fullscreen
    } else if maximized || matches!(native, WindowBounds::Maximized(_)) {
        WindowMode::Maximized
    } else {
        WindowMode::Windowed
    };
    // macOS reports Windowed(maximized_rect), unlike the other backends.
    let normal = if mode == WindowMode::Windowed {
        bounds.into()
    } else {
        previous.map_or_else(|| native.get_bounds().into(), |p| p.normal)
    };
    (mode, normal)
}

#[cfg(test)]
mod tests;

/// Checks startup geometry through GPUI's test platform; creates no native window.
///
/// # Errors
/// Returns an error if saved geometry does not reach the opened headless window.
#[cfg(feature = "headless")]
pub fn run_headless_check() -> anyhow::Result<()> {
    use gpui::{AppContext as _, Context, HeadlessAppContext, IntoElement, Render, WindowOptions};

    struct Root;
    impl Render for Root {
        fn render(&mut self, _: &mut Window, _: &mut Context<'_, Self>) -> impl IntoElement {
            gpui::div()
        }
    }
    let mut cx = HeadlessAppContext::new(gpui_platform::current_platform(true).text_system());
    #[cfg(target_os = "macos")]
    anyhow::ensure!(
        native_frame_inset().is_some_and(|inset| inset.height > px(0.)),
        "native opaque title-bar measurement unavailable"
    );
    let prefs: crate::prefs::Prefs = serde_json::from_str(
        r#"{"window":{"normal":{"x":80,"y":90,"width":1024,"height":700},"mode":"windowed","display":null}}"#,
    )?;
    cx.update(|cx| -> anyhow::Result<()> {
        let restored = restore(prefs.window.as_ref(), Size::default(), cx);
        let expected = Bounds::new(point(px(80.), px(90.)), size(px(1024.), px(700.)));
        anyhow::ensure!(
            restored.bounds() == WindowBounds::Windowed(expected),
            "saved geometry not restored"
        );
        let handle = cx.open_window(
            WindowOptions {
                window_bounds: Some(restored.bounds()),
                display_id: restored.display_id,
                show: false,
                focus: false,
                ..WindowOptions::default()
            },
            |_, cx| cx.new(|_| Root),
        )?;
        handle.update(cx, |_, window, _| {
            anyhow::ensure!(
                window.bounds() == expected,
                "headless window ignored restored bounds"
            );
            Ok(())
        })??;
        let fallback = restore(None, Size::default(), cx);
        anyhow::ensure!(
            fallback.bounds().get_bounds().size == size(px(1360.), px(860.)),
            "default geometry changed"
        );
        Ok(())
    })
}
