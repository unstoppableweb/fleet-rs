//! The design system's foundations: [`Tokens`] (semantic colour roles) and
//! [`typography`] (Canopy's type scale), plus the [`Theme`] global that resolves
//! them for the current appearance. See `DESIGN.md`.

mod tokens;
pub mod typography;

use std::ops::Deref;

use gpui::{App, Global, WindowAppearance};

pub use tokens::Tokens;
pub use typography::TextStyle;

use gpui::{Pixels, Styled, Window, px};

/// Corner radii (Canopy `--radius-*`, in px).
pub mod radius {
    /// Small tags and compact badges.
    pub const SM: f32 = 4.0;
    /// Controls.
    pub const MD: f32 = 8.0;
    /// Surfaces and settings groups.
    pub const LG: f32 = 12.0;
    /// Sidebar and list rows: between a control and a surface.
    pub const ROW: f32 = 10.0;
}

/// The width of a UI hairline: one device pixel. Retina-class displays resolve
/// a crisp half-pixel stroke (Canopy's `--border-hairline`).
#[must_use]
pub fn hairline(window: &Window) -> Pixels {
    if window.scale_factor() >= 2.0 {
        px(0.5)
    } else {
        px(1.0)
    }
}

/// Hairline borders. GPUI's `border_1` is a fixed 1px; these take the width
/// from [`hairline`]. Colour is set with `border_color`.
pub trait Hairline: Styled + Sized {
    /// A hairline on every edge.
    #[must_use]
    fn hairline(mut self, width: Pixels) -> Self {
        let widths = &mut self.style().border_widths;
        widths.top = Some(width.into());
        widths.right = Some(width.into());
        widths.bottom = Some(width.into());
        widths.left = Some(width.into());
        self
    }

    /// A hairline on the top edge.
    #[must_use]
    fn hairline_t(mut self, width: Pixels) -> Self {
        self.style().border_widths.top = Some(width.into());
        self
    }

    /// A hairline on the bottom edge.
    #[must_use]
    fn hairline_b(mut self, width: Pixels) -> Self {
        self.style().border_widths.bottom = Some(width.into());
        self
    }

    /// A hairline on the left edge.
    #[must_use]
    fn hairline_l(mut self, width: Pixels) -> Self {
        self.style().border_widths.left = Some(width.into());
        self
    }

    /// A hairline on the right edge.
    #[must_use]
    fn hairline_r(mut self, width: Pixels) -> Self {
        self.style().border_widths.right = Some(width.into());
        self
    }
}

impl<T: Styled + Sized> Hairline for T {}

/// Which palette to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ThemeMode {
    /// Follow the OS appearance.
    System,
    /// Always dark.
    #[default]
    Dark,
    /// Always light.
    Light,
}

impl ThemeMode {
    /// Parses a `--theme` argument.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "system" => Some(Self::System),
            "dark" => Some(Self::Dark),
            "light" => Some(Self::Light),
            _ => None,
        }
    }
}

/// The tokens in effect. A GPUI global; read with `cx.global::<Theme>()`.
/// Derefs to [`Tokens`], so `theme.fg_primary` reads a role.
#[derive(Debug, Clone, Copy)]
pub struct Theme {
    /// The requested mode.
    pub mode: ThemeMode,
    /// Whether the resolved palette is dark.
    pub dark: bool,
    tokens: Tokens,
}

impl Deref for Theme {
    type Target = Tokens;

    fn deref(&self) -> &Tokens {
        &self.tokens
    }
}

impl Global for Theme {}

impl Theme {
    /// The dark theme.
    #[must_use]
    pub fn dark(mode: ThemeMode) -> Self {
        Self {
            mode,
            dark: true,
            tokens: Tokens::dark(),
        }
    }

    /// The light theme.
    #[must_use]
    pub fn light(mode: ThemeMode) -> Self {
        Self {
            mode,
            dark: false,
            tokens: Tokens::light(),
        }
    }

    /// Resolves `mode` against the OS appearance.
    #[must_use]
    pub fn resolve(mode: ThemeMode, appearance: WindowAppearance) -> Self {
        match mode {
            ThemeMode::Dark => Self::dark(mode),
            ThemeMode::Light => Self::light(mode),
            ThemeMode::System => match appearance {
                WindowAppearance::Dark | WindowAppearance::VibrantDark => Self::dark(mode),
                WindowAppearance::Light | WindowAppearance::VibrantLight => Self::light(mode),
            },
        }
    }

    /// Flips between dark and light (an explicit choice, not `System`).
    pub fn toggle(cx: &mut App) {
        let next = if cx.global::<Self>().dark {
            Self::light(ThemeMode::Light)
        } else {
            Self::dark(ThemeMode::Dark)
        };
        cx.set_global(next);
        cx.refresh_windows();
    }
}
