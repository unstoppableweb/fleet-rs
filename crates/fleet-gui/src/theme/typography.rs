//! Canopy's type scale: Inter for UI, `JetBrains Mono` for identifiers, two
//! weights (400 and 450). Views set text through [`TextStyle`], never with raw
//! sizes or weights.

use std::sync::{Arc, LazyLock};

use gpui::{FontFeatures, FontWeight, Styled, px};

/// The UI family.
pub const SANS: &str = "Inter";
/// The family for code, paths, ids, branches and timestamps.
pub const MONO: &str = "JetBrains Mono";

/// Body weight.
pub const NORMAL: FontWeight = FontWeight(400.0);
/// Quiet UI emphasis. Canopy maps `font-medium` and `font-semibold` here.
pub const MEDIUM: FontWeight = FontWeight(450.0);

/// Canopy's scale as `(size, line height)` in px.
pub mod scale {
    /// Page titles (`text-xl`): 20 / 28.
    pub const TITLE: (f32, f32) = (20.0, 28.0);
    /// Larger body (`text-m`): 16 / 24.
    pub const M: (f32, f32) = (16.0, 24.0);
    /// Default body (`text-s`): 14 / 20.
    pub const S: (f32, f32) = (14.0, 20.0);
    /// Dense rows, toolbars, settings controls (`text-xs`): 13 / 18.
    pub const XS: (f32, f32) = (13.0, 18.0);
    /// Badge labels (`text-2xs`): 11 / 12.
    pub const XXS: (f32, f32) = (11.0, 12.0);
    /// Count on an icon (`text-3xs`): 10 / 14.
    pub const XXXS: (f32, f32) = (10.0, 14.0);
}

/// Text styling from the scale.
pub trait TextStyle: Styled + Sized {
    /// 20 / 28, for page titles only ([`PageHeader`](crate::ui::PageHeader)).
    #[must_use]
    fn type_title(self) -> Self {
        let (size, line) = scale::TITLE;
        self.text_size(px(size)).line_height(px(line))
    }

    /// 16 / 24.
    #[must_use]
    fn type_m(self) -> Self {
        let (size, line) = scale::M;
        self.text_size(px(size)).line_height(px(line))
    }

    /// 14 / 20, the default body size.
    #[must_use]
    fn type_s(self) -> Self {
        let (size, line) = scale::S;
        self.text_size(px(size)).line_height(px(line))
    }

    /// 13 / 18, dense rows and toolbars.
    #[must_use]
    fn type_xs(self) -> Self {
        let (size, line) = scale::XS;
        self.text_size(px(size)).line_height(px(line))
    }

    /// 11 / 12, badge labels and trailing row labels.
    #[must_use]
    fn type_2xs(self) -> Self {
        let (size, line) = scale::XXS;
        self.text_size(px(size)).line_height(px(line))
    }

    /// 10 / 14, a count on an icon.
    #[must_use]
    fn type_3xs(self) -> Self {
        let (size, line) = scale::XXXS;
        self.text_size(px(size)).line_height(px(line))
    }

    /// Weight 450.
    #[must_use]
    fn medium(self) -> Self {
        self.font_weight(MEDIUM)
    }

    /// `JetBrains Mono`, for an identifier cell only.
    #[must_use]
    fn mono(self) -> Self {
        self.font_family(MONO)
    }

    /// Tabular figures, for numbers that change in place or stack in a column.
    #[must_use]
    fn tabular(self) -> Self {
        static TNUM: LazyLock<FontFeatures> =
            LazyLock::new(|| FontFeatures(Arc::new(vec![("tnum".to_owned(), 1)])));
        self.font_features(TNUM.clone())
    }
}

impl<T: Styled + Sized> TextStyle for T {}
