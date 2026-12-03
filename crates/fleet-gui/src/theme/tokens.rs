//! Semantic colour roles.
//!
//! Adapts Canopy's generated default theme role for role, with softer dark ink
//! and a raised dark surface ladder. Views read roles only: never a hex value,
//! never a primitive. The source commit and mapping table live in
//! `docs/design/colors.md`; keep both in step.
//!
//! Naming follows Canopy's utilities: `bg_*` surfaces and fills, `fg_*` ink,
//! `line_*` borders, `overlay_*` translucent layers. Hover is [`Tokens::bg_subtle`],
//! selection is [`Tokens::bg_muted`].

#![expect(
    clippy::mistyped_literal_suffixes,
    reason = "hex literals are RGB byte triplets, not integer suffixes"
)]

use fleet_core::group::GroupColor;
use gpui::{Hsla, rgb};

/// The resolved colour roles of one appearance.
#[derive(Debug, Clone, Copy)]
pub struct Tokens {
    /// Deepest surface: the sidebar rail (`bg-depth`, aliased `bg-sidebar`).
    pub bg_depth: Hsla,
    /// The page surface (`bg-base`).
    pub bg_base: Hsla,
    /// First raised step (`bg-primary`, aliased `bg-card`).
    pub bg_primary: Hsla,
    /// Second raised step (`bg-secondary`, aliased `bg-popover`).
    pub bg_secondary: Hsla,
    /// Third raised step.
    pub bg_tertiary: Hsla,
    /// Fourth raised step: the secondary button and control surface.
    pub bg_quaternary: Hsla,
    /// Hover over a page surface (translucent).
    pub bg_subtle: Hsla,
    /// Selected row and neutral badge fill (translucent; `bg-selected` is the same).
    pub bg_muted: Hsla,
    /// Disabled control fill.
    pub bg_disabled: Hsla,
    /// The reversed surface (tooltips in light mode).
    pub bg_inverse: Hsla,

    /// Primary content.
    pub fg_primary: Hsla,
    /// Supporting text, one step down.
    pub fg_secondary: Hsla,
    /// Explanation after a state on the same line.
    pub fg_tertiary: Hsla,
    /// A count beside a label, trailing shortcut glyphs.
    pub fg_quaternary: Hsla,
    /// Disabled ink.
    pub fg_disabled: Hsla,
    /// Ink on a solid intent fill.
    pub fg_emphasis: Hsla,
    /// Accent ink for an accent action.
    pub fg_accent: Hsla,
    /// Destructive ink.
    pub fg_destructive: Hsla,
    /// Warning ink (Canopy `attention`: waiting on you).
    pub fg_warning: Hsla,
    /// Success ink (Canopy `positive`).
    pub fg_success: Hsla,
    /// Special ink (merged, purple).
    pub fg_special: Hsla,
    /// Info ink (blue; fixed in every theme).
    pub fg_info: Hsla,
    /// Destructive ink for text of 11px and below.
    pub fg_destructive_strong: Hsla,
    /// Warning ink for text of 11px and below.
    pub fg_warning_strong: Hsla,
    /// Success ink for text of 11px and below.
    pub fg_success_strong: Hsla,
    /// Special ink for text of 11px and below.
    pub fg_special_strong: Hsla,

    /// Default border or divider.
    pub line_base: Hsla,
    /// The hairline of a raised control.
    pub line_secondary: Hsla,
    /// A selected edge.
    pub line_selected: Hsla,
    /// The keyboard focus ring.
    pub line_focus: Hsla,
    /// Accent edge: the selected-tab underline.
    pub line_accent: Hsla,
    /// Destructive edge.
    pub line_destructive: Hsla,
    /// Warning edge.
    pub line_warning: Hsla,
    /// Success edge.
    pub line_success: Hsla,

    /// Solid accent: the one primary action.
    pub bg_accent: Hsla,
    /// Accent fill on hover.
    pub bg_accent_hover: Hsla,
    /// Tinted accent surface.
    pub bg_accent_subtle: Hsla,
    /// Solid destructive.
    pub bg_destructive: Hsla,
    /// Destructive fill on hover.
    pub bg_destructive_hover: Hsla,
    /// Tinted destructive surface.
    pub bg_destructive_subtle: Hsla,
    /// Tinted success surface (badge fill).
    pub bg_success_subtle: Hsla,
    /// Tinted warning surface (badge fill).
    pub bg_warning_subtle: Hsla,
    /// Tinted info surface (badge fill).
    pub bg_info_subtle: Hsla,
    /// Tinted special surface (badge fill).
    pub bg_special_subtle: Hsla,

    /// Modal and drawer backdrop.
    pub overlay_scrim: Hsla,

    /// A worktree group's color (Canopy `categorical-1..6`), indexed like
    /// [`GroupColor::PALETTE`] after `neutral`. Read through
    /// [`Tokens::group_color`].
    pub categorical: [Hsla; 6],
}

impl Tokens {
    /// The ink of a worktree group's color: its rail, swatch and dot.
    /// `neutral`, and a color newer than this build, are the quiet gray.
    #[must_use]
    pub fn group_color(&self, color: GroupColor) -> Hsla {
        match GroupColor::PALETTE.iter().position(|c| *c == color) {
            Some(slot @ 1..) => self.categorical[slot - 1],
            _ => self.fg_tertiary,
        }
    }
}

/// `hex` with an explicit alpha.
fn with_alpha(hex: u32, alpha: f32) -> Hsla {
    let mut c: Hsla = rgb(hex).into();
    c.a = alpha;
    c
}

/// An opaque colour.
fn solid(hex: u32) -> Hsla {
    rgb(hex).into()
}

/// Black at `alpha` (light-mode translucent layers).
fn black(alpha: f32) -> Hsla {
    with_alpha(0x00_00_00, alpha)
}

/// White at `alpha` (dark-mode translucent layers).
fn white(alpha: f32) -> Hsla {
    with_alpha(0xff_ff_ff, alpha)
}

impl Tokens {
    /// Canopy's default theme, calibrated for a softer dark appearance.
    #[must_use]
    pub fn dark() -> Self {
        // Primitives used by the roles below (Canopy `--primitive-*`).
        let accent_550 = 0x05_88_13;
        let accent_300 = 0x61_bb_5f;
        let red_550 = 0xd8_03_18;
        let red_300 = 0xff_73_67;
        let orange_350 = 0xe2_85_30;
        let green_300 = 0x70_ba_55;
        let purple_300 = 0xac_82_ff;
        let blue_300 = 0x67_9b_ff;
        Self {
            // One Canopy elevation step up, continuing the last 8/255 step.
            bg_depth: solid(0x0b_0b_0b),
            bg_base: solid(0x10_10_10),
            bg_primary: solid(0x16_16_16),
            bg_secondary: solid(0x1e_1e_1e),
            bg_tertiary: solid(0x26_26_26),
            bg_quaternary: solid(0x2e_2e_2e),
            bg_subtle: white(0.065),
            bg_muted: white(0.105),
            // Keep a disabled filled button raised above a dialog surface.
            bg_disabled: solid(0x25_25_24),
            bg_inverse: solid(0xff_ff_ff),

            // Canopy's primary/80 over its original #0B0B0B page, resolved
            // once to opaque ink so it stays steady across raised surfaces.
            fg_primary: solid(0xce_ce_ce),
            fg_secondary: solid(0xb7_b7_b6),
            fg_tertiary: solid(0x8c_8c_8b),
            fg_quaternary: solid(0x63_63_62),
            fg_disabled: solid(0x5e_5e_5d),
            fg_emphasis: solid(0xff_ff_ff),
            fg_accent: solid(accent_300),
            fg_destructive: solid(red_300),
            fg_warning: solid(orange_350),
            fg_success: solid(green_300),
            fg_special: solid(purple_300),
            fg_info: solid(blue_300),
            // Dark mode keeps the intent inks, which already carry 4.5:1.
            fg_destructive_strong: solid(red_300),
            fg_warning_strong: solid(orange_350),
            fg_success_strong: solid(green_300),
            fg_special_strong: solid(purple_300),

            line_base: white(0.138),
            line_secondary: white(0.128),
            line_selected: solid(0x93_93_92),
            line_focus: solid(0x65_bd_63),
            line_accent: with_alpha(accent_300, 0.64),
            line_destructive: with_alpha(red_300, 0.64),
            line_warning: with_alpha(orange_350, 0.64),
            line_success: with_alpha(green_300, 0.64),

            bg_accent: solid(accent_550),
            bg_accent_hover: solid(0x00_7a_00),
            bg_accent_subtle: with_alpha(accent_300, 0.16),
            bg_destructive: solid(red_550),
            bg_destructive_hover: solid(0xc7_00_02),
            bg_destructive_subtle: with_alpha(red_300, 0.16),
            bg_success_subtle: with_alpha(green_300, 0.16),
            bg_warning_subtle: with_alpha(orange_350, 0.16),
            bg_info_subtle: with_alpha(blue_300, 0.16),
            bg_special_subtle: with_alpha(purple_300, 0.16),

            overlay_scrim: black(0.64),

            // Blue, purple, pink, orange, green, teal: the intent inks where
            // they exist, so a group reads in the app's own hues.
            categorical: [
                solid(blue_300),
                solid(purple_300),
                solid(0xf0_72_9f),
                solid(orange_350),
                solid(green_300),
                solid(0x3f_b8_b0),
            ],
        }
    }

    /// Canopy's default theme, light.
    #[must_use]
    pub fn light() -> Self {
        let accent_550 = 0x05_88_13;
        let red_550 = 0xd8_03_18;
        let red_600 = 0xc7_00_02;
        let orange_550 = 0xb9_59_00;
        let orange_600 = 0xa6_4e_00;
        let green_550 = 0x30_86_00;
        let green_600 = 0x21_79_00;
        let purple_550 = 0x7f_33_eb;
        let purple_600 = 0x72_24_d7;
        let blue_600 = 0x0c_45_eb;
        Self {
            bg_depth: solid(0xec_ec_eb),
            bg_base: solid(0xf2_f2_f1),
            bg_primary: solid(0xf7_f7_f6),
            bg_secondary: solid(0xff_ff_ff),
            bg_tertiary: solid(0xff_ff_ff),
            bg_quaternary: solid(0xff_ff_ff),
            bg_subtle: black(0.04),
            bg_muted: black(0.075),
            bg_disabled: solid(0xec_ec_eb),
            bg_inverse: solid(0x00_00_00),

            fg_primary: solid(0x00_00_00),
            fg_secondary: solid(0x55_55_54),
            fg_tertiary: solid(0x63_63_62),
            fg_quaternary: solid(0x9e_9e_9d),
            fg_disabled: solid(0x8c_8c_8b),
            fg_emphasis: solid(0xff_ff_ff),
            fg_accent: solid(accent_550),
            fg_destructive: solid(red_550),
            fg_warning: solid(orange_550),
            fg_success: solid(green_550),
            fg_special: solid(purple_550),
            fg_info: solid(blue_600),
            fg_destructive_strong: solid(red_600),
            fg_warning_strong: solid(orange_600),
            fg_success_strong: solid(green_600),
            fg_special_strong: solid(purple_600),

            line_base: black(0.077),
            line_secondary: black(0.069),
            line_selected: solid(0x5b_5b_5a),
            line_focus: solid(0x20_94_24),
            line_accent: with_alpha(accent_550, 0.851),
            line_destructive: with_alpha(red_550, 0.731),
            line_warning: with_alpha(orange_550, 0.846),
            line_success: with_alpha(green_550, 0.863),

            bg_accent: solid(accent_550),
            bg_accent_hover: solid(0x00_7a_00),
            bg_accent_subtle: with_alpha(accent_550, 0.16),
            bg_destructive: solid(red_550),
            bg_destructive_hover: solid(red_600),
            bg_destructive_subtle: with_alpha(red_550, 0.16),
            bg_success_subtle: with_alpha(green_550, 0.16),
            bg_warning_subtle: with_alpha(orange_550, 0.16),
            bg_info_subtle: with_alpha(blue_600, 0.16),
            bg_special_subtle: with_alpha(purple_550, 0.16),

            overlay_scrim: black(0.42),

            categorical: [
                solid(blue_600),
                solid(purple_550),
                solid(0xc5_28_6a),
                solid(orange_550),
                solid(green_550),
                solid(0x00_80_7a),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Dark and light differ where they must: the page surface and primary ink.
    #[test]
    fn appearances_are_opposite() {
        let (d, l) = (Tokens::dark(), Tokens::light());
        assert!(d.bg_base.l < 0.2 && l.bg_base.l > 0.8);
        assert!(d.fg_primary.l > 0.75 && l.fg_primary.l < 0.1);
        // Accent solid is the same in both appearances.
        assert_eq!(d.bg_accent, l.bg_accent);
    }
    fn luminance(c: Hsla) -> f32 {
        let c = c.to_rgb();
        let linear = |v: f32| {
            if v <= 0.04045 {
                v / 12.92
            } else {
                ((v + 0.055) / 1.055).powf(2.4)
            }
        };
        0.2126 * linear(c.r) + 0.7152 * linear(c.g) + 0.0722 * linear(c.b)
    }

    fn contrast(a: Hsla, b: Hsla) -> f32 {
        let (a, b) = (luminance(a), luminance(b));
        (a.max(b) + 0.05) / (a.min(b) + 0.05)
    }

    /// Softening must preserve readable body text, including raised and selected surfaces.
    #[test]
    fn body_ink_meets_aa_across_surfaces() {
        for t in [Tokens::dark(), Tokens::light()] {
            for surface in [
                t.bg_depth,
                t.bg_base,
                t.bg_primary,
                t.bg_secondary,
                t.bg_tertiary,
                t.bg_quaternary,
                t.bg_depth.blend(t.bg_muted),
                t.bg_base.blend(t.bg_muted),
                t.bg_depth.blend(t.bg_subtle),
            ] {
                for ink in [t.fg_primary, t.fg_secondary] {
                    let ratio = contrast(ink, surface);
                    assert!(ratio >= 4.5, "body contrast {ratio:.2}:1 on {surface:?}");
                }
            }
            let primary = contrast(t.fg_primary, t.bg_base);
            let secondary = contrast(t.fg_secondary, t.bg_base);
            let tertiary = contrast(t.fg_tertiary, t.bg_base);
            assert!(primary > secondary && secondary > tertiary);
            assert!(tertiary >= 4.5, "page metadata contrast {tertiary:.2}:1");
        }
    }

    /// Catch a return to harsh white on the page while keeping titles above body ink.
    #[test]
    fn dark_primary_is_soft_but_distinct() {
        let t = Tokens::dark();
        let ratio = contrast(t.fg_primary, t.bg_base);
        assert!(
            ratio <= 16.0,
            "dark primary/page contrast {ratio:.2}:1 is too high"
        );
        assert!(luminance(t.fg_primary) - luminance(t.fg_secondary) > 0.1);
    }

    /// Disabled filled buttons must retain their shape on a dialog or menu.
    #[test]
    fn dark_disabled_controls_keep_a_raised_fill() {
        let t = Tokens::dark();
        assert!(
            luminance(t.bg_disabled) > luminance(t.bg_secondary),
            "disabled fill must be lighter than its dialog surface"
        );
        assert!(luminance(t.bg_disabled) < luminance(t.bg_tertiary));
    }
}
