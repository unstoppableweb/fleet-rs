//! The app's embedded assets: icons for `svg()`, fonts for the text system.
//!
//! Everything is `include_bytes!`'d, so the binary is self-contained and has no
//! working-directory dependency.

use std::borrow::Cow;

use anyhow::Result;
use gpui::{App, AssetSource, SharedString};

use crate::ui::IconName;

const INTER_REGULAR: &[u8] = include_bytes!("../assets/fonts/Inter-Regular.ttf");
const INTER_MEDIUM: &[u8] = include_bytes!("../assets/fonts/Inter-Medium.ttf");
const JETBRAINS_MONO: &[u8] = include_bytes!("../assets/fonts/JetBrainsMono-Regular.ttf");

/// Registers Inter (400, 450) and `JetBrains Mono` (400) with the text system.
///
/// # Errors
///
/// Returns an error when a font file cannot be parsed.
pub fn load_fonts(cx: &App) -> Result<()> {
    cx.text_system().add_fonts(vec![
        Cow::Borrowed(INTER_REGULAR),
        Cow::Borrowed(INTER_MEDIUM),
        Cow::Borrowed(JETBRAINS_MONO),
    ])
}

/// Serves the icon manifest to GPUI's SVG renderer.
#[derive(Debug, Clone, Copy, Default)]
pub struct Assets;

/// Rewrites a Lucide glyph's 2px stroke to the 1.5px of Canopy's small marks.
fn thin(svg: &str) -> Vec<u8> {
    svg.replace("stroke-width=\"2\"", "stroke-width=\"1.5\"")
        .into_bytes()
}

impl AssetSource for Assets {
    fn load(&self, path: &str) -> Result<Option<Cow<'static, [u8]>>> {
        let (path, is_thin) = match path.strip_suffix("?stroke=1.5") {
            Some(path) => (path, true),
            None => (path, false),
        };
        let Some(icon) = IconName::ALL.iter().find(|icon| icon.path() == path) else {
            return Ok(None);
        };
        Ok(Some(if is_thin {
            Cow::Owned(thin(icon.svg()))
        } else {
            Cow::Borrowed(icon.svg().as_bytes())
        }))
    }

    fn list(&self, path: &str) -> Result<Vec<SharedString>> {
        Ok(IconName::ALL
            .iter()
            .filter(|icon| icon.path().starts_with(path))
            .map(|icon| SharedString::from(icon.path()))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serves_every_icon_and_its_thin_variant() {
        for icon in IconName::ALL {
            let full = Assets.load(icon.path()).expect("load").expect("present");
            assert!(full.starts_with(b"<svg"));
            if icon.is_stroked() {
                let thin = Assets
                    .load(icon.thin_path())
                    .expect("load")
                    .expect("present");
                assert!(String::from_utf8_lossy(&thin).contains("stroke-width=\"1.5\""));
            }
        }
        assert!(Assets.load("icons/nope.svg").expect("load").is_none());
    }

    #[test]
    fn fonts_are_ttf() {
        for font in [INTER_REGULAR, INTER_MEDIUM, JETBRAINS_MONO] {
            assert_eq!(&font[..4], &[0, 1, 0, 0]);
        }
    }
}
