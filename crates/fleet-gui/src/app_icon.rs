//! The app's Dock icon.
//!
//! `fleet-gui` runs as a bare executable (no `.app` bundle, so no
//! `CFBundleIconFile`), which macOS would show with the generic terminal-app
//! icon. GPUI has no API for the application icon, so it is set through
//! `AppKit` once the application has finished launching. The artwork and how it
//! is built: `assets/app-icon/` (see `assets/SOURCES.txt`).

/// The icon at 512 px: the largest a Dock tile draws (256 pt on a 2x display).
#[cfg(target_os = "macos")]
const ICON_PNG: &[u8] = include_bytes!("../assets/app-icon/app-icon-512.png");

/// Shows fleet's icon in the Dock and the app switcher. Call on the main
/// thread after the platform application has launched (inside
/// `Application::run`); elsewhere, and off macOS, it does nothing.
pub fn install() {
    #[cfg(target_os = "macos")]
    macos::install(ICON_PNG);
}

#[cfg(target_os = "macos")]
mod macos {
    use objc2::AllocAnyThread as _;
    use objc2::MainThreadMarker;
    use objc2_app_kit::{NSApplication, NSImage};
    use objc2_foundation::NSData;

    pub(super) fn install(png: &[u8]) {
        let Some(mtm) = MainThreadMarker::new() else {
            tracing::warn!("app icon not set: not on the main thread");
            return;
        };
        let data = NSData::with_bytes(png);
        let Some(image) = NSImage::initWithData(NSImage::alloc(), &data) else {
            tracing::warn!("app icon not set: the embedded PNG did not decode");
            return;
        };
        let app = NSApplication::sharedApplication(mtm);
        // SAFETY: `setApplicationIconImage:` is an ordinary `AppKit` setter that
        // retains the image. Its only precondition, being called on the main
        // thread, is proven by `mtm`, and `image` is a valid, initialised
        // `NSImage` we own.
        #[expect(unsafe_code, reason = "AppKit setter with no safe binding")]
        unsafe {
            app.setApplicationIconImage(Some(&image));
        }
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use objc2::AllocAnyThread as _;
    use objc2_app_kit::NSImage;
    use objc2_foundation::NSData;

    /// What `install` hands to `AppKit` decodes, at the size it is meant to be.
    /// (Setting it would need `NSApplication`, which tests never start.)
    #[test]
    fn the_embedded_icon_decodes_as_a_512_px_image() {
        let data = NSData::with_bytes(super::ICON_PNG);
        let image = NSImage::initWithData(NSImage::alloc(), &data).expect("PNG decodes");
        let size = image.size();
        assert_eq!((size.width, size.height), (512.0, 512.0));
    }
}
