//! Opening a link in the user's default browser, behind a seam.
//!
//! A click on a transcript link calls [`open_url`]. The app installs
//! [`NativeOpener`], which hands the address to the platform's `open_url` (the
//! default browser, or the default mail client for `mailto:`). The headless
//! harness and the tests install a [`RecordingOpener`] with [`set_opener`], so
//! no browser opens where nobody can see it. With no opener installed nothing
//! opens at all.
//!
//! Only the schemes [`is_openable`] accepts (`http`, `https`, `mailto`) are
//! handed on. The check runs again inside [`open_url`], so a caller cannot
//! reach the platform with anything else.
//!
//! A link that is itself a credential (Canopy's single-use signed-in web link)
//! goes through [`open_secret_url`] instead. On Linux GPUI's `open_url` runs
//! the desktop's launchers with the app's own stdout and stderr, and a launcher
//! that fails prints its argument there; the native opener runs `xdg-open`
//! itself with every stream closed, as the CLI does.

use std::cell::RefCell;
use std::rc::Rc;

use gpui::{App, Global};

use crate::transcript::markdown::is_openable;

/// Something that can open a link.
pub trait UrlOpener: 'static {
    /// Opens `url`. Called only with an address that [`is_openable`] accepts.
    fn open(&self, url: &str, cx: &App);

    /// Opens `url`, a link that is itself a credential, so that nothing the
    /// opener prints can carry it. The default is [`Self::open`].
    fn open_secret(&self, url: &str, cx: &App) {
        self.open(url, cx);
    }
}

/// The platform's `open_url`: the default browser, or the mail client.
#[derive(Debug, Default, Clone, Copy)]
pub struct NativeOpener;

impl UrlOpener for NativeOpener {
    fn open(&self, url: &str, cx: &App) {
        cx.open_url(url);
    }

    /// macOS opens through `NSWorkspace` (no process). Linux runs `xdg-open`
    /// with every stream closed; the URL is briefly in its argv, the limit
    /// the CLI documents too.
    #[cfg(target_os = "linux")]
    fn open_secret(&self, url: &str, _: &App) {
        use std::process::{Command, Stdio};
        if let Ok(mut child) = Command::new("xdg-open")
            .arg(url)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            // Reaped off the UI thread; its outcome is not reported, like GPUI's.
            std::thread::spawn(move || child.wait());
        }
    }
}

/// Records the addresses it is asked to open, and opens nothing.
#[derive(Debug, Default, Clone)]
pub struct RecordingOpener(pub Rc<RefCell<Vec<String>>>);

impl UrlOpener for RecordingOpener {
    fn open(&self, url: &str, _: &App) {
        self.0.borrow_mut().push(url.to_owned());
    }
}

struct OpenerGlobal(Rc<dyn UrlOpener>);

impl Global for OpenerGlobal {}

/// Installs `opener` for the whole app, replacing any before it.
pub fn set_opener(cx: &mut App, opener: impl UrlOpener) {
    cx.set_global(OpenerGlobal(Rc::new(opener)));
}

/// Opens `url` with the installed opener. Returns whether it was handed on:
/// `false` for a scheme that may not be opened, or when no opener is installed.
pub fn open_url(url: &str, cx: &App) -> bool {
    hand_on(url, cx, |opener| opener.open(url, cx))
}

/// [`open_url`] for a link that is itself a credential
/// ([`UrlOpener::open_secret`]).
pub fn open_secret_url(url: &str, cx: &App) -> bool {
    hand_on(url, cx, |opener| opener.open_secret(url, cx))
}

fn hand_on(url: &str, cx: &App, open: impl FnOnce(&dyn UrlOpener)) -> bool {
    if !is_openable(url) {
        return false;
    }
    match cx.try_global::<OpenerGlobal>() {
        Some(OpenerGlobal(opener)) => {
            open(opener.as_ref());
            true
        }
        None => false,
    }
}
