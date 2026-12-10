//! Opening a link in the user's default browser, behind a seam.
//!
//! A click on a transcript link calls [`open_url`]. The app installs
//! [`NativeOpener`], which hands the address to the platform's opener (the
//! default browser, or the default mail client for `mailto:`). The headless
//! harness and the tests install a [`RecordingOpener`] with [`set_opener`], so
//! no browser opens where nobody can see it. With no opener installed nothing
//! opens at all.
//!
//! Only the schemes [`is_openable`] accepts (`http`, `https`, `mailto`) are
//! handed on. On Windows, URLs are further restricted to syntactically safe
//! ASCII graphic `http://`, `https://`, or (for non-secret links) `mailto:`
//! addresses and opened directly through `shell32!ShellExecuteW` off the UI
//! thread (never `cmd.exe`).
//!
//! A link that is itself a credential (Canopy's single-use signed-in web link)
//! goes through [`open_secret_url`] instead, which accepts only validated
//! `http://` or `https://` URLs and never logs the URL on failure. On Linux
//! GPUI's `open_url` runs the desktop's launchers with the app's own stdout
//! and stderr, and a launcher that fails prints its argument there; the native
//! opener runs `xdg-open` itself with every stream closed, as the CLI does.

use std::cell::RefCell;
use std::rc::Rc;

use gpui::{App, Global};

use crate::transcript::markdown::is_openable;

/// Maximum byte length accepted for `http://` and `https://` URLs.
const MAX_HTTP_URL_BYTES: usize = 8192;
/// Maximum byte length accepted for `mailto:` URLs.
const MAX_MAILTO_URL_BYTES: usize = 2048;

fn is_safe_url_byte(b: u8) -> bool {
    b.is_ascii_graphic()
        && !matches!(
            b,
            b'"' | b'<' | b'>' | b'\\' | b'`' | b'{' | b'}' | b'|' | b'^'
        )
}

/// Validates that `url` is a syntactically safe `http://` or `https://` URL
/// with a non-empty, userinfo-free authority and only safe ASCII graphic
/// characters.
#[must_use]
pub fn validate_http_url(url: &str) -> bool {
    if url.is_empty() || url.len() > MAX_HTTP_URL_BYTES || !url.bytes().all(is_safe_url_byte) {
        return false;
    }
    let rest = if url.len() >= 8 && url[..8].eq_ignore_ascii_case("https://") {
        &url[8..]
    } else if url.len() >= 7 && url[..7].eq_ignore_ascii_case("http://") {
        &url[7..]
    } else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    !authority.is_empty() && !authority.starts_with(':') && !authority.contains('@')
}

/// Validates that `url` is a syntactically safe `mailto:` URL with a non-empty
/// recipient and only safe ASCII graphic characters.
#[must_use]
pub fn validate_mailto_url(url: &str) -> bool {
    if url.len() <= 7 || url.len() > MAX_MAILTO_URL_BYTES || !url.bytes().all(is_safe_url_byte) {
        return false;
    }
    if !url[..7].eq_ignore_ascii_case("mailto:") {
        return false;
    }
    let recipient = url[7..].split('?').next().unwrap_or("");
    !recipient.is_empty()
}

/// Opens a validated URL on Windows directly through `shell32!ShellExecuteW`
/// (never invoking `cmd.exe`) without ever logging the URL.
#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "isolated Win32 ShellExecuteW and COM STA FFI to open validated URLs without cmd.exe"
)]
fn shell_execute_open(url: &str, allow_mailto: bool) -> bool {
    use std::ffi::{OsStr, c_void};
    use std::os::windows::ffi::OsStrExt as _;
    use std::ptr;

    const SW_SHOWNORMAL: i32 = 1;
    const COINIT_APARTMENTTHREADED: u32 = 0x2;
    const COINIT_DISABLE_OLE1DDE: u32 = 0x4;

    #[link(name = "ole32")]
    unsafe extern "system" {
        fn CoInitializeEx(reserved: *mut c_void, coinit: u32) -> i32;
        fn CoUninitialize();
    }

    #[link(name = "shell32")]
    unsafe extern "system" {
        fn ShellExecuteW(
            hwnd: *mut c_void,
            operation: *const u16,
            file: *const u16,
            parameters: *const u16,
            directory: *const u16,
            show_cmd: i32,
        ) -> isize;
    }

    struct ComGuard(bool);
    impl Drop for ComGuard {
        fn drop(&mut self) {
            if self.0 {
                // SAFETY: matches a successful `CoInitializeEx` (`S_OK` or
                // `S_FALSE`) on this same worker thread.
                unsafe { CoUninitialize() };
            }
        }
    }

    let valid = validate_http_url(url) || (allow_mailto && validate_mailto_url(url));
    if !valid {
        return false;
    }
    // SAFETY: initializes a COM STA apartment on this dedicated worker thread
    // as required by MSDN before calling `ShellExecuteW`.
    let hr = unsafe {
        CoInitializeEx(
            ptr::null_mut(),
            COINIT_APARTMENTTHREADED | COINIT_DISABLE_OLE1DDE,
        )
    };
    let _com = ComGuard(hr >= 0);

    let open: Vec<u16> = OsStr::new("open")
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let target: Vec<u16> = OsStr::new(url)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // SAFETY: `open` and `target` are NUL-terminated UTF-16 buffers that stay
    // alive across `ShellExecuteW`; `url` passed strict ASCII graphic and
    // scheme validation with no embedded NULs, whitespace, or shell characters.
    let result = unsafe {
        ShellExecuteW(
            ptr::null_mut(),
            open.as_ptr(),
            target.as_ptr(),
            ptr::null(),
            ptr::null(),
            SW_SHOWNORMAL,
        )
    };
    // MSDN: `ShellExecuteW` returns an HINSTANCE greater than 32 on success.
    result > 32
}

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
    #[cfg(not(windows))]
    fn open(&self, url: &str, cx: &App) {
        cx.open_url(url);
    }

    #[cfg(windows)]
    fn open(&self, url: &str, _: &App) {
        if !(validate_http_url(url) || validate_mailto_url(url)) {
            return;
        }
        let owned = url.to_owned();
        let _ = std::thread::Builder::new()
            .name("fleet-url-open".into())
            .spawn(move || {
                let _ = shell_execute_open(&owned, true);
            });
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

    /// Windows opens validated `http://`/`https://` URLs directly through
    /// `ShellExecuteW` off the UI thread and never logs the URL.
    #[cfg(windows)]
    fn open_secret(&self, url: &str, _: &App) {
        if !validate_http_url(url) {
            return;
        }
        let owned = url.to_owned();
        let _ = std::thread::Builder::new()
            .name("fleet-secret-url-open".into())
            .spawn(move || {
                let _ = shell_execute_open(&owned, false);
            });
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
    #[cfg(windows)]
    if !(validate_http_url(url) || validate_mailto_url(url)) {
        return false;
    }
    hand_on(url, cx, |opener| opener.open(url, cx))
}

/// [`open_url`] for a link that is itself a credential
/// ([`UrlOpener::open_secret`]).
pub fn open_secret_url(url: &str, cx: &App) -> bool {
    if !validate_http_url(url) {
        return false;
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_url_validation_accepts_clean_http_and_https_and_rejects_unsafe_inputs() {
        for ok in [
            "https://example.com/auth?code=abc&state=123#frag",
            "http://127.0.0.1:8080/callback",
            "HTTPS://APP.EXAMPLE.COM/path",
        ] {
            assert!(validate_http_url(ok), "expected valid: {ok}");
        }
        for bad in [
            "",
            "file:///C:/Windows/System32/calc.exe",
            "file:///etc/hosts",
            "javascript:alert(1)",
            "cmd:/c calc",
            "ms-msdt:/id PCWDiagnostic",
            "mailto:user@example.com",
            "https://",
            "https:///path",
            "https://:443/path",
            "https://trusted.example@evil.example/auth",
            "https://user:pass@example.com/auth",
            "https://example.com/a b",
            "https://example.com/a\nb",
            "https://example.com/a\0b",
            "https://example.com/\"quote\"",
            "https://example.com/a\\b",
            "https://example.com/`cmd`",
            "https://example.com/{x}",
            "https://example.com/a|b",
            "https://example.com/a^b",
            "https://exämple.com/non-ascii",
            "éééééééé",
            "🦀🦀🦀🦀",
        ] {
            assert!(!validate_http_url(bad), "expected rejected: {bad:?}");
        }
        let too_long = format!("https://example.com/{}", "a".repeat(MAX_HTTP_URL_BYTES));
        assert!(!validate_http_url(&too_long));
    }

    #[test]
    fn mailto_validation_accepts_clean_addresses_and_rejects_unsafe_inputs() {
        assert!(validate_mailto_url("mailto:support@example.com"));
        assert!(validate_mailto_url(
            "MAILTO:support@example.com?subject=Fleet"
        ));
        for bad in [
            "mailto:",
            "mailto:?subject=Empty",
            "mailto:a b@example.com",
            "mailto:a@example.com\n",
            "mailto:a@example.com\"&calc",
            "https://example.com",
            "éééééééé",
        ] {
            assert!(!validate_mailto_url(bad), "expected rejected: {bad:?}");
        }
    }

    #[gpui::test]
    fn open_secret_url_rejects_non_http_and_userinfo_links(cx: &mut gpui::TestAppContext) {
        let recorded = RecordingOpener::default();
        cx.update(|cx| {
            set_opener(cx, recorded.clone());
            assert!(!open_secret_url("mailto:user@example.com", cx));
            assert!(!open_secret_url("file:///etc/hosts", cx));
            assert!(!open_secret_url("https://user@example.com/secret", cx));
            assert!(open_secret_url("https://example.com/consume?code=123", cx));
        });
        assert_eq!(
            *recorded.0.borrow(),
            vec!["https://example.com/consume?code=123".to_owned()]
        );
    }
}
