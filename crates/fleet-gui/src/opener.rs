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
    #[cfg(not(windows))]
    fn open(&self, url: &str, cx: &App) {
        cx.open_url(url);
    }

    #[cfg(windows)]
    fn open(&self, url: &str, _: &App) {
        win::open_url(url);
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

    #[cfg(windows)]
    fn open_secret(&self, url: &str, _: &App) {
        // Calls ShellExecuteW directly off the UI thread so failures never
        // emit the credential URL to logs or stderr.
        win::open_url(url);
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
    if !is_allowed_url(url) {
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

#[cfg(not(windows))]
fn is_allowed_url(url: &str) -> bool {
    is_openable(url)
}

#[cfg(windows)]
fn is_allowed_url(url: &str) -> bool {
    win::is_safe_url(url)
}

#[cfg(windows)]
mod win {
    use std::ffi::{OsStr, c_void};
    use std::os::windows::ffi::OsStrExt as _;
    use std::ptr;

    use super::is_openable;

    const SW_SHOWNORMAL: i32 = 1;
    const COINIT_APARTMENTTHREADED: u32 = 0x2;
    const COINIT_DISABLE_OLE1DDE: u32 = 0x4;
    const S_OK: i32 = 0;
    const S_FALSE: i32 = 1;

    #[expect(
        unsafe_code,
        reason = "ShellExecuteW opens validated URLs directly without invoking a shell"
    )]
    #[link(name = "shell32")]
    unsafe extern "system" {
        fn ShellExecuteW(
            hwnd: *mut c_void,
            lp_operation: *const u16,
            lp_file: *const u16,
            lp_parameters: *const u16,
            lp_directory: *const u16,
            n_show_cmd: i32,
        ) -> isize;
    }

    #[expect(
        unsafe_code,
        reason = "COM apartment initialization is required before ShellExecuteW on worker threads"
    )]
    #[link(name = "ole32")]
    unsafe extern "system" {
        fn CoInitializeEx(pv_reserved: *const c_void, dw_coinit: u32) -> i32;
        fn CoUninitialize();
    }

    struct ComGuard(bool);

    impl ComGuard {
        fn init() -> Self {
            #[expect(
                unsafe_code,
                reason = "CoInitializeEx initializes COM for the current worker thread"
            )]
            // SAFETY: Passing null reserved pointer and documented COINIT flags
            // initializes COM on the calling thread.
            let hr = unsafe {
                CoInitializeEx(
                    ptr::null(),
                    COINIT_APARTMENTTHREADED | COINIT_DISABLE_OLE1DDE,
                )
            };
            Self(hr == S_OK || hr == S_FALSE)
        }
    }

    impl Drop for ComGuard {
        fn drop(&mut self) {
            if self.0 {
                #[expect(
                    unsafe_code,
                    reason = "CoUninitialize balances a successful CoInitializeEx on this thread"
                )]
                // SAFETY: `self.0` is true only when `CoInitializeEx` returned
                // `S_OK` or `S_FALSE` on this thread.
                unsafe {
                    CoUninitialize();
                }
            }
        }
    }

    fn has_non_empty_http_host(authority: &str) -> bool {
        let host_port = match authority.rsplit_once('@') {
            Some((_, after)) => after,
            None => authority,
        };
        if host_port.is_empty() {
            return false;
        }
        if let Some(rest) = host_port.strip_prefix('[') {
            let Some((inside, after)) = rest.split_once(']') else {
                return false;
            };
            if inside.is_empty() {
                return false;
            }
            return after.is_empty()
                || after.strip_prefix(':').is_some_and(|port| {
                    !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit())
                });
        }
        let host = match host_port.split_once(':') {
            Some((host, port)) => {
                if !port.is_empty() && !port.bytes().all(|byte| byte.is_ascii_digit()) {
                    return false;
                }
                host
            }
            None => host_port,
        };
        !host.is_empty()
    }

    /// Validates a URL before handing it to Windows `ShellExecuteW`.
    ///
    /// Accepts only `http://`, `https://`, and `mailto:` addresses without
    /// control characters, whitespace, quotes, or backslashes, and requires a
    /// non-empty host for `http://` and `https://`.
    pub(super) fn is_safe_url(url: &str) -> bool {
        if !is_openable(url) {
            return false;
        }
        if url
            .chars()
            .any(|ch| ch.is_whitespace() || ch == '"' || ch == '\\')
        {
            return false;
        }
        for scheme in ["https://", "http://"] {
            if url
                .get(..scheme.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
            {
                let rest = &url[scheme.len()..];
                let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
                return has_non_empty_http_host(authority);
            }
        }
        true
    }

    fn encode_wide_nul(value: &str) -> Option<Vec<u16>> {
        if value.is_empty() || value.contains('\0') {
            return None;
        }
        let mut wide: Vec<u16> = OsStr::new(value).encode_wide().collect();
        wide.push(0);
        Some(wide)
    }

    pub(super) fn open_url(url: &str) {
        if !is_safe_url(url) {
            return;
        }
        let Some(target) = encode_wide_nul(url) else {
            return;
        };
        let Some(verb) = encode_wide_nul("open") else {
            return;
        };
        // Dispatch off the UI thread and discard errors without logging `url`.
        std::thread::spawn(move || {
            let _com = ComGuard::init();
            #[expect(
                unsafe_code,
                reason = "ShellExecuteW launches the registered handler for validated URLs"
            )]
            // SAFETY: `verb` and `target` are NUL-terminated UTF-16 buffers
            // alive for the duration of `ShellExecuteW`.
            let _ = unsafe {
                ShellExecuteW(
                    ptr::null_mut(),
                    verb.as_ptr(),
                    target.as_ptr(),
                    ptr::null(),
                    ptr::null(),
                    SW_SHOWNORMAL,
                )
            };
        });
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::opener::{
            RecordingOpener, open_secret_url, open_url as dispatch_url, set_opener,
        };
        use std::cell::RefCell;
        use std::rc::Rc;

        #[test]
        fn windows_url_validation_accepts_safe_schemes_and_rejects_unsafe_inputs() {
            for valid in [
                "https://example.com/path?a=1&b=2#frag",
                "HTTP://localhost:8080/callback?code=abc_123&state=xyz",
                "http://[::1]:8080/status",
                "mailto:user@example.com?subject=Hello%20World",
            ] {
                assert!(is_safe_url(valid), "expected valid: {valid}");
                assert_eq!(
                    encode_wide_nul(valid).and_then(|wide| wide.last().copied()),
                    Some(0)
                );
            }

            for rejected in [
                "",
                "https://",
                "http://",
                "https:///no-host",
                "https://?query-only",
                "https://@",
                "https://user@",
                "https://:8080/foo",
                "https://user@:8080/foo",
                "https://[]/foo",
                "mailto:",
                "file:///etc/hosts",
                "javascript:alert(1)",
                "ms-msdt:/id",
                "search-ms:query=test",
                "data:text/html,hello",
                "ftp://example.com/file",
                "\\\\server\\share\\file.exe",
                "https://example.com/a b",
                "https://example.com/a\u{00a0}b",
                "https://example.com/\" --flag",
                "https://example.com/path\\sub",
                "https://example.com/a\0b",
                "https://example.com/a\r\nb",
                "https://example.com/a\tb",
            ] {
                assert!(!is_safe_url(rejected), "expected rejected: {rejected:?}");
            }
        }

        #[gpui::test]
        fn windows_opener_seam_filters_before_dispatch(cx: &mut gpui::TestAppContext) {
            let recorded = Rc::new(RefCell::new(Vec::new()));
            let recorder = RecordingOpener(Rc::clone(&recorded));
            cx.update(|cx| {
                set_opener(cx, recorder);
                assert!(dispatch_url("https://example.com/docs?k=1&v=2", cx));
                assert!(open_secret_url("https://example.com/sign-in?t=abc", cx));
                assert!(!dispatch_url("file:///etc/passwd", cx));
                assert!(!dispatch_url("ms-msdt:/id", cx));
                assert!(!dispatch_url("https://example.com/a b", cx));
                assert!(!dispatch_url("https://example.com/\"--flag", cx));
                assert!(!open_secret_url("javascript:alert(1)", cx));
                assert!(!open_secret_url("https://example.com/a\\b", cx));
            });
            assert_eq!(
                recorded.borrow().as_slice(),
                &[
                    "https://example.com/docs?k=1&v=2".to_owned(),
                    "https://example.com/sign-in?t=abc".to_owned(),
                ]
            );
        }
    }
}
