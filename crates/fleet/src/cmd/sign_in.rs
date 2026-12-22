//! Shared browser and pasted-callback flow for fleet-owned sign-ins.

use std::future::Future;
use std::io::{self, BufRead as _};
#[cfg(not(windows))]
use std::process::{Command, Stdio};
use std::thread;

use anyhow::{Context as _, Result};
use fleet_protocol::ErrorCode;

/// Waits for a sign-in result while also accepting a callback URL pasted on
/// stdin. `finish` may be called more than once when the daemon rejects a
/// pasted callback as invalid. `cancel` performs daemon cancellation and
/// supplies the result to return when Ctrl-C arrives.
pub(crate) async fn wait_or_finish_sign_in<T, Wait, Finish, FinishFuture, Cancel, CancelFuture>(
    wait: Wait,
    finish: Finish,
    cancel: Cancel,
    wait_context: &'static str,
    finish_context: &'static str,
) -> Result<T>
where
    Wait: Future<Output = fleet_client::Result<T>>,
    Finish: Fn(String) -> FinishFuture,
    FinishFuture: Future<Output = fleet_client::Result<T>>,
    Cancel: Fn() -> CancelFuture,
    CancelFuture: Future<Output = T>,
{
    let (callback_tx, callback_rx) = tokio::sync::mpsc::channel(1);
    if let Err(error) = thread::Builder::new()
        .name("fleet-sign-in-callback-input".to_owned())
        .spawn(move || {
            loop {
                let callback = read_callback_line();
                let done = !matches!(&callback, Ok(Some(_)));
                if callback_tx.blocking_send(callback).is_err() || done {
                    break;
                }
            }
        })
    {
        let _ = cancel().await;
        return Err(error).context("start stdin callback reader");
    }

    // Boxed: the loop holds the wait and a finish future at once, too large for every caller's frame.
    Box::pin(drive(
        wait,
        finish,
        cancel,
        callback_rx,
        tokio::signal::ctrl_c(),
        wait_context,
        finish_context,
    ))
    .await
}

// The select loop, apart from stdin and the process signal so it can be driven directly.
async fn drive<T, Wait, Finish, FinishFuture, Cancel, CancelFuture, Interrupt>(
    wait: Wait,
    finish: Finish,
    cancel: Cancel,
    mut callback_rx: tokio::sync::mpsc::Receiver<io::Result<Option<String>>>,
    interrupt: Interrupt,
    wait_context: &'static str,
    finish_context: &'static str,
) -> Result<T>
where
    Wait: Future<Output = fleet_client::Result<T>>,
    Finish: Fn(String) -> FinishFuture,
    FinishFuture: Future<Output = fleet_client::Result<T>>,
    Cancel: Fn() -> CancelFuture,
    CancelFuture: Future<Output = T>,
    Interrupt: Future<Output = io::Result<()>>,
{
    tokio::pin!(wait);
    tokio::pin!(interrupt);
    // A pasted callback's finish runs inside the loop, so Ctrl-C is still polled while it does.
    let mut finishing = std::pin::pin!(None::<FinishFuture>);
    let mut stdin_open = true;

    loop {
        tokio::select! {
            result = &mut wait, if finishing.is_none() => {
                return result.context(wait_context);
            }
            Some(finished) = async {
                match finishing.as_mut().as_pin_mut() {
                    Some(future) => Some(future.await),
                    None => None,
                }
            }, if finishing.is_some() => {
                finishing.set(None);
                match finished {
                    Ok(result) => return Ok(result),
                    Err(error) if error.code() == Some(ErrorCode::InvalidRequest) => {
                        crate::out::note("That callback did not match this sign-in. Paste the current callback URL to try again.");
                    }
                    Err(error) => return Err(error).context(finish_context),
                }
            }
            callback = callback_rx.recv(), if stdin_open && finishing.is_none() => match callback {
                Some(Ok(Some(callback_url))) => finishing.set(Some(finish(callback_url))),
                Some(Ok(None)) | None => stdin_open = false,
                Some(Err(error)) => return Err(error).context("read callback URL from stdin"),
            },
            signal = &mut interrupt => {
                if let Err(error) = signal {
                    let _ = cancel().await;
                    return Err(error).context("listen for Ctrl-C");
                }
                return Ok(cancel().await);
            }
        }
    }
}

fn read_callback_line() -> io::Result<Option<String>> {
    let stdin = io::stdin();
    let mut input = stdin.lock();
    let mut line = String::new();
    loop {
        line.clear();
        if input.read_line(&mut line)? == 0 {
            return Ok(None);
        }
        let callback_url = line.trim();
        if !callback_url.is_empty() {
            return Ok(Some(callback_url.to_owned()));
        }
    }
}

#[cfg(windows)]
mod win_browser {
    #![expect(
        unsafe_code,
        reason = "ShellExecuteW browser launch for validated HTTP(S) URLs"
    )]

    use std::ffi::c_void;
    use std::io;
    use std::ptr::{null, null_mut};

    const MAX_BROWSER_URL_BYTES: usize = 8192;
    const SW_SHOWNORMAL: i32 = 1;
    const OPEN_VERB: &[u16] = &[b'o' as u16, b'p' as u16, b'e' as u16, b'n' as u16, 0];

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

    pub(super) fn validate_http_url(url: &str) -> Result<Vec<u16>, &'static str> {
        if url.is_empty() || url.len() > MAX_BROWSER_URL_BYTES {
            return Err("invalid browser URL length");
        }
        if url
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '"' | '\\'))
        {
            return Err("browser URL contains disallowed characters");
        }
        let has_http_prefix = url
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
            || url
                .get(..8)
                .is_some_and(|p| p.eq_ignore_ascii_case("https://"));
        if !has_http_prefix {
            return Err("browser URL must use http:// or https://");
        }
        let without_fragment = url.split_once('#').map_or(url, |(head, _)| head);
        let uri = http::Uri::try_from(without_fragment).map_err(|_| "malformed browser URL")?;
        let scheme_ok = uri
            .scheme_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("http") || s.eq_ignore_ascii_case("https"));
        let host_ok = uri.authority().is_some_and(|a| !a.host().is_empty());
        if !scheme_ok || !host_ok {
            return Err("browser URL must include an http(s) scheme and host");
        }
        let mut wide: Vec<u16> = url.encode_utf16().collect();
        wide.push(0);
        Ok(wide)
    }

    pub(super) const fn open_verb() -> &'static [u16] {
        OPEN_VERB
    }

    pub(super) fn shell_execute_open(verb: &[u16], target: &[u16]) -> io::Result<()> {
        // SAFETY: Both `verb` and `target` are NUL-terminated UTF-16 slices
        // valid for the duration of `ShellExecuteW`, and null pointers indicate
        // no parent HWND, parameters, or working directory.
        let code = unsafe {
            ShellExecuteW(
                null_mut(),
                verb.as_ptr(),
                target.as_ptr(),
                null(),
                null(),
                SW_SHOWNORMAL,
            )
        };
        if code > 32 {
            Ok(())
        } else {
            Err(io::Error::other(format!(
                "ShellExecuteW failed with code {code}"
            )))
        }
    }

    pub(super) fn open_http_url_with(
        url: &str,
        launch: impl FnOnce(&[u16], &[u16]) -> io::Result<()>,
    ) -> io::Result<()> {
        let target = validate_http_url(url)
            .map_err(|reason| io::Error::new(io::ErrorKind::InvalidInput, reason))?;
        launch(OPEN_VERB, &target)
    }

    pub(super) fn open_http_url(url: &str) -> io::Result<()> {
        open_http_url_with(url, shell_execute_open)
    }
}

#[cfg(windows)]
pub(crate) fn open_browser_url(url: &str) -> io::Result<()> {
    win_browser::open_http_url(url)
}

#[cfg(windows)]
fn note_browser_open_error(error: &io::Error) {
    crate::out::note(&format!(
        "could not open a browser ({error}); use the authorization URL printed above"
    ));
}

#[cfg(windows)]
fn open_authorization_url_with(
    url: &str,
    launch: impl FnOnce(&[u16], &[u16]) -> io::Result<()> + Send + 'static,
    on_error: impl Fn(&io::Error) + Send + Sync + 'static,
) -> Option<thread::JoinHandle<()>> {
    let target = match win_browser::validate_http_url(url) {
        Ok(target) => target,
        Err(reason) => {
            let error = io::Error::new(io::ErrorKind::InvalidInput, reason);
            on_error(&error);
            return None;
        }
    };
    let on_error = std::sync::Arc::new(on_error);
    let on_error_bg = on_error.clone();
    match thread::Builder::new()
        .name("fleet-browser-open".to_owned())
        .spawn(move || {
            if let Err(error) = launch(win_browser::open_verb(), &target) {
                on_error_bg(&error);
            }
        }) {
        Ok(handle) => Some(handle),
        Err(error) => {
            on_error(&error);
            None
        }
    }
}

pub(crate) fn open_authorization_url(url: &str) {
    #[cfg(windows)]
    {
        let _ = open_authorization_url_with(
            url,
            win_browser::shell_execute_open,
            note_browser_open_error,
        );
    }
    #[cfg(not(windows))]
    {
        #[cfg(target_os = "macos")]
        let opener = Some("/usr/bin/open");
        #[cfg(target_os = "linux")]
        let opener = Some("xdg-open");
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        let opener: Option<&str> = None;

        let Some(opener) = opener else {
            let _ = url;
            crate::out::note(
                "no browser opener is configured for this platform; use the URL above",
            );
            return;
        };

        if let Err(error) = Command::new(opener)
            .arg(url)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            crate::out::note(&format!(
                "could not open a browser ({error}); use the authorization URL printed above"
            ));
        }
    }
}

#[cfg(all(test, windows))]
mod win_browser_tests {
    use super::win_browser::{open_http_url_with, validate_http_url};

    #[test]
    fn windows_browser_launch_accepts_http_and_https_with_nul_terminated_utf16() {
        for url in [
            "https://example.com/desktop-auth?state=abc&code=123",
            "http://127.0.0.1:4123/callback?ok=1",
            "HTTPS://example.com:8443/path#frag",
        ] {
            let mut captured: Option<(Vec<u16>, Vec<u16>)> = None;
            open_http_url_with(url, |verb, target| {
                captured = Some((verb.to_vec(), target.to_vec()));
                Ok(())
            })
            .unwrap_or_else(|e| panic!("expected {url} to pass: {e}"));
            let (verb, target) = captured.expect("launcher invoked");
            assert_eq!(verb.last(), Some(&0));
            assert_eq!(target.last(), Some(&0));
            assert_eq!(String::from_utf16(&verb[..verb.len() - 1]).unwrap(), "open");
            assert_eq!(
                String::from_utf16(&target[..target.len() - 1]).unwrap(),
                url
            );
        }
    }

    #[test]
    fn windows_browser_launch_rejects_non_http_and_malformed_urls_without_invoking() {
        let oversized = format!("https://example.com/{}", "a".repeat(9000));
        let cases = [
            "",
            "file:///C:/Users/demo/notes.txt",
            "javascript:alert(1)",
            "cmd:/c calc",
            "ms-settings:about",
            "mailto:user@example.com",
            r"\\server\share\tool.exe",
            r"C:\Program Files\app.exe",
            r"https://example.com\evil",
            "https://example.com/has space",
            "https://example.com/\"quoted\"",
            "https://example.com/\0nul",
            "https://example.com/\r\nline",
            "https://",
            "https://#frag",
            "http:///missing-host",
            "http://?query=only",
            oversized.as_str(),
        ];
        for bad in cases {
            assert!(validate_http_url(bad).is_err(), "should reject {bad:?}");
            let mut invoked = false;
            let err = open_http_url_with(bad, |_, _| {
                invoked = true;
                Ok(())
            })
            .unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{bad:?}");
            assert!(!invoked, "launcher must not run for {bad:?}");
        }
    }

    #[test]
    fn windows_browser_launch_propagates_opener_error_without_echoing_url() {
        let url = "https://example.com/desktop-auth?token=once-only-xyz";
        let err = open_http_url_with(url, |_, _| {
            Err(std::io::Error::other("ShellExecuteW failed with code 5"))
        })
        .unwrap_err();
        assert!(!err.to_string().contains("once-only-xyz"), "{err}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn windows_open_authorization_url_is_non_blocking_and_validates_synchronously() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex, mpsc};
        use std::time::Duration;

        let url = "https://example.com/desktop-auth?token=once-only-nonblocking";
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let released_cleanly = Arc::new(AtomicBool::new(false));
        let released_for_thread = released_cleanly.clone();
        let errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let errors_for_thread = errors.clone();

        let handle = super::open_authorization_url_with(
            url,
            move |_verb, _target| {
                let _ = started_tx.send(());
                if release_rx.recv_timeout(Duration::from_secs(2)).is_ok() {
                    released_for_thread.store(true, Ordering::SeqCst);
                }
                Err(std::io::Error::other("ShellExecuteW failed with code 5"))
            },
            move |error| {
                errors_for_thread.lock().unwrap().push(error.to_string());
            },
        )
        .expect("valid URL spawns detached browser-open thread");

        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("browser-open thread enters launcher");

        // Ctrl-C cancellation completes while the browser launcher thread remains blocked.
        let (_cb_tx, cb_rx) = tokio::sync::mpsc::channel(1);
        let outcome = super::drive(
            std::future::pending::<fleet_client::Result<&'static str>>(),
            |_cb| async { Ok("finished") },
            || async { "cancelled" },
            cb_rx,
            std::future::ready(Ok(())),
            "wait",
            "finish",
        )
        .await
        .unwrap();
        assert_eq!(outcome, "cancelled");
        assert!(
            !handle.is_finished(),
            "launcher thread should remain blocked while Ctrl-C cancels sign-in"
        );

        release_tx.send(()).unwrap();
        handle.join().unwrap();
        assert!(
            released_cleanly.load(Ordering::SeqCst),
            "launcher thread must be released by caller after non-blocking return"
        );
        let recorded = errors.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert!(recorded[0].contains("ShellExecuteW failed with code 5"));
        assert!(!recorded[0].contains("once-only-nonblocking"));

        // Invalid URL fails synchronously without spawning a thread or invoking the launcher.
        let invoked = Arc::new(AtomicBool::new(false));
        let invoked_cb = invoked.clone();
        let sync_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let sync_errors_cb = sync_errors.clone();
        let invalid = super::open_authorization_url_with(
            "javascript:alert(1)",
            move |_, _| {
                invoked_cb.store(true, Ordering::SeqCst);
                Ok(())
            },
            move |error| {
                sync_errors_cb.lock().unwrap().push(error.to_string());
            },
        );
        assert!(invalid.is_none());
        assert!(!invoked.load(Ordering::SeqCst));
        let recorded_sync = sync_errors.lock().unwrap();
        assert_eq!(recorded_sync.len(), 1);
        assert!(!recorded_sync[0].contains("javascript:alert(1)"));
    }
}
