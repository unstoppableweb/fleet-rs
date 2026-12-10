//! Shared browser and pasted-callback flow for fleet-owned sign-ins.

use std::future::Future;
use std::io::{self, BufRead as _};
#[cfg(any(target_os = "macos", target_os = "linux"))]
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

/// Checks the format of an HTTP or HTTPS URL before opening it in the browser.
pub(crate) fn validate_browser_url(url: &str) -> bool {
    const MAX_URL_BYTES: usize = 8192;
    if url.is_empty() || url.len() > MAX_URL_BYTES {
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
    if authority.is_empty() || authority.starts_with(':') || authority.contains('@') {
        return false;
    }
    url.bytes().all(|b| {
        b.is_ascii_graphic()
            && !matches!(
                b,
                b'"' | b'<' | b'>' | b'\\' | b'`' | b'{' | b'}' | b'|' | b'^'
            )
    })
}

/// Opens a validated HTTP or HTTPS URL through `ShellExecuteW`.
#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "isolated shell32!ShellExecuteW FFI to open validated http/https URLs without cmd.exe"
)]
pub(crate) fn shell_execute_open(url: &str) -> bool {
    use std::ffi::{OsStr, c_void};
    use std::os::windows::ffi::OsStrExt as _;
    use std::ptr;

    const SW_SHOWNORMAL: i32 = 1;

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

    if !validate_browser_url(url) {
        return false;
    }
    let open: Vec<u16> = OsStr::new("open")
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let target: Vec<u16> = OsStr::new(url)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // SAFETY: `open` and `target` are NUL-terminated UTF-16 strings that stay
    // valid for the duration of `ShellExecuteW`; `url` was strictly validated
    // as `http://` or `https://` with no control characters or whitespace.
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
    // MSDN: ShellExecuteW returns a value greater than 32 on success.
    result > 32
}

pub(crate) async fn open_authorization_url(url: &str) {
    if !validate_browser_url(url) {
        crate::out::note("refused to open an invalid authorization URL in the browser");
        return;
    }

    #[cfg(windows)]
    {
        let owned = url.to_owned();
        let opened = tokio::task::spawn_blocking(move || shell_execute_open(&owned))
            .await
            .unwrap_or(false);
        if !opened {
            crate::out::note("could not open a browser; use the authorization URL printed above");
        }
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        #[cfg(target_os = "macos")]
        let opener = "/usr/bin/open";
        #[cfg(target_os = "linux")]
        let opener = "xdg-open";

        let owned = url.to_owned();
        let spawned = tokio::task::spawn_blocking(move || {
            Command::new(opener)
                .arg(&owned)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
        })
        .await;
        match spawned {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                crate::out::note(&format!(
                    "could not open a browser ({error}); use the authorization URL printed above"
                ));
            }
            Err(_) => {
                crate::out::note(
                    "could not open a browser; use the authorization URL printed above",
                );
            }
        }
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = url;
        std::future::ready(()).await;
        crate::out::note("no browser opener is configured for this platform; use the URL above");
    }
}

#[cfg(test)]
mod tests {
    use super::validate_browser_url;

    #[test]
    fn browser_url_validation_accepts_only_clean_http_and_https() {
        assert!(validate_browser_url(
            "https://example.com/auth?code=1&state=2"
        ));
        assert!(validate_browser_url("http://127.0.0.1:8080/callback#ok"));
        assert!(validate_browser_url("HTTPS://EXAMPLE.COM/desktop-auth?s=1"));

        for bad in [
            "",
            "http://",
            "https://",
            "https:///path",
            "https://?query",
            "https://:8080/path",
            "https://user@example.com/auth",
            "https://account.example@service.example/auth",
            "file:///C:/Windows/System32/calc.exe",
            "javascript:alert(1)",
            "cmd:/c calc",
            "ms-msdt:/id PCWDiagnostic",
            "https://example.com/a b",
            "https://example.com/a\tb",
            "https://example.com/a\rb",
            "https://example.com/a\nb",
            "https://example.com/a\0b",
            "https://example.com/\"quoted\"",
            r"https://example.com/a\b",
            "https://example.com/`cmd`",
            "https://example.com/{a}",
            "https://example.com/a|b",
            "https://example.com/a^b",
            "https://example.com/caf\u{00e9}",
        ] {
            assert!(!validate_browser_url(bad), "must reject {bad:?}");
        }
    }
}
