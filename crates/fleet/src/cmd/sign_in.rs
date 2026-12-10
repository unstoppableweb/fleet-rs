//! Shared browser and pasted-callback flow for fleet-owned sign-ins.

use std::future::Future;
use std::io::{self, BufRead as _};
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

pub(crate) fn open_authorization_url(url: &str) {
    #[cfg(target_os = "macos")]
    let opener = Some("/usr/bin/open");
    #[cfg(target_os = "linux")]
    let opener = Some("xdg-open");
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let opener: Option<&str> = None;

    let Some(opener) = opener else {
        let _ = url;
        crate::out::note("no browser opener is configured for this platform; use the URL above");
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
