//! Signal handling: graceful shutdown, and an emergency exit that still does
//! not leave agents running.

#[cfg(any(unix, windows))]
use anyhow::Context as _;
use fleet_proc::Supervisor;
#[cfg(unix)]
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio_util::sync::CancellationToken;

/// Exit status after a second signal (the shell's 128 + SIGINT).
#[cfg(any(unix, windows))]
const EXIT_FORCED: i32 = 130;

/// Installs the handlers. The first SIGTERM, SIGINT or SIGHUP (a closed
/// terminal or a service manager's reload-as-restart: either way the daemon
/// is going away) starts a graceful shutdown. A second signal means the
/// operator wants out *now*: every supervised process group is `SIGKILL`ed
/// synchronously first (the graceful path that would have stopped them was
/// skipped), then the process exits.
#[cfg(unix)]
pub(crate) fn spawn(stop: CancellationToken, supervisor: Supervisor) -> anyhow::Result<()> {
    let mut term = signal(SignalKind::terminate()).context("install SIGTERM handler")?;
    let mut int = signal(SignalKind::interrupt()).context("install SIGINT handler")?;
    let mut hup = signal(SignalKind::hangup()).context("install SIGHUP handler")?;
    tokio::spawn(async move {
        let first = next(&mut term, &mut int, &mut hup).await;
        tracing::info!(signal = first, "shutting down");
        stop.cancel();
        let second = next(&mut term, &mut int, &mut hup).await;
        let killed = emergency_stop(&supervisor);
        tracing::warn!(
            signal = second,
            killed,
            "second signal; exiting immediately"
        );
        std::process::exit(EXIT_FORCED);
    });
    Ok(())
}

/// Installs Windows console/control handlers (`CTRL_C`, `CTRL_BREAK`,
/// `CTRL_CLOSE`, `CTRL_SHUTDOWN`). The first event starts graceful shutdown; a
/// second terminates every supervised Job Object synchronously and exits.
#[cfg(windows)]
pub(crate) fn spawn(stop: CancellationToken, supervisor: Supervisor) -> anyhow::Result<()> {
    use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};

    let mut sig_c = ctrl_c().context("install CTRL_C handler")?;
    let mut sig_break = ctrl_break().ok();
    let mut sig_close = ctrl_close().ok();
    let mut sig_shutdown = ctrl_shutdown().ok();
    tokio::spawn(async move {
        let first = next_windows(
            &mut sig_c,
            &mut sig_break,
            &mut sig_close,
            &mut sig_shutdown,
        )
        .await;
        tracing::info!(signal = first, "shutting down");
        stop.cancel();
        let second = next_windows(
            &mut sig_c,
            &mut sig_break,
            &mut sig_close,
            &mut sig_shutdown,
        )
        .await;
        let killed = emergency_stop(&supervisor);
        tracing::warn!(
            signal = second,
            killed,
            "second signal; exiting immediately"
        );
        std::process::exit(EXIT_FORCED);
    });
    Ok(())
}

#[cfg(windows)]
async fn next_windows(
    sig_c: &mut tokio::signal::windows::CtrlC,
    sig_break: &mut Option<tokio::signal::windows::CtrlBreak>,
    sig_close: &mut Option<tokio::signal::windows::CtrlClose>,
    sig_shutdown: &mut Option<tokio::signal::windows::CtrlShutdown>,
) -> &'static str {
    tokio::select! {
        _ = sig_c.recv() => "CTRL_C",
        () = async {
            match sig_break.as_mut() {
                Some(s) => { s.recv().await; }
                None => std::future::pending::<()>().await,
            }
        } => "CTRL_BREAK",
        () = async {
            match sig_close.as_mut() {
                Some(s) => { s.recv().await; }
                None => std::future::pending::<()>().await,
            }
        } => "CTRL_CLOSE",
        () = async {
            match sig_shutdown.as_mut() {
                Some(s) => { s.recv().await; }
                None => std::future::pending::<()>().await,
            }
        } => "CTRL_SHUTDOWN",
    }
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn spawn(_stop: CancellationToken, _supervisor: Supervisor) -> anyhow::Result<()> {
    anyhow::bail!("signal handling is not implemented on this platform")
}

#[cfg(unix)]
async fn next(term: &mut Signal, int: &mut Signal, hup: &mut Signal) -> &'static str {
    tokio::select! {
        _ = term.recv() => "SIGTERM",
        _ = int.recv() => "SIGINT",
        _ = hup.recv() => "SIGHUP",
    }
}

/// Terminates every supervised process group / Job Object; returns how many.
#[cfg(any(unix, windows))]
fn emergency_stop(supervisor: &Supervisor) -> usize {
    supervisor.kill_all_now()
}
