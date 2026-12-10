//! Signal handling: graceful shutdown, and an emergency exit that still does
//! not leave agents running.

#[cfg(unix)]
use anyhow::Context as _;
use fleet_proc::Supervisor;
#[cfg(unix)]
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio_util::sync::CancellationToken;

/// Exit status after a second signal (the shell's 128 + SIGINT).
#[cfg(unix)]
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

#[cfg(not(unix))]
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

/// SIGKILLs every supervised process group; returns how many.
#[cfg(unix)]
fn emergency_stop(supervisor: &Supervisor) -> usize {
    supervisor.kill_all_now()
}
