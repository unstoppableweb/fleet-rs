//! Per-invocation context: where the data root is and how to reach the
//! daemon.

use anyhow::{Context as _, Result};
use fleet_client::{Client, ClientError, ConnectOptions, Paths, SpawnOptions};
use fleet_protocol::ClientKind;

use crate::cli::Cli;

#[derive(Debug)]
pub(crate) struct Ctx {
    pub(crate) paths: Paths,
    pub(crate) json: bool,
    pub(crate) spawn: SpawnOptions,
}

impl Ctx {
    pub(crate) fn new(cli: &Cli) -> Self {
        let home = cli.home.as_deref().filter(|p| !p.as_os_str().is_empty());
        Self {
            paths: Paths::resolve(home),
            json: cli.json,
            spawn: SpawnOptions {
                fleetd_bin: cli.fleetd.clone().filter(|p| !p.as_os_str().is_empty()),
                ..SpawnOptions::default()
            },
        }
    }

    fn options() -> ConnectOptions {
        ConnectOptions::new(ClientKind::Cli, "fleet")
            .build_id(crate::BUILD_ID)
            .queued_turn_replies()
            .held_turn_replies()
    }

    /// The options every command connects with (they carry the session
    /// credential, if this runs inside an agent session).
    pub(crate) fn connect_options() -> ConnectOptions {
        Self::options()
    }

    /// Connects, starting the daemon if none is running.
    pub(crate) async fn client(&self) -> Result<Client> {
        let options = Self::options();
        let connect = Client::connect_or_spawn_with(&self.paths, &options, &self.spawn);
        tokio::pin!(connect);
        let delay = std::time::Duration::from_millis(500);
        let mut progress = tokio::time::interval_at(tokio::time::Instant::now() + delay, delay);
        let mut shown = false;
        loop {
            tokio::select! {
                result = &mut connect => return result.context("could not reach or start the fleet daemon"),
                _ = progress.tick(), if !shown => {
                    let message = if self.starting_pid_async().await.is_some() {
                        "fleetd is starting (opening/migrating the database)…"
                    } else {
                        "fleetd is starting…"
                    };
                    crate::out::note(message);
                    shown = true;
                }
            }
        }
    }

    /// Reads the startup marker without blocking the async runtime on Windows.
    #[cfg(windows)]
    pub(crate) async fn starting_pid_async(&self) -> Option<u32> {
        let p = self.paths.clone();
        tokio::task::spawn_blocking(move || p.starting_pid())
            .await
            .ok()
            .flatten()
    }

    /// Reads the startup marker without requiring an async state machine off Windows.
    #[cfg(not(windows))]
    pub(crate) fn starting_pid_async(&self) -> std::future::Ready<Option<u32>> {
        std::future::ready(self.paths.starting_pid())
    }

    /// Connects to a running daemon; `None` when there is none (never
    /// starts one).
    pub(crate) async fn running_client(&self) -> Result<Option<Client>> {
        #[cfg(windows)]
        {
            self.running_client_with(&Self::options(), std::time::Duration::from_secs(3))
                .await
        }
        #[cfg(not(windows))]
        {
            match Client::connect_with(&self.paths, &Self::options()).await {
                Ok(client) => Ok(Some(client)),
                Err(ClientError::NotRunning(_)) => Ok(None),
                Err(error) => Err(error).context("could not connect to the fleet daemon"),
            }
        }
    }

    #[cfg(windows)]
    async fn running_client_with(
        &self,
        options: &ConnectOptions,
        budget: std::time::Duration,
    ) -> Result<Option<Client>> {
        let (dl, mut delay) = (
            tokio::time::Instant::now() + budget,
            std::time::Duration::from_millis(10),
        );
        loop {
            let remaining = dl.saturating_duration_since(tokio::time::Instant::now());
            let mut attempt_opts = options.clone();
            attempt_opts.handshake_timeout = attempt_opts.handshake_timeout.min(remaining);
            match Client::connect_with(&self.paths, &attempt_opts).await {
                Ok(client) => return Ok(Some(client)),
                Err(ClientError::NotRunning(_)) => return Ok(None),
                Err(ClientError::Io { source, .. })
                    if (source.kind() == std::io::ErrorKind::ConnectionAborted
                        || source.raw_os_error() == Some(32))
                        && tokio::time::Instant::now() < dl =>
                {
                    let sleep_for =
                        delay.min(dl.saturating_duration_since(tokio::time::Instant::now()));
                    tokio::time::sleep(sleep_for).await;
                    delay = (delay * 2).min(std::time::Duration::from_millis(100));
                }
                Err(error) => return Err(error).context("could not connect to the fleet daemon"),
            }
        }
    }
}

#[cfg(all(test, windows))]
mod tests {
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::sync::mpsc;
    use std::time::Duration;

    use fleet_test_tempdir as tempfile;

    use super::*;

    fn test_ctx(home: &std::path::Path) -> Ctx {
        Ctx {
            paths: Paths::new(home),
            json: false,
            spawn: SpawnOptions::default(),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn running_client_retries_sharing_violation_and_exhausts_at_budget() {
        let hold_exclusive = |path: std::path::PathBuf, hold: Duration| {
            let (tx, rx) = mpsc::channel();
            let t = std::thread::spawn(move || {
                let f = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .share_mode(0)
                    .open(&path)
                    .unwrap();
                tx.send(()).unwrap();
                std::thread::sleep(hold);
                drop(f);
            });
            rx.recv().unwrap();
            t
        };

        let home = tempfile::tempdir().unwrap();
        let ctx = test_ctx(home.path());
        std::fs::create_dir_all(&ctx.paths.run_dir).unwrap();
        let discovery = fleet_client::Discovery {
            pid: std::process::id(),
            started_at: fleet_core::Timestamp::now(),
            version: "0.1.0".into(),
            protocol: fleet_protocol::ProtocolRange::CURRENT,
            socket: std::path::PathBuf::from(format!(
                r"\\.\pipe\fleet-absent-ctx-{}",
                std::process::id()
            )),
            mcp_http: None,
        };
        std::fs::write(
            &ctx.paths.discovery,
            serde_json::to_vec(&discovery).unwrap(),
        )
        .unwrap();
        std::fs::write(&ctx.paths.token, b"tok-ctx\n").unwrap();

        let mut short_opts = Ctx::options();
        short_opts.handshake_timeout = Duration::from_millis(25);

        // Contention longer than handshake_timeout recovers across outer running_client ticks.
        let holder = hold_exclusive(ctx.paths.discovery.clone(), Duration::from_millis(95));
        let got = ctx
            .running_client_with(&short_opts, Duration::from_millis(500))
            .await
            .unwrap();
        holder.join().unwrap();
        assert!(got.is_none());

        // Persistent OS error 32 exhausts the budget and surfaces OS error 32.
        let holder = hold_exclusive(ctx.paths.discovery.clone(), Duration::from_millis(350));
        let started = tokio::time::Instant::now();
        let err = ctx
            .running_client_with(&short_opts, Duration::from_millis(90))
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
        holder.join().unwrap();
        assert!(
            elapsed >= Duration::from_millis(75) && elapsed < Duration::from_millis(280),
            "unexpected retry budget duration: {elapsed:?}"
        );
        let os_code = err.downcast_ref::<ClientError>().and_then(|e| match e {
            ClientError::Io { source, .. } => source.raw_os_error(),
            _ => None,
        });
        assert_eq!(os_code, Some(32), "{err:?}");

        // Default options (10s handshake_timeout > budget) clamp to budget on persistent OS error 32.
        let holder = hold_exclusive(ctx.paths.discovery.clone(), Duration::from_millis(350));
        let started = tokio::time::Instant::now();
        let err = ctx
            .running_client_with(&Ctx::options(), Duration::from_millis(90))
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
        holder.join().unwrap();
        assert!(
            elapsed >= Duration::from_millis(75) && elapsed < Duration::from_millis(280),
            "default options exceeded budget: {elapsed:?}"
        );
        let os_code = err.downcast_ref::<ClientError>().and_then(|e| match e {
            ClientError::Io { source, .. } => source.raw_os_error(),
            _ => None,
        });
        assert_eq!(os_code, Some(32), "{err:?}");

        // Non-sharing I/O errors fail without entering the retry loop.
        std::fs::remove_file(&ctx.paths.discovery).unwrap();
        std::fs::create_dir(&ctx.paths.discovery).unwrap();
        let started = tokio::time::Instant::now();
        assert!(
            ctx.running_client_with(&short_opts, Duration::from_secs(2))
                .await
                .is_err()
        );
        assert!(started.elapsed() < Duration::from_millis(150));
    }
}
