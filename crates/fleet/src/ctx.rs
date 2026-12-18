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
        let session_home = (home.is_none()
            && matches!(cli.command, crate::cli::Command::Run { .. }))
        .then(fleet_core::session_credential::session_homes_from_env)
        .and_then(|homes| homes.into_iter().next());
        Self {
            paths: Paths::resolve(home.or(session_home.as_deref())),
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
        let (dl, mut delay) = (
            tokio::time::Instant::now() + std::time::Duration::from_secs(3),
            std::time::Duration::from_millis(10),
        );
        #[cfg_attr(
            not(windows),
            expect(clippy::never_loop, reason = "Windows retries outdated discovery")
        )]
        loop {
            match Client::connect_with(&self.paths, &Self::options()).await {
                Ok(client) => return Ok(Some(client)),
                Err(ClientError::NotRunning(_)) => return Ok(None),
                #[cfg(windows)]
                Err(error)
                    if (error.is_outdated_discovery()
                        || matches!(
                            &error,
                            ClientError::Io { source, .. } if source.raw_os_error() == Some(32)
                        ))
                        && tokio::time::Instant::now() < dl =>
                {
                    let remaining = dl.saturating_duration_since(tokio::time::Instant::now());
                    tokio::time::sleep(delay.min(remaining)).await;
                    delay = (delay * 2).min(std::time::Duration::from_millis(100));
                }
                Err(error) => return Err(error).context("could not connect to the fleet daemon"),
            }
        }
    }
}
