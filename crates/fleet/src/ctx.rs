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
                    let message = if self.paths.starting_pid().is_some() {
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

    /// Connects to a running daemon; `None` when there is none (never
    /// starts one).
    pub(crate) async fn running_client(&self) -> Result<Option<Client>> {
        match Client::connect_with(&self.paths, &Self::options()).await {
            Ok(client) => Ok(Some(client)),
            Err(ClientError::NotRunning(_)) => Ok(None),
            Err(error) => Err(error).context("could not connect to the fleet daemon"),
        }
    }
}
