//! Per-invocation context: where the data root is and how to reach the
//! daemon.

use anyhow::{Context as _, Result};
use fleet_client::{Client, ClientError, ConnectOptions, Paths, SpawnOptions};
use fleet_protocol::ClientKind;

use crate::cli::Cli;

#[derive(Debug)]
pub(crate) enum RunningState {
    Running(Client),
    NotRunning,
    #[cfg(windows)]
    Starting,
}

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
        self.client_with_spawn_status()
            .await
            .map(|(client, _)| client)
    }

    /// Connects, starting the daemon if none is running, and reports whether
    /// this call connected to an existing daemon, launched and connected to
    /// its own daemon, or handed off after launching.
    pub(crate) async fn client_with_spawn_status(
        &self,
    ) -> Result<(Client, fleet_client::ConnectSpawnStatus)> {
        let options = Self::options();
        let connect = Client::connect_or_spawn_with_status(&self.paths, &options, &self.spawn);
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

    /// Default connect budget for non-spawning Windows CLI commands.
    #[cfg(windows)]
    pub(crate) const RUNNING_CONNECT_BUDGET: std::time::Duration =
        std::time::Duration::from_secs(3);

    /// Reads the verified startup marker within a bounded deadline on Windows.
    #[cfg(windows)]
    pub(crate) async fn starting_pid_until(&self, deadline: tokio::time::Instant) -> Option<u32> {
        self.paths.starting_pid_until(deadline).await
    }

    /// Reads the verified startup marker within a bounded 1-second deadline on Windows.
    #[cfg(windows)]
    pub(crate) async fn starting_pid_async(&self) -> Option<u32> {
        self.starting_pid_until(tokio::time::Instant::now() + std::time::Duration::from_secs(1))
            .await
    }

    /// Reads the startup marker without requiring an async state machine off Windows.
    #[cfg(not(windows))]
    pub(crate) fn starting_pid_async(&self) -> std::future::Ready<Option<u32>> {
        std::future::ready(self.paths.starting_pid())
    }

    #[cfg(windows)]
    pub(crate) fn is_outdated_discovery_error(error: &anyhow::Error) -> bool {
        error
            .downcast_ref::<ClientError>()
            .is_some_and(ClientError::is_outdated_discovery)
    }

    /// Classifies a non-spawning connect result for `start` and `restart`.
    pub(crate) fn classify_running(res: Result<Option<Client>>) -> Result<RunningState> {
        match res {
            Ok(Some(client)) => Ok(RunningState::Running(client)),
            Ok(None) => Ok(RunningState::NotRunning),
            #[cfg(windows)]
            Err(err) if Self::is_outdated_discovery_error(&err) => Ok(RunningState::Starting),
            Err(err) => Err(err),
        }
    }

    /// Bounded diagnostic budget for classifying the live Windows daemon lock
    /// after the full connect timeout has expired.
    #[cfg(windows)]
    pub(crate) const FALLBACK_CLASSIFY_BUDGET: std::time::Duration =
        std::time::Duration::from_millis(500);

    /// Returns the bounded diagnostic deadline for classifying the live
    /// Windows daemon lock after a connect loop ends without connecting.
    #[cfg(windows)]
    pub(crate) fn fallback_classify_deadline() -> tokio::time::Instant {
        tokio::time::Instant::now() + Self::FALLBACK_CLASSIFY_BUDGET
    }

    /// Classifies the live Windows daemon lock within `deadline` after an
    /// outdated-discovery retry loop ends without connecting.
    #[cfg(windows)]
    pub(crate) async fn classify_starting_fallback(
        &self,
        cmd_name: &str,
        deadline: tokio::time::Instant,
    ) -> Result<Option<Client>> {
        match self.paths.windows_startup_state_until(deadline).await {
            Ok(fleet_client::WindowsStartupState::NotRunning) => Ok(None),
            Ok(fleet_client::WindowsStartupState::Starting { pid: Some(pid) }) => {
                anyhow::bail!(
                    "fleetd is still starting (pid {pid}); retry `{cmd_name}` once startup finishes"
                )
            }
            Ok(fleet_client::WindowsStartupState::Starting { pid: None }) => {
                anyhow::bail!("fleetd is still starting; retry `{cmd_name}` once startup finishes")
            }
            Ok(fleet_client::WindowsStartupState::Ready { pid }) => {
                anyhow::bail!(
                    "could not connect to fleetd (pid {pid}) before timeout; retry `{cmd_name}`"
                )
            }
            Err(err) => Err(err).context("could not connect to the fleet daemon"),
        }
    }

    /// Connects to a running daemon; `None` when there is none (never
    /// starts one).
    pub(crate) async fn running_client(&self) -> Result<Option<Client>> {
        #[cfg(windows)]
        {
            self.running_client_with(&Self::options(), Self::RUNNING_CONNECT_BUDGET)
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
    pub(crate) async fn running_client_with(
        &self,
        options: &ConnectOptions,
        budget: std::time::Duration,
    ) -> Result<Option<Client>> {
        self.running_client_with_hook(options, budget, |_| {}).await
    }

    #[cfg(windows)]
    pub(crate) async fn running_client_with_hook(
        &self,
        options: &ConnectOptions,
        budget: std::time::Duration,
        on_retryable: impl FnMut(&ClientError),
    ) -> Result<Option<Client>> {
        let dl = tokio::time::Instant::now() + budget;
        self.running_client_until_with(options, dl, budget, on_retryable)
            .await
    }

    #[cfg(windows)]
    async fn running_client_until_with(
        &self,
        options: &ConnectOptions,
        dl: tokio::time::Instant,
        budget: std::time::Duration,
        mut on_retryable: impl FnMut(&ClientError),
    ) -> Result<Option<Client>> {
        let conn = fleet_client::Connector::new(self.paths.clone(), options.clone());
        let mut delay = std::time::Duration::from_millis(10);
        let timeout = || ClientError::Timeout {
            method: "connect",
            after: budget,
        };
        let mut last_retryable: Option<ClientError> = None;
        loop {
            match tokio::time::timeout_at(dl, conn.connect_until(dl)).await {
                Ok(Ok(client)) => return Ok(Some(client)),
                Ok(Err(ClientError::NotRunning(_))) => {
                    if tokio::time::Instant::now() >= dl {
                        let err = last_retryable.take().unwrap_or_else(timeout);
                        return Err(err).context("could not connect to the fleet daemon");
                    }
                    return Ok(None);
                }
                Ok(Err(error))
                    if error.is_outdated_discovery()
                        || matches!(
                            &error,
                            ClientError::Io { source, .. } if source.raw_os_error() == Some(32)
                        ) =>
                {
                    if tokio::time::Instant::now() >= dl {
                        return Err(error).context("could not connect to the fleet daemon");
                    }
                    on_retryable(&error);
                    last_retryable = Some(error);
                    tokio::time::sleep_until((tokio::time::Instant::now() + delay).min(dl)).await;
                    if tokio::time::Instant::now() >= dl {
                        let err = last_retryable.take().unwrap_or_else(timeout);
                        return Err(err).context("could not connect to the fleet daemon");
                    }
                    delay = (delay * 2).min(std::time::Duration::from_millis(100));
                }
                Ok(Err(ClientError::Timeout { .. })) if tokio::time::Instant::now() >= dl => {
                    let err = last_retryable.take().unwrap_or_else(timeout);
                    return Err(err).context("could not connect to the fleet daemon");
                }
                Ok(Err(error)) => {
                    return Err(error).context("could not connect to the fleet daemon");
                }
                Err(_) => {
                    let err = last_retryable.take().unwrap_or_else(timeout);
                    return Err(err).context("could not connect to the fleet daemon");
                }
            }
        }
    }
}

#[cfg(all(test, windows))]
pub(crate) mod tests {
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt as _;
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
        let home = tempfile::tempdir().unwrap();
        let ctx = test_ctx(home.path());
        std::fs::create_dir_all(&ctx.paths.run_dir).unwrap();
        let discovery = fleet_client::Discovery {
            pid: std::process::id(),
            started_at: fleet_core::Timestamp::now(),
            version: "0.1.0".into(),
            protocol: fleet_protocol::ProtocolRange::CURRENT,
            socket: std::path::PathBuf::from(format!(
                r"\\.\pipe\fleetd-{:016x}",
                std::process::id() ^ 0x9999
            )),
            mcp_http: None,
        };
        let wr = |p: &std::path::Path, b: &[u8]| {
            use std::io::Write as _;
            let _ = std::fs::remove_file(p);
            fleet_core::win_ipc_acl::create_private_file_new(p)
                .unwrap()
                .write_all(b)
                .unwrap();
        };
        fleet_core::win_ipc_acl::ensure_private_dir(&ctx.paths.run_dir).unwrap();
        wr(
            &ctx.paths.discovery,
            &serde_json::to_vec(&discovery).unwrap(),
        );
        wr(&ctx.paths.token, b"tok-ctx\n");

        let mut short_opts = Ctx::options();
        short_opts.handshake_timeout = Duration::from_millis(25);
        let e0 = ctx.running_client_with(&short_opts, Duration::ZERO).await;
        let e0 = e0.unwrap_err();
        assert!(matches!(
            e0.downcast_ref(),
            Some(ClientError::Timeout { .. })
        ));
        let live = ctx
            .running_client_with(&short_opts, Duration::from_secs(1))
            .await;
        assert!(live.unwrap().is_none());

        let mut open = OpenOptions::new();
        let held = open.read(true).share_mode(0).open(&ctx.paths.discovery);
        let held = held.unwrap();
        let started = tokio::time::Instant::now();
        let err = ctx
            .running_client_with(&short_opts, Duration::from_millis(90))
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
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
        let started = tokio::time::Instant::now();
        let err = ctx
            .running_client_with(&Ctx::options(), Duration::from_millis(90))
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
        drop(held);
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

    pub(crate) fn write_private(p: &std::path::Path, b: &[u8]) -> Result<()> {
        use std::io::Write as _;
        let tmp = p.with_extension("tmp");
        let _ = std::fs::remove_file(&tmp);
        let mut f = fleet_core::win_ipc_acl::create_private_file_new(&tmp)?;
        f.write_all(b)?;
        f.flush()?;
        drop(f);
        let dl = std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET;
        loop {
            match std::fs::rename(&tmp, p) {
                Ok(()) => return Ok(()),
                Err(e)
                    if matches!(e.raw_os_error(), Some(5 | 32))
                        && std::time::Instant::now() < dl =>
                {
                    std::thread::yield_now();
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    pub(crate) fn setup_bound_mock_home(
        home: &std::path::Path,
        pipe: &std::path::Path,
        token: &[u8],
        inst: fleet_protocol::Nonce,
        disc_pid: u32,
        disc_pipe: &std::path::Path,
    ) -> Result<(Ctx, std::fs::File, std::fs::File)> {
        use fleet_core::win_ipc_acl::{
            INSTANCE_MARKER_LEN as IL, INSTANCE_MARKER_OFFSET as IO, LOCK_HOLDER_LEN as HL,
            LOCK_HOLDER_OFFSET as HO, LOCK_MARKER_LEN as ML, LOCK_MARKER_OFFSET as MO, LockHolder,
            SHARING_RETRY_BUDGET, current_process_creation_time, ensure_private_dir,
            open_exclusive_lock_file_in_dir, try_lock_range as lock_r, unlock_range as unlock_r,
        };
        let ctx = Ctx {
            paths: Paths::new(home),
            json: true,
            spawn: SpawnOptions {
                fleetd_bin: Some(home.join("missing-fleetd")),
                timeout: Duration::from_secs(2),
                ..SpawnOptions::default()
            },
        };
        ensure_private_dir(&ctx.paths.home)?;
        ensure_private_dir(&ctx.paths.run_dir)?;
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&ctx.paths.run_dir)?;
        let dl = std::time::Instant::now() + SHARING_RETRY_BUDGET;
        let lf = open_exclusive_lock_file_in_dir(&dir_h, std::ffi::OsStr::new("fleetd.lock"), dl)?;
        assert!(lock_r(&lf, IO, IL, true)? && lock_r(&lf, HO, HL, true)?);
        LockHolder::new(
            std::process::id(),
            current_process_creation_time()?,
            pipe.to_string_lossy().into_owned(),
            inst.as_bytes(),
        )
        .write_to_file(&lf)?;
        assert!(lock_r(&lf, MO, ML, true)?);
        unlock_r(&lf, HO, HL)?;
        write_private(
            &ctx.paths.run_dir.join("pipe-name"),
            pipe.to_string_lossy().as_bytes(),
        )?;
        let mut tok_line = token.to_vec();
        tok_line.push(b'\n');
        write_private(&ctx.paths.token, &tok_line)?;
        let disc = serde_json::json!({
            "pid": disc_pid,
            "started_at": 0,
            "version": "0.1.0",
            "protocol": fleet_protocol::ProtocolRange::CURRENT,
            "socket": disc_pipe,
        });
        write_private(&ctx.paths.discovery, disc.to_string().as_bytes())?;
        Ok((ctx, lf, dir_h))
    }

    pub(crate) async fn accept_one_mock_pipe(
        pipe: std::path::PathBuf,
        token: Vec<u8>,
        inst: fleet_protocol::Nonce,
        expect_shutdown: bool,
    ) -> Result<bool> {
        use fleet_protocol::{
            Challenge, ClientMessage, Codec, DaemonInfo, Epoch, Manifest, Nonce, ProtocolRange,
            RequestBody, Response, ResponseBody, ServerCodec, ServerMessage, Welcome,
        };
        use futures::{SinkExt as _, StreamExt as _};
        let srv = tokio::net::windows::named_pipe::ServerOptions::new()
            .first_pipe_instance(true)
            .create(&pipe)?;
        srv.connect().await?;
        let pid = std::process::id();
        let mut io = tokio_util::codec::Framed::new(srv, ServerCodec::pre_auth(Codec::MessagePack));
        let Some(Ok(Ok(ClientMessage::Hello(h)))) = io.next().await else {
            anyhow::bail!("expected Hello");
        };
        io.codec_mut().set_codec(h.codec);
        let nonce = Nonce::random();
        let sp = h
            .client_nonce
            .map(|cn| fleet_protocol::server_token_proof(&token, &cn, &nonce, pid, &inst));
        io.send(ServerMessage::Challenge(Challenge {
            nonce,
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: Some(pid),
            instance_id: Some(inst),
            server_proof: sp,
            session_server_proof: None,
            remote_server_proof: None,
        }))
        .await?;
        anyhow::ensure!(matches!(
            io.next().await,
            Some(Ok(Ok(ClientMessage::Auth(_))))
        ));
        io.send(ServerMessage::Welcome(Welcome {
            protocol: 1,
            epoch: Epoch(1),
            daemon: DaemonInfo {
                pid,
                version: "mock".into(),
                started_at: fleet_core::Timestamp(0),
                build: None,
            },
            manifest: Manifest::current(),
        }))
        .await?;
        let mut saw_shutdown = false;
        if expect_shutdown
            && let Some(Ok(Ok(ClientMessage::Request(req)))) = io.next().await
            && matches!(req.body, RequestBody::Shutdown)
        {
            saw_shutdown = true;
            io.send(ServerMessage::Response(Response::ok(
                req.id,
                ResponseBody::Ok,
            )))
            .await?;
        }
        Ok(saw_shutdown)
    }
}
