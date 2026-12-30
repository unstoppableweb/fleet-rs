//! Per-invocation context: where the data root is and how to reach the
//! daemon.

use anyhow::{Context as _, Result};
use fleet_client::{Client, ClientError, ConnectOptions, Paths, SpawnOptions};
use fleet_protocol::ClientKind;

use crate::cli::Cli;

#[cfg(windows)]
#[derive(Debug)]
pub(crate) enum StatusOutcome {
    Connected(Client),
    Starting(u32),
    NotRunning,
}

#[derive(Debug)]
pub(crate) enum RunningState {
    Running(Client),
    NotRunning,
    #[cfg(windows)]
    Starting,
}

#[cfg(windows)]
#[derive(Debug)]
pub(crate) enum RestartRunningState {
    Running(Client),
    NotRunning,
    Starting(Option<fleet_client::WindowsDaemonIdentity>),
    Replaced(Client),
}

#[derive(Debug)]
pub(crate) struct Ctx {
    pub(crate) paths: Paths,
    pub(crate) json: bool,
    pub(crate) spawn: SpawnOptions,
}

impl Ctx {
    pub(crate) const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_mins(10);
    pub(crate) const LONG_REQUEST: std::time::Duration = std::time::Duration::from_hours(3);

    pub(crate) fn new(cli: &Cli) -> Self {
        let home = cli.home.as_deref().filter(|p| !p.as_os_str().is_empty());
        let session_home = (home.is_none()
            && matches!(cli.command, crate::cli::Command::Run { .. }))
        .then(fleet_core::session_credential::session_homes_from_env)
        .and_then(|homes| homes.into_iter().next());
        let spawn = SpawnOptions {
            no_start: cli.no_start,
            fleetd_bin: cli.fleetd.clone().filter(|p| !p.as_os_str().is_empty()),
            ..SpawnOptions::default()
        };
        // Without a start there is no start to wait for.
        #[cfg(windows)]
        let spawn = if cli.no_start {
            spawn.timeout(Self::RUNNING_CONNECT_BUDGET)
        } else {
            spawn
        };
        Self {
            paths: Paths::resolve(home.or(session_home.as_deref())),
            json: cli.json.is_some(),
            spawn,
        }
    }

    fn options() -> ConnectOptions {
        use fleet_protocol::handshake::feature::REPLAYED_TURN_REPLIES;
        let mut options = ConnectOptions::new(ClientKind::Cli, "fleet")
            .request_timeout(Some(Self::REQUEST_TIMEOUT))
            .build_id(crate::BUILD_ID)
            .queued_turn_replies()
            .held_turn_replies();
        options.features.push(REPLAYED_TURN_REPLIES.into());
        options
    }

    /// The options every command connects with (they carry the session
    /// credential, if this runs inside an agent session).
    pub(crate) fn connect_options() -> ConnectOptions {
        Self::options()
    }

    /// Connects, starting the daemon if none is running.
    pub(crate) async fn client(&self) -> Result<Client> {
        let (client, status) = self.client_with_spawn_status().await?;
        if cfg!(windows)
            && status.connected_to_spawned()
            && tokio::time::timeout(std::time::Duration::from_secs(2), client.daemon_status())
                .await
                .is_ok_and(|r| r.is_ok_and(|s| s.in_job))
        {
            crate::out::note(
                "fleetd runs in this window's job; it can end when you close this window.",
            );
        }
        Ok(client)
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
                _ = progress.tick(), if !shown && !self.spawn.no_start => {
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

    /// Reads the startup marker with a bounded deadline on Windows.
    #[cfg(windows)]
    pub(crate) async fn starting_pid_async(&self) -> Option<u32> {
        let dl = tokio::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET;
        self.paths.starting_pid_until(dl).await.ok().flatten()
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
        fleet_client::spawn::FALLBACK_CLASSIFY_BUDGET;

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
        self.running_client_with_clock_for(&RealClock, options, budget)
            .await
    }

    #[cfg(all(test, windows))]
    pub(crate) async fn running_client_with_hook(
        &self,
        options: &ConnectOptions,
        budget: std::time::Duration,
        on_retryable: impl FnMut(&ClientError),
    ) -> Result<Option<Client>> {
        self.running_client_with_clock_for_hook(&RealClock, options, budget, on_retryable)
            .await
    }

    #[cfg(windows)]
    pub(crate) async fn running_client_with_clock_for<C: ProbeClock>(
        &self,
        clock: &C,
        options: &ConnectOptions,
        budget: std::time::Duration,
    ) -> Result<Option<Client>> {
        self.running_client_with_clock_for_hook(clock, options, budget, |_| {})
            .await
    }

    #[cfg(windows)]
    async fn running_client_with_clock_for_hook<C: ProbeClock>(
        &self,
        clock: &C,
        options: &ConnectOptions,
        budget: std::time::Duration,
        on_retryable: impl FnMut(&ClientError),
    ) -> Result<Option<Client>> {
        let conn = fleet_client::Connector::new(self.paths.clone(), options.clone());
        self.running_client_with_clock_and_hook(
            clock,
            budget,
            move |dl| {
                let conn = conn.clone();
                let io_dl = clock.op_deadline(dl);
                async move { conn.connect_until(io_dl).await }
            },
            on_retryable,
        )
        .await
    }

    #[cfg(all(windows, test))]
    pub(crate) async fn running_client_with_virtual_clock(
        &self,
        options: &ConnectOptions,
        budget: std::time::Duration,
    ) -> Result<Option<Client>> {
        let clock = VirtualClock::with_io_timeout(std::time::Duration::from_secs(3));
        self.running_client_with_clock_for(&clock, options, budget)
            .await
    }

    #[cfg(all(windows, test))]
    async fn running_client_with_clock<C, F>(
        &self,
        clock: &C,
        budget: std::time::Duration,
        connect_op: impl FnMut(C::Instant) -> F,
    ) -> Result<Option<Client>>
    where
        C: ProbeClock,
        F: std::future::Future<Output = fleet_client::Result<Client>>,
    {
        self.running_client_with_clock_and_hook(clock, budget, connect_op, |_| {})
            .await
    }

    #[cfg(windows)]
    async fn running_client_with_clock_and_hook<C, F>(
        &self,
        clock: &C,
        budget: std::time::Duration,
        mut connect_op: impl FnMut(C::Instant) -> F,
        mut on_retryable: impl FnMut(&ClientError),
    ) -> Result<Option<Client>>
    where
        C: ProbeClock,
        F: std::future::Future<Output = fleet_client::Result<Client>>,
    {
        let (dl, mut delay) = (
            C::add(clock.now(), budget),
            std::time::Duration::from_millis(10),
        );
        let min_attempt = (budget / 8).min(std::time::Duration::from_millis(25));
        let timeout = || ClientError::Timeout {
            method: "connect",
            after: budget,
        };
        let mut last_retryable: Option<ClientError> = None;
        loop {
            match clock.timeout_at(dl, connect_op(dl)).await {
                Ok(Ok(client)) => return Ok(Some(client)),
                Ok(Err(ClientError::NotRunning(_))) => {
                    if clock.now() >= dl {
                        return Err(timeout()).context("could not connect to the fleet daemon");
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
                    if C::saturating_since(dl, clock.now()) <= min_attempt {
                        return Err(error).context("could not connect to the fleet daemon");
                    }
                    on_retryable(&error);
                    last_retryable = Some(error);
                    clock.sleep_until(C::add(clock.now(), delay).min(dl)).await;
                    if C::saturating_since(dl, clock.now()) <= min_attempt {
                        let err = last_retryable.take().unwrap_or_else(timeout);
                        return Err(err).context("could not connect to the fleet daemon");
                    }
                    delay = (delay * 2).min(std::time::Duration::from_millis(100));
                }
                Ok(Err(ClientError::Timeout { .. })) | Err(()) => {
                    let err = last_retryable
                        .take()
                        .filter(|e| {
                            matches!(
                                e,
                                ClientError::Io { source, .. } if source.raw_os_error() == Some(32)
                            )
                        })
                        .unwrap_or_else(timeout);
                    return Err(err).context("could not connect to the fleet daemon");
                }
                Ok(Err(error)) => {
                    return Err(error).context("could not connect to the fleet daemon");
                }
            }
        }
    }

    #[cfg(windows)]
    pub(crate) async fn running_state_for_restart(&self) -> Result<RestartRunningState> {
        self.running_state_for_restart_with(&Self::options(), Self::RUNNING_CONNECT_BUDGET)
            .await
    }

    #[cfg(windows)]
    pub(crate) async fn running_state_for_restart_with(
        &self,
        options: &ConnectOptions,
        budget: std::time::Duration,
    ) -> Result<RestartRunningState> {
        let conn = fleet_client::Connector::new(self.paths.clone(), options.clone());
        self.running_state_for_restart_with_op(budget, move |dl| {
            let conn = conn.clone();
            async move { conn.connect_until_observing_holder(dl).await }
        })
        .await
    }

    #[cfg(windows)]
    pub(crate) async fn running_state_for_restart_with_op<F>(
        &self,
        budget: std::time::Duration,
        mut connect_op: impl FnMut(tokio::time::Instant) -> F,
    ) -> Result<RestartRunningState>
    where
        F: std::future::Future<
                Output = (
                    fleet_client::Result<Client>,
                    Option<fleet_client::WindowsDaemonIdentity>,
                ),
            >,
    {
        let (dl, mut delay) = (
            tokio::time::Instant::now() + budget,
            std::time::Duration::from_millis(10),
        );
        let min_attempt = (budget / 8).min(std::time::Duration::from_millis(25));
        let timeout = || ClientError::Timeout {
            method: "connect",
            after: budget,
        };
        let mut last_retryable: Option<ClientError> = None;
        let mut observed: Option<Option<fleet_client::WindowsDaemonIdentity>> = None;
        loop {
            match tokio::time::timeout_at(dl, connect_op(dl)).await {
                Ok((Ok(client), first_holder)) => {
                    let expected = observed.unwrap_or(first_holder);
                    return Ok(match expected {
                        Some(obs) if client.windows_daemon_identity() == Some(obs) => {
                            RestartRunningState::Running(client)
                        }
                        _ => RestartRunningState::Replaced(client),
                    });
                }
                Ok((Err(ClientError::NotRunning(_)), _)) => {
                    if tokio::time::Instant::now() >= dl {
                        return Err(timeout()).context("could not connect to the fleet daemon");
                    }
                    return Ok(RestartRunningState::NotRunning);
                }
                Ok((Err(error), first_holder))
                    if error.is_outdated_discovery()
                        || matches!(
                            &error,
                            ClientError::Io { source, .. } if source.raw_os_error() == Some(32)
                        ) =>
                {
                    if observed.is_none()
                        && (error.is_outdated_discovery() || first_holder.is_some())
                    {
                        observed = Some(first_holder);
                    }
                    if dl.saturating_duration_since(tokio::time::Instant::now()) <= min_attempt {
                        if error.is_outdated_discovery() {
                            return Ok(RestartRunningState::Starting(observed.flatten()));
                        }
                        return Err(error).context("could not connect to the fleet daemon");
                    }
                    last_retryable = Some(error);
                    tokio::time::sleep_until((tokio::time::Instant::now() + delay).min(dl)).await;
                    if dl.saturating_duration_since(tokio::time::Instant::now()) <= min_attempt {
                        let err = last_retryable.take().unwrap_or_else(timeout);
                        if err.is_outdated_discovery() {
                            return Ok(RestartRunningState::Starting(observed.flatten()));
                        }
                        return Err(err).context("could not connect to the fleet daemon");
                    }
                    delay = (delay * 2).min(std::time::Duration::from_millis(100));
                }
                Ok((Err(ClientError::Timeout { .. }), _)) | Err(_) => {
                    let err = last_retryable
                        .take()
                        .filter(|e| {
                            matches!(
                                e,
                                ClientError::Io { source, .. } if source.raw_os_error() == Some(32)
                            )
                        })
                        .unwrap_or_else(timeout);
                    return Err(err).context("could not connect to the fleet daemon");
                }
                Ok((Err(error), _)) => {
                    return Err(error).context("could not connect to the fleet daemon");
                }
            }
        }
    }

    #[cfg(windows)]
    pub(crate) async fn probe_status_with(
        &self,
        options: &ConnectOptions,
        budget: std::time::Duration,
    ) -> Result<StatusOutcome> {
        let conn = fleet_client::Connector::new(self.paths.clone(), options.clone());
        let paths = self.paths.clone();
        self.probe_status_with_ops(
            budget,
            move |dl| {
                let conn = conn.clone();
                async move { conn.probe_status_until(dl).await }
            },
            move |dl| {
                let paths = paths.clone();
                async move { paths.starting_pid_until(dl).await }
            },
        )
        .await
    }

    #[cfg(all(windows, test))]
    pub(crate) async fn probe_status_with_virtual_clock(
        &self,
        options: &ConnectOptions,
        budget: std::time::Duration,
    ) -> Result<StatusOutcome> {
        let conn = fleet_client::Connector::new(self.paths.clone(), options.clone());
        let paths = self.paths.clone();
        let io_limit = std::time::Duration::from_secs(3);
        let clock = VirtualClock::with_io_timeout(io_limit);
        self.probe_status_with_clock(
            &clock,
            budget,
            move |_| {
                let conn = conn.clone();
                async move {
                    conn.probe_status_until(tokio::time::Instant::now() + io_limit)
                        .await
                }
            },
            move |_| {
                let paths = paths.clone();
                async move {
                    paths
                        .starting_pid_until(tokio::time::Instant::now() + io_limit)
                        .await
                }
            },
        )
        .await
    }

    #[cfg(windows)]
    pub(crate) async fn probe_status_with_ops<F, S>(
        &self,
        budget: std::time::Duration,
        probe_op: impl FnMut(tokio::time::Instant) -> F,
        starting_op: impl FnMut(tokio::time::Instant) -> S,
    ) -> Result<StatusOutcome>
    where
        F: std::future::Future<Output = fleet_client::Result<(Option<Client>, bool)>>,
        S: std::future::Future<Output = fleet_client::Result<Option<u32>>>,
    {
        self.probe_status_with_clock(&RealClock, budget, probe_op, starting_op)
            .await
    }

    #[cfg(windows)]
    async fn probe_status_with_clock<C, F, S>(
        &self,
        clock: &C,
        budget: std::time::Duration,
        mut probe_op: impl FnMut(C::Instant) -> F,
        mut starting_op: impl FnMut(C::Instant) -> S,
    ) -> Result<StatusOutcome>
    where
        C: ProbeClock,
        F: std::future::Future<Output = fleet_client::Result<(Option<Client>, bool)>>,
        S: std::future::Future<Output = fleet_client::Result<Option<u32>>>,
    {
        let dl = C::add(clock.now(), budget);
        let timeout = || ClientError::Timeout {
            method: "connect",
            after: budget,
        };
        if budget.is_zero() {
            return Err(timeout()).context("could not connect to the fleet daemon");
        }
        let fallback_reserve = (budget / 4).min(std::time::Duration::from_millis(500));
        let retry_dl = C::checked_sub(dl, fallback_reserve).unwrap_or(dl);
        let mut delay = std::time::Duration::from_millis(10);
        let outdated = loop {
            match clock.timeout_at(dl, probe_op(dl)).await {
                Ok(Ok((Some(client), _))) => return Ok(StatusOutcome::Connected(client)),
                Ok(Ok((None, has_discovery))) => {
                    if clock.now() >= dl {
                        return Err(timeout()).context("could not connect to the fleet daemon");
                    }
                    let starting = match clock.timeout_at(dl, starting_op(dl)).await {
                        Ok(res) => res.context("could not probe starting fleet daemon")?,
                        Err(()) => {
                            return Err(timeout()).context("could not connect to the fleet daemon");
                        }
                    };
                    if let Some(pid) = starting {
                        return Ok(StatusOutcome::Starting(pid));
                    }
                    if clock.now() >= dl {
                        return if has_discovery {
                            Err(ClientError::NotRunning(self.paths.discovery.clone()))
                                .context("discovery file does not match a running fleet daemon")
                        } else {
                            Ok(StatusOutcome::NotRunning)
                        };
                    }
                    return self
                        .classify_final_status_probe(clock, dl, budget, probe_op(dl))
                        .await;
                }
                Ok(Err(error)) if error.is_outdated_discovery() => {
                    if clock.now() >= retry_dl {
                        break error;
                    }
                    clock
                        .sleep_until(C::add(clock.now(), delay).min(retry_dl))
                        .await;
                    if clock.now() >= retry_dl {
                        break error;
                    }
                    delay = (delay * 2).min(std::time::Duration::from_millis(100));
                }
                Ok(Err(error))
                    if matches!(
                        &error,
                        ClientError::Io { source, .. } if source.raw_os_error() == Some(32)
                    ) =>
                {
                    if clock.now() >= dl {
                        return Err(error).context("could not connect to the fleet daemon");
                    }
                    clock.sleep_until(C::add(clock.now(), delay).min(dl)).await;
                    if clock.now() >= dl {
                        return Err(error).context("could not connect to the fleet daemon");
                    }
                    delay = (delay * 2).min(std::time::Duration::from_millis(100));
                }
                Ok(Err(ClientError::Timeout { .. })) | Err(()) => {
                    return Err(timeout()).context("could not connect to the fleet daemon");
                }
                Ok(Err(error)) => {
                    return Err(error).context("could not connect to the fleet daemon");
                }
            }
        };
        if clock.now() >= dl {
            return Err(timeout()).context("could not connect to the fleet daemon");
        }
        let starting = match clock.timeout_at(dl, starting_op(dl)).await {
            Ok(res) => res.context("could not probe starting fleet daemon")?,
            Err(()) => return Err(timeout()).context("could not connect to the fleet daemon"),
        };
        if let Some(pid) = starting {
            return Ok(StatusOutcome::Starting(pid));
        }
        if clock.now() >= dl {
            return Err(outdated).context("could not connect to the fleet daemon");
        }
        self.classify_final_status_probe(clock, dl, budget, probe_op(dl))
            .await
    }

    #[cfg(windows)]
    async fn classify_final_status_probe<C, F>(
        &self,
        clock: &C,
        dl: C::Instant,
        budget: std::time::Duration,
        probe: F,
    ) -> Result<StatusOutcome>
    where
        C: ProbeClock,
        F: std::future::Future<Output = fleet_client::Result<(Option<Client>, bool)>>,
    {
        let timeout = || ClientError::Timeout {
            method: "connect",
            after: budget,
        };
        match clock.timeout_at(dl, probe).await {
            Ok(Ok((Some(client), _))) => Ok(StatusOutcome::Connected(client)),
            Ok(Ok((None, true))) => Err(ClientError::NotRunning(self.paths.discovery.clone()))
                .context("discovery file does not match a running fleet daemon"),
            Ok(Ok((None, false))) => Ok(StatusOutcome::NotRunning),
            Ok(Err(ClientError::Timeout { .. })) | Err(()) => {
                Err(timeout()).context("could not connect to the fleet daemon")
            }
            Ok(Err(error)) => Err(error).context("could not connect to the fleet daemon"),
        }
    }
}

#[cfg(windows)]
pub(crate) trait ProbeClock {
    type Instant: Copy + Ord;
    fn now(&self) -> Self::Instant;
    fn add(at: Self::Instant, dur: std::time::Duration) -> Self::Instant;
    fn checked_sub(at: Self::Instant, dur: std::time::Duration) -> Option<Self::Instant>;
    fn saturating_since(end: Self::Instant, start: Self::Instant) -> std::time::Duration;
    fn op_deadline(&self, dl: Self::Instant) -> tokio::time::Instant;
    fn sleep_until(&self, at: Self::Instant) -> impl std::future::Future<Output = ()>;
    fn timeout_at<F: std::future::Future>(
        &self,
        dl: Self::Instant,
        fut: F,
    ) -> impl std::future::Future<Output = std::result::Result<F::Output, ()>>;
}

#[cfg(windows)]
pub(crate) struct RealClock;

#[cfg(windows)]
impl ProbeClock for RealClock {
    type Instant = tokio::time::Instant;

    fn now(&self) -> Self::Instant {
        tokio::time::Instant::now()
    }

    fn add(at: Self::Instant, dur: std::time::Duration) -> Self::Instant {
        at + dur
    }

    fn checked_sub(at: Self::Instant, dur: std::time::Duration) -> Option<Self::Instant> {
        at.checked_sub(dur)
    }

    fn saturating_since(end: Self::Instant, start: Self::Instant) -> std::time::Duration {
        end.saturating_duration_since(start)
    }

    fn op_deadline(&self, dl: Self::Instant) -> tokio::time::Instant {
        dl
    }

    fn sleep_until(&self, at: Self::Instant) -> impl std::future::Future<Output = ()> {
        tokio::time::sleep_until(at)
    }

    async fn timeout_at<F: std::future::Future>(
        &self,
        dl: Self::Instant,
        fut: F,
    ) -> std::result::Result<F::Output, ()> {
        tokio::time::timeout_at(dl, fut).await.map_err(|_| ())
    }
}

#[cfg(all(windows, test))]
pub(crate) struct VirtualClock {
    now_ns: std::sync::Arc<std::sync::atomic::AtomicU64>,
    io_timeout: Option<std::time::Duration>,
}

#[cfg(all(windows, test))]
impl VirtualClock {
    fn instant_timeout() -> Self {
        Self {
            now_ns: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            io_timeout: None,
        }
    }

    pub(crate) fn with_io_timeout(io_timeout: std::time::Duration) -> Self {
        Self {
            now_ns: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            io_timeout: Some(io_timeout),
        }
    }

    fn advance_to(&self, at: std::time::Duration) {
        let target = u64::try_from(at.as_nanos()).unwrap_or(u64::MAX);
        self.now_ns
            .fetch_max(target, std::sync::atomic::Ordering::AcqRel);
    }
}

#[cfg(all(windows, test))]
impl ProbeClock for VirtualClock {
    type Instant = std::time::Duration;

    fn now(&self) -> Self::Instant {
        std::time::Duration::from_nanos(self.now_ns.load(std::sync::atomic::Ordering::Acquire))
    }

    fn add(at: Self::Instant, dur: std::time::Duration) -> Self::Instant {
        at.saturating_add(dur)
    }

    fn checked_sub(at: Self::Instant, dur: std::time::Duration) -> Option<Self::Instant> {
        at.checked_sub(dur)
    }

    fn saturating_since(end: Self::Instant, start: Self::Instant) -> std::time::Duration {
        end.saturating_sub(start)
    }

    fn op_deadline(&self, _dl: Self::Instant) -> tokio::time::Instant {
        tokio::time::Instant::now() + self.io_timeout.unwrap_or(std::time::Duration::ZERO)
    }

    async fn sleep_until(&self, at: Self::Instant) {
        self.advance_to(at);
    }

    async fn timeout_at<F: std::future::Future>(
        &self,
        dl: Self::Instant,
        fut: F,
    ) -> std::result::Result<F::Output, ()> {
        if self.now() >= dl {
            return Err(());
        }
        if let Some(io_timeout) = self.io_timeout {
            return tokio::time::timeout(io_timeout, fut).await.map_err(|_| ());
        }
        let mut fut = std::pin::pin!(fut);
        std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
            std::task::Poll::Ready(val) => std::task::Poll::Ready(Ok(val)),
            std::task::Poll::Pending => {
                self.advance_to(dl);
                std::task::Poll::Ready(Err(()))
            }
        })
        .await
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
        use std::sync::atomic::{AtomicUsize, Ordering};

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

        let e0 = ctx
            .running_client_with(&Ctx::options(), Duration::ZERO)
            .await
            .unwrap_err();
        assert!(matches!(
            e0.downcast_ref(),
            Some(ClientError::Timeout { .. })
        ));
        let live = ctx
            .running_client_with(&Ctx::options(), Duration::from_secs(3))
            .await;
        assert!(live.unwrap().is_none());

        // Virtual-clock sharing violation retries until budget exhaustion and returns OS error 32.
        let retry_clock = VirtualClock::instant_timeout();
        let retry_calls = AtomicUsize::new(0);
        let err = ctx
            .running_client_with_clock(&retry_clock, Duration::from_millis(200), |_| {
                retry_calls.fetch_add(1, Ordering::AcqRel);
                async {
                    Err(ClientError::Io {
                        context: "read discovery".into(),
                        source: std::io::Error::from_raw_os_error(32),
                    })
                }
            })
            .await
            .unwrap_err();
        assert_eq!(retry_calls.load(Ordering::Acquire), 5);
        assert_eq!(retry_clock.now(), Duration::from_millis(200));
        let os_code = err.downcast_ref::<ClientError>().and_then(|e| match e {
            ClientError::Io { source, .. } => source.raw_os_error(),
            _ => None,
        });
        assert_eq!(os_code, Some(32), "{err:?}");

        // Real exclusive discovery lock returns OS error 32 within bounded budget even with 10s
        // default handshake_timeout.
        let mut open = OpenOptions::new();
        let held = open.read(true).share_mode(0).open(&ctx.paths.discovery);
        let held = held.unwrap();
        let err = ctx
            .running_client_with(&Ctx::options(), Duration::from_millis(250))
            .await
            .unwrap_err();
        drop(held);
        let os_code = err.downcast_ref::<ClientError>().and_then(|e| match e {
            ClientError::Io { source, .. } => source.raw_os_error(),
            _ => None,
        });
        assert_eq!(os_code, Some(32), "{err:?}");

        // Non-sharing I/O errors fail without entering the retry loop.
        let non_share_clock = VirtualClock::instant_timeout();
        let non_share_calls = AtomicUsize::new(0);
        let non_share_err = ctx
            .running_client_with_clock(&non_share_clock, Duration::from_secs(2), |_| {
                non_share_calls.fetch_add(1, Ordering::AcqRel);
                async {
                    Err(ClientError::Io {
                        context: "read discovery".into(),
                        source: std::io::Error::from(std::io::ErrorKind::PermissionDenied),
                    })
                }
            })
            .await
            .unwrap_err();
        assert_eq!(non_share_calls.load(Ordering::Acquire), 1);
        assert_eq!(non_share_clock.now(), Duration::ZERO);
        assert!(matches!(
            non_share_err.downcast_ref::<ClientError>(),
            Some(ClientError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::PermissionDenied
        ));

        std::fs::remove_file(&ctx.paths.discovery).unwrap();
        std::fs::create_dir(&ctx.paths.discovery).unwrap();
        assert!(
            ctx.running_client_with(&Ctx::options(), Duration::from_secs(2))
                .await
                .is_err()
        );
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

    #[tokio::test(flavor = "current_thread")]
    async fn later_probe_timeout_is_not_replaced_by_earlier_outdated_discovery() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let home = tempfile::tempdir().unwrap();
        let ctx = test_ctx(home.path());
        let outdated = || ClientError::Io {
            context: "verify discovery pid".into(),
            source: fleet_core::win_ipc_acl::outdated_pipe_server_pid(1, 2),
        };

        let clock1 = VirtualClock::instant_timeout();
        let calls = AtomicUsize::new(0);
        let err = ctx
            .running_client_with_clock(&clock1, Duration::from_millis(200), |_| {
                let n = calls.fetch_add(1, Ordering::AcqRel);
                async move {
                    if n == 0 {
                        Err(outdated())
                    } else {
                        Err(ClientError::Timeout {
                            method: "connect",
                            after: Duration::ZERO,
                        })
                    }
                }
            })
            .await
            .unwrap_err();
        assert_eq!(calls.load(Ordering::Acquire), 2);
        assert_eq!(clock1.now(), Duration::from_millis(10));
        assert!(
            matches!(
                err.downcast_ref::<ClientError>(),
                Some(ClientError::Timeout { .. })
            ),
            "{err:?}"
        );
        assert!(!Ctx::is_outdated_discovery_error(&err));

        let clock2 = VirtualClock::instant_timeout();
        let probe_calls = AtomicUsize::new(0);
        let start_calls = AtomicUsize::new(0);
        let status_err = ctx
            .probe_status_with_clock(
                &clock2,
                Duration::from_millis(200),
                |_| {
                    let n = probe_calls.fetch_add(1, Ordering::AcqRel);
                    async move {
                        if n == 0 {
                            Err(outdated())
                        } else {
                            Err(ClientError::Timeout {
                                method: "connect",
                                after: Duration::ZERO,
                            })
                        }
                    }
                },
                |_| {
                    start_calls.fetch_add(1, Ordering::AcqRel);
                    async { Ok(Some(std::process::id())) }
                },
            )
            .await
            .unwrap_err();
        assert_eq!(probe_calls.load(Ordering::Acquire), 2);
        assert_eq!(start_calls.load(Ordering::Acquire), 0);
        assert_eq!(clock2.now(), Duration::from_millis(10));
        assert!(
            matches!(
                status_err.downcast_ref::<ClientError>(),
                Some(ClientError::Timeout { .. })
            ),
            "{status_err:?}"
        );

        // A stalled second probe also ends in Timeout without running the starting fallback.
        let clock3 = VirtualClock::instant_timeout();
        let stall_calls = AtomicUsize::new(0);
        let stall_start_calls = AtomicUsize::new(0);
        let stall_err = ctx
            .probe_status_with_clock(
                &clock3,
                Duration::from_millis(200),
                |_| {
                    let n = stall_calls.fetch_add(1, Ordering::AcqRel);
                    async move {
                        if n == 0 {
                            Err(outdated())
                        } else {
                            std::future::pending().await
                        }
                    }
                },
                |_| {
                    stall_start_calls.fetch_add(1, Ordering::AcqRel);
                    async { Ok(Some(std::process::id())) }
                },
            )
            .await
            .unwrap_err();
        assert_eq!(stall_calls.load(Ordering::Acquire), 2);
        assert_eq!(stall_start_calls.load(Ordering::Acquire), 0);
        assert_eq!(clock3.now(), Duration::from_millis(200));
        assert!(
            matches!(
                stall_err.downcast_ref::<ClientError>(),
                Some(ClientError::Timeout { .. })
            ),
            "{stall_err:?}"
        );
    }

    async fn test_connected_client(
        pid: u32,
    ) -> fleet_client::Result<(Client, tokio::task::JoinHandle<()>)> {
        use fleet_protocol::{
            ClientMessage, Codec, DaemonInfo, Epoch, Manifest, ProtocolRange, ServerCodec,
            ServerMessage, Welcome,
        };
        use futures::{SinkExt as _, StreamExt as _};

        let (a, b) = tokio::io::duplex(64 * 1024);
        let daemon = tokio::spawn(async move {
            let mut io =
                tokio_util::codec::Framed::new(b, ServerCodec::pre_auth(Codec::MessagePack));
            let Some(Ok(Ok(ClientMessage::Hello(hello)))) = io.next().await else {
                return;
            };
            io.codec_mut().set_codec(hello.codec);
            let nonce = fleet_protocol::Nonce::random();
            let instance_id = fleet_protocol::Nonce::random();
            if io
                .send(ServerMessage::Challenge(fleet_protocol::Challenge {
                    nonce,
                    server_protocol: ProtocolRange::CURRENT,
                    daemon_pid: Some(pid),
                    instance_id: Some(instance_id),
                    server_proof: hello.client_nonce.map(|cn| {
                        fleet_protocol::server_token_proof(b"token", &cn, &nonce, pid, &instance_id)
                    }),
                    session_server_proof: None,
                    remote_server_proof: None,
                }))
                .await
                .is_err()
            {
                return;
            }
            let Some(Ok(Ok(ClientMessage::Auth(_)))) = io.next().await else {
                return;
            };
            let _ = io
                .send(ServerMessage::Welcome(Welcome {
                    protocol: 1,
                    epoch: Epoch(1),
                    daemon: DaemonInfo {
                        pid,
                        version: "0.1.0".into(),
                        started_at: fleet_core::Timestamp(0),
                        build: None,
                    },
                    manifest: Manifest::current(),
                }))
                .await;
            while io.next().await.is_some() {}
        });
        let options = fleet_client::ConnectOptions {
            session_credential: None,
            ..fleet_client::ConnectOptions::default()
        };
        let client = Client::handshake_over(a, b"token", &options).await?;
        Ok((client, daemon))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn probe_status_fallback_probes_once_more_when_marker_clears_during_sleep() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let home = tempfile::tempdir().unwrap();
        let ctx = test_ctx(home.path());
        let outdated = || ClientError::Io {
            context: "verify discovery pid".into(),
            source: fleet_core::win_ipc_acl::outdated_pipe_server_pid(1, 2),
        };
        let (client, daemon) = test_connected_client(4242).await.unwrap();

        // Retry loop sleeps across the fallback cutoff; marker clears and successor serves before
        // the remaining deadline expires.
        let clock = VirtualClock::instant_timeout();
        let pre_fallback_probes = AtomicUsize::new(0);
        let post_fallback_probes = AtomicUsize::new(0);
        let start_calls = AtomicUsize::new(0);
        let outcome = ctx
            .probe_status_with_clock(
                &clock,
                Duration::from_millis(200),
                |_| {
                    let after_start = start_calls.load(Ordering::Acquire) > 0;
                    if after_start {
                        post_fallback_probes.fetch_add(1, Ordering::AcqRel);
                    } else {
                        pre_fallback_probes.fetch_add(1, Ordering::AcqRel);
                    }
                    let ready = client.clone();
                    async move {
                        if after_start {
                            Ok((Some(ready), true))
                        } else {
                            Err(outdated())
                        }
                    }
                },
                |_| {
                    start_calls.fetch_add(1, Ordering::AcqRel);
                    async { Ok(None) }
                },
            )
            .await
            .unwrap();
        assert_eq!(pre_fallback_probes.load(Ordering::Acquire), 4);
        assert_eq!(start_calls.load(Ordering::Acquire), 1);
        assert_eq!(post_fallback_probes.load(Ordering::Acquire), 1);
        assert_eq!(clock.now(), Duration::from_millis(150));
        match outcome {
            StatusOutcome::Connected(connected) => assert_eq!(connected.daemon().pid, 4242),
            StatusOutcome::Starting(_) | StatusOutcome::NotRunning => {
                panic!("expected Connected outcome from final fallback probe")
            }
        }
        drop(client);
        let _ = daemon.await;

        // If the final fallback probe stalls past the deadline, return Timeout rather than cached
        // outdated discovery.
        let stall_clock = VirtualClock::instant_timeout();
        let stall_start_calls = AtomicUsize::new(0);
        let stall_post_probes = AtomicUsize::new(0);
        let stall_err = ctx
            .probe_status_with_clock(
                &stall_clock,
                Duration::from_millis(200),
                |_| {
                    let after_start = stall_start_calls.load(Ordering::Acquire) > 0;
                    if after_start {
                        stall_post_probes.fetch_add(1, Ordering::AcqRel);
                    }
                    async move {
                        if after_start {
                            std::future::pending().await
                        } else {
                            Err(outdated())
                        }
                    }
                },
                |_| {
                    stall_start_calls.fetch_add(1, Ordering::AcqRel);
                    async { Ok(None) }
                },
            )
            .await
            .unwrap_err();
        assert_eq!(stall_start_calls.load(Ordering::Acquire), 1);
        assert_eq!(stall_post_probes.load(Ordering::Acquire), 1);
        assert_eq!(stall_clock.now(), Duration::from_millis(200));
        assert!(
            matches!(
                stall_err.downcast_ref::<ClientError>(),
                Some(ClientError::Timeout { .. })
            ),
            "{stall_err:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn probe_status_probes_once_more_when_marker_is_absent_after_leftover() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let home = tempfile::tempdir().unwrap();
        let ctx = test_ctx(home.path());
        let (client, daemon) = test_connected_client(4242).await.unwrap();

        // Successor publishes discovery and clears the startup marker between the first probe
        // and the marker check; the bounded final probe connects instead of failing as leftover.
        let clock = VirtualClock::instant_timeout();
        let probe_calls = AtomicUsize::new(0);
        let start_calls = AtomicUsize::new(0);
        let outcome = ctx
            .probe_status_with_clock(
                &clock,
                Duration::from_secs(1),
                |_| {
                    let n = probe_calls.fetch_add(1, Ordering::AcqRel);
                    let ready = client.clone();
                    async move {
                        if n == 0 {
                            Ok((None, true))
                        } else {
                            Ok((Some(ready), true))
                        }
                    }
                },
                |_| {
                    start_calls.fetch_add(1, Ordering::AcqRel);
                    async { Ok(None) }
                },
            )
            .await
            .unwrap();
        assert_eq!(probe_calls.load(Ordering::Acquire), 2);
        assert_eq!(start_calls.load(Ordering::Acquire), 1);
        assert_eq!(clock.now(), Duration::ZERO);
        match outcome {
            StatusOutcome::Connected(connected) => assert_eq!(connected.daemon().pid, 4242),
            StatusOutcome::Starting(_) | StatusOutcome::NotRunning => {
                panic!("expected Connected outcome from final probe")
            }
        }
        drop(client);
        let _ = daemon.await;

        // When the final probe still sees leftover discovery with no live daemon, return the
        // leftover discovery error.
        let dead_clock = VirtualClock::instant_timeout();
        let dead_probes = AtomicUsize::new(0);
        let dead_starts = AtomicUsize::new(0);
        let dead_err = ctx
            .probe_status_with_clock(
                &dead_clock,
                Duration::from_secs(1),
                |_| {
                    dead_probes.fetch_add(1, Ordering::AcqRel);
                    async { Ok((None, true)) }
                },
                |_| {
                    dead_starts.fetch_add(1, Ordering::AcqRel);
                    async { Ok(None) }
                },
            )
            .await
            .unwrap_err();
        assert_eq!(dead_probes.load(Ordering::Acquire), 2);
        assert_eq!(dead_starts.load(Ordering::Acquire), 1);
        assert_eq!(dead_clock.now(), Duration::ZERO);
        assert!(
            matches!(
                dead_err.downcast_ref::<ClientError>(),
                Some(ClientError::NotRunning(path)) if *path == ctx.paths.discovery
            ),
            "{dead_err:?}"
        );

        // When the final probe stalls past the shared deadline, return Timeout.
        let stall_clock = VirtualClock::instant_timeout();
        let stall_probes = AtomicUsize::new(0);
        let stall_starts = AtomicUsize::new(0);
        let stall_err = ctx
            .probe_status_with_clock(
                &stall_clock,
                Duration::from_millis(200),
                |_| {
                    let n = stall_probes.fetch_add(1, Ordering::AcqRel);
                    async move {
                        if n == 0 {
                            Ok((None, true))
                        } else {
                            std::future::pending().await
                        }
                    }
                },
                |_| {
                    stall_starts.fetch_add(1, Ordering::AcqRel);
                    async { Ok(None) }
                },
            )
            .await
            .unwrap_err();
        assert_eq!(stall_probes.load(Ordering::Acquire), 2);
        assert_eq!(stall_starts.load(Ordering::Acquire), 1);
        assert_eq!(stall_clock.now(), Duration::from_millis(200));
        assert!(
            matches!(
                stall_err.downcast_ref::<ClientError>(),
                Some(ClientError::Timeout { .. })
            ),
            "{stall_err:?}"
        );
    }
}
