//! [`Client`]: a cheap, cloneable handle to one authenticated connection.

use std::fmt;
use std::future::Future;
use std::io::{self, Result as IoRes};
#[cfg(windows)]
use std::os::windows::io::{AsHandle as _, OwnedHandle};
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context as Ctx, Poll};
use std::time::Duration;

use bytes::Bytes;
use fleet_core::SessionId;
use fleet_core::build_id::BuildMatch;
use fleet_core::capabilities::HarnessSelection;
use fleet_protocol::handshake::{RemoteProof, feature};
use fleet_protocol::response::SessionCreateReceipt;
use fleet_protocol::{
    Auth, ClientCodec, ClientMessage, Codec, CreateSession, Cursor, DaemonInfo, Epoch,
    GoodbyeReason, Hello, MAX_FRAME_LEN, Manifest, Proof, ProtocolRange, Request, RequestBody,
    RequestMeta, ResponseBody, ServerMessage, SessionProof, SubscriptionFilter, Welcome,
};
use futures::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf as IoBuf};
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{Framed, FramedRead};

use crate::conn::{Raw, Route, Shared, Slot, SubState, read_loop, write_loop};
use crate::error::{ClientError, DisconnectReason, Result};
use crate::options::{ConnectOptions, SpawnOptions};
use crate::paths::Paths;
use crate::spawn::AuthBudget;
use crate::subscription::Subscription;
use crate::view::OpenedSession;

/// A connection recipe: where the daemon lives and how to talk to it.
///
/// Every [`Client`] made by [`Client::connect`] and friends remembers its
/// `Connector`, which is how a [`ResumableSubscription`](crate::ResumableSubscription)
/// opens a replacement connection after the first one dies.
#[derive(Debug, Clone)]
pub struct Connector {
    inner: Arc<ConnectorInner>,
}

#[derive(Debug)]
struct ConnectorInner {
    paths: Paths,
    options: ConnectOptions,
    blocking_reads: Arc<tokio::sync::Semaphore>,
}

impl Connector {
    /// A connector for the daemon owning `paths`.
    #[must_use]
    pub fn new(paths: Paths, options: ConnectOptions) -> Self {
        Self {
            inner: Arc::new(ConnectorInner {
                paths,
                options,
                blocking_reads: Arc::new(tokio::sync::Semaphore::new(1)),
            }),
        }
    }

    /// The data-root layout.
    #[must_use]
    pub fn paths(&self) -> &Paths {
        &self.inner.paths
    }

    /// The connection options.
    #[must_use]
    pub fn options(&self) -> &ConnectOptions {
        &self.inner.options
    }

    /// Whether this connector points at the daemon that issued its session
    /// credential.
    pub(crate) fn is_session_home(&self) -> bool {
        targets_session_home(&self.inner.options, &self.inner.paths.home)
    }

    /// Connects to a running daemon. [`ClientError::NotRunning`] if there is
    /// none.
    pub async fn connect(&self) -> Result<Client> {
        self.connect_detailed(&mut AuthBudget::new(0)).await
    }

    pub(crate) async fn connect_detailed(&self, budget: &mut AuthBudget) -> Result<Client> {
        let dl = tokio::time::Instant::now() + self.inner.options.handshake_timeout;
        self.connect_until_detailed(dl, budget).await
    }

    pub(crate) async fn connect_until_detailed(
        &self,
        deadline: tokio::time::Instant,
        budget: &mut AuthBudget,
    ) -> Result<Client> {
        #[cfg(windows)]
        {
            self.connect_with_target_until_detailed(deadline, budget, &ConnectTarget::LiveDaemon)
                .await
        }
        #[cfg(not(windows))]
        match self.connect_once_detailed(deadline, budget).await {
            Err(_) if budget.token_rotated && (budget.max == 0 || budget.retries < budget.max) => {
                budget.retries += u8::from(budget.retries < budget.max);
                let out = self.connect_once_detailed(deadline, budget).await;
                budget.token_rotated = false;
                out
            }
            other => other,
        }
    }

    #[cfg(windows)]
    pub(crate) async fn connect_with_target_until_detailed(
        &self,
        deadline: tokio::time::Instant,
        budget: &mut AuthBudget,
        target: &ConnectTarget,
    ) -> Result<Client> {
        match self
            .connect_probe_with_target_until_detailed(deadline, budget, target, None)
            .await?
        {
            ConnectProbe::Connected(client) => Ok(client),
            ConnectProbe::MissingDiscovery => {
                Err(ClientError::NotRunning(self.inner.paths.socket.clone()))
            }
            ConnectProbe::LeftoverDiscovery(sock) => Err(ClientError::NotRunning(sock)),
        }
    }

    #[cfg(windows)]
    async fn connect_probe_with_target_until_detailed(
        &self,
        deadline: tokio::time::Instant,
        budget: &mut AuthBudget,
        target: &ConnectTarget,
        observed_holder: Option<&mut Option<crate::paths::WindowsDaemonIdentity>>,
    ) -> Result<ConnectProbe> {
        match self
            .connect_once_probe_until(deadline, budget, target, observed_holder)
            .await
        {
            Err(_) if budget.token_rotated && (budget.max == 0 || budget.retries < budget.max) => {
                budget.retries += u8::from(budget.retries < budget.max);
                let out = self
                    .connect_once_probe_until(deadline, budget, target, None)
                    .await;
                budget.token_rotated = false;
                out
            }
            other => other,
        }
    }

    #[cfg(not(windows))]
    #[cfg_attr(
        not(unix),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "matches the Unix async signature while non-Unix transport is unimplemented"
        )
    )]
    async fn connect_once_detailed(
        &self,
        #[cfg(unix)] deadline: tokio::time::Instant,
        #[cfg(not(unix))] _deadline: tokio::time::Instant,
        budget: &mut AuthBudget,
    ) -> Result<Client> {
        (budget.rejected, budget.token_rotated) = (false, false);
        #[cfg(unix)]
        let after = self.inner.options.handshake_timeout;
        #[cfg(unix)]
        let (discovery, token) = {
            let (tok_p, disc_p) = (self.inner.paths.clone(), self.inner.paths.clone());
            let (disc, tok) = read_connect_inputs_until(
                (deadline, after),
                Some(&self.inner.blocking_reads),
                tok_p.socket.clone(),
                move || disc_p.read_discovery(),
                move || tok_p.read_token(),
            )
            .await?;
            (disc, self.resolve_token(tok)?)
        };
        #[cfg(not(unix))]
        let (discovery, token) = {
            let paths = &self.inner.paths;
            let Some(discovery) = paths.read_discovery()? else {
                return Err(ClientError::NotRunning(paths.socket.clone()));
            };
            (discovery, self.resolve_token(paths.read_token())?)
        };
        #[cfg(unix)]
        {
            let conn =
                tokio::time::timeout_at(deadline, UnixStream::connect(&discovery.socket)).await;
            let stream = match conn.map_err(|_| handshake_timeout(after))? {
                Ok(stream) => stream,
                Err(e) if is_absent(&e) => {
                    return Err(ClientError::NotRunning(discovery.socket));
                }
                Err(e) => {
                    return Err(ClientError::io(
                        format!("connect {}", discovery.socket.display()),
                        e,
                    ));
                }
            };
            Client::start_detailed(
                stream,
                token.as_deref(),
                &self.inner.options,
                Some(self.clone()),
                Some(deadline),
                budget,
            )
            .await
        }
        #[cfg(not(unix))]
        {
            let _ = (token, budget);
            Err(ClientError::io(
                format!("connect {}", discovery.socket.display()),
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "daemon transport is not implemented on this platform",
                ),
            ))
        }
    }

    fn resolve_token(&self, read: Result<Option<Vec<u8>>>) -> Result<Option<Vec<u8>>> {
        match read {
            Ok(Some(token)) => Ok(Some(token)),
            Ok(None) if self.inner.options.session_credential.is_some() => Ok(None),
            Ok(None) => Err(ClientError::NotRunning(self.inner.paths.socket.clone())),
            #[cfg(not(windows))]
            Err(error)
                if self.inner.options.session_credential.is_some()
                    && matches!(
                        &error,
                        ClientError::Io { source, .. }
                            if source.kind() == std::io::ErrorKind::PermissionDenied
                    ) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Connects using one absolute deadline across discovery, pipe open, and handshake.
    #[cfg(windows)]
    pub async fn connect_until(&self, deadline: tokio::time::Instant) -> Result<Client> {
        self.connect_until_detailed(deadline, &mut AuthBudget::new(0))
            .await
    }

    /// Connects before `deadline`, also returning the verified holder identity
    /// observed on the first lock read when present.
    #[cfg(windows)]
    pub async fn connect_until_observing_holder(
        &self,
        deadline: tokio::time::Instant,
    ) -> (Result<Client>, Option<crate::paths::WindowsDaemonIdentity>) {
        let mut observed = None;
        let res = match self
            .connect_probe_with_target_until_detailed(
                deadline,
                &mut AuthBudget::new(0),
                &ConnectTarget::LiveDaemon,
                Some(&mut observed),
            )
            .await
        {
            Ok(ConnectProbe::Connected(client)) => Ok(client),
            Ok(ConnectProbe::MissingDiscovery) => {
                Err(ClientError::NotRunning(self.inner.paths.socket.clone()))
            }
            Ok(ConnectProbe::LeftoverDiscovery(sock)) => Err(ClientError::NotRunning(sock)),
            Err(err) => Err(err),
        };
        (res, observed)
    }

    /// Probes daemon connectivity before `deadline`, returning `(Some(client), true)`
    /// when connected, `(None, false)` when `run/daemon.json` is absent, and
    /// `(None, true)` when `run/daemon.json` exists without a serving daemon.
    #[cfg(windows)]
    pub async fn probe_status_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<(Option<Client>, bool)> {
        match self
            .connect_probe_with_target_until_detailed(
                deadline,
                &mut AuthBudget::new(0),
                &ConnectTarget::LiveDaemon,
                None,
            )
            .await?
        {
            ConnectProbe::Connected(client) => Ok((Some(client), true)),
            ConnectProbe::MissingDiscovery => Ok((None, false)),
            ConnectProbe::LeftoverDiscovery(_) => Ok((None, true)),
        }
    }

    #[cfg(all(windows, test))]
    pub(crate) async fn probe_status_until_with_lock(
        &self,
        deadline: tokio::time::Instant,
        lock_op: impl Fn(
            &std::path::Path,
            &dyn Fn() -> bool,
        ) -> io::Result<crate::paths::LiveLockHolder>
        + Send
        + Sync
        + 'static,
    ) -> Result<(Option<Client>, bool)> {
        match self
            .connect_once_probe_until_with(
                deadline,
                &mut AuthBudget::new(0),
                &ConnectTarget::LiveDaemon,
                lock_op,
                None,
            )
            .await?
        {
            ConnectProbe::Connected(client) => Ok((Some(client), true)),
            ConnectProbe::MissingDiscovery => Ok((None, false)),
            ConnectProbe::LeftoverDiscovery(_) => Ok((None, true)),
        }
    }

    #[cfg(all(windows, test))]
    pub(crate) async fn connect_until_observing_holder_with_lock(
        &self,
        deadline: tokio::time::Instant,
        lock_op: impl Fn(
            &std::path::Path,
            &dyn Fn() -> bool,
        ) -> io::Result<crate::paths::LiveLockHolder>
        + Send
        + Sync
        + 'static,
    ) -> (Result<Client>, Option<crate::paths::WindowsDaemonIdentity>) {
        let mut observed = None;
        let res = match self
            .connect_once_probe_until_with(
                deadline,
                &mut AuthBudget::new(0),
                &ConnectTarget::LiveDaemon,
                lock_op,
                Some(&mut observed),
            )
            .await
        {
            Ok(ConnectProbe::Connected(client)) => Ok(client),
            Ok(ConnectProbe::MissingDiscovery) => {
                Err(ClientError::NotRunning(self.inner.paths.socket.clone()))
            }
            Ok(ConnectProbe::LeftoverDiscovery(sock)) => Err(ClientError::NotRunning(sock)),
            Err(err) => Err(err),
        };
        (res, observed)
    }

    #[cfg(windows)]
    async fn connect_once_probe_until(
        &self,
        deadline: tokio::time::Instant,
        budget: &mut AuthBudget,
        target: &ConnectTarget,
        observed_holder: Option<&mut Option<crate::paths::WindowsDaemonIdentity>>,
    ) -> Result<ConnectProbe> {
        self.connect_once_probe_until_with(
            deadline,
            budget,
            target,
            crate::paths::read_live_lock_holder_checked,
            observed_holder,
        )
        .await
    }

    #[cfg(windows)]
    async fn connect_once_probe_until_with(
        &self,
        deadline: tokio::time::Instant,
        budget: &mut AuthBudget,
        target: &ConnectTarget,
        lock_op: impl Fn(
            &std::path::Path,
            &dyn Fn() -> bool,
        ) -> io::Result<crate::paths::LiveLockHolder>
        + Send
        + Sync
        + 'static,
        mut observed_holder: Option<&mut Option<crate::paths::WindowsDaemonIdentity>>,
    ) -> Result<ConnectProbe> {
        use crate::paths::LiveLockHolder;
        use fleet_core::win_ipc_acl as acl;
        let paths = &self.inner.paths;
        let lock_op = Arc::new(lock_op);
        let mut pending_discovery: Option<crate::paths::Discovery> = None;
        let mut first_lock_read = true;
        loop {
            (budget.rejected, budget.token_rotated) = (false, false);
            let discovery = match pending_discovery.take() {
                Some(d) => d,
                None => match paths.read_discovery_until(deadline).await {
                    Ok(Some(d)) => d,
                    Ok(None) => {
                        return match check_unsupported_lock_or(
                            paths,
                            deadline,
                            ClientError::NotRunning(paths.socket.clone()),
                        )
                        .await
                        {
                            ClientError::NotRunning(_) => Ok(ConnectProbe::MissingDiscovery),
                            err => Err(err),
                        };
                    }
                    Err(err) => return Err(err),
                },
            };
            macro_rules! finish_or_retry_unlocked {
                ($sock:expr) => {
                    match recheck_unlocked_discovery_until(paths, deadline, &discovery, $sock)
                        .await?
                    {
                        UnlockedRecheck::Missing => {
                            return Ok(ConnectProbe::MissingDiscovery);
                        }
                        UnlockedRecheck::Leftover(sock) => {
                            return Ok(ConnectProbe::LeftoverDiscovery(sock));
                        }
                        UnlockedRecheck::Replaced(fresh) => {
                            first_lock_read = false;
                            pending_discovery = Some(fresh);
                            continue;
                        }
                    }
                };
            }
            if discovery.pid == 0 {
                return Err(check_unsupported_lock_or(
                    paths,
                    deadline,
                    ClientError::ServerIdentity("invalid discovery daemon pid 0".into()),
                )
                .await);
            }
            if let Err(e) = validate_local_pipe_path(&discovery.socket) {
                return Err(check_unsupported_lock_or(
                    paths,
                    deadline,
                    ClientError::io("connect local named pipe", e),
                )
                .await);
            }
            let holder = match target {
                ConnectTarget::ExpectedHolder(h) => h.clone(),
                ConnectTarget::LiveDaemon | ConnectTarget::ExpectedPid(_) => {
                    let op = Arc::clone(&lock_op);
                    match paths
                        .read_live_lock_holder_until_with(deadline, move |p, a| op(p, a))
                        .await?
                    {
                        LiveLockHolder::Unlocked => {
                            finish_or_retry_unlocked!(paths.socket.clone());
                        }
                        LiveLockHolder::Starting => {
                            return Err(ClientError::io(
                                "daemon instance lock is updating",
                                acl::outdated_pipe_server_publishing(),
                            ));
                        }
                        LiveLockHolder::Unbound => {
                            return Err(crate::paths::unbound_lock_identity_error());
                        }
                        LiveLockHolder::UnsupportedFormat => {
                            return Err(crate::paths::unsupported_lock_format_error());
                        }
                        LiveLockHolder::Bound(h) => h,
                    }
                }
            };
            let expected_inst = holder
                .instance_id_bytes()
                .map(fleet_protocol::Nonce)
                .ok_or_else(|| {
                    ClientError::ServerIdentity("invalid daemon lock instance id".into())
                })?;
            if first_lock_read
                && let Some(slot) = observed_holder.as_deref_mut()
                && slot.is_none()
            {
                *slot = Some(crate::paths::WindowsDaemonIdentity {
                    pid: holder.pid,
                    creation_time: holder.creation_time,
                    instance_id: expected_inst.0,
                });
            }
            if let ConnectTarget::ExpectedPid(spid) = *target
                && holder.pid != spid
            {
                return Err(ClientError::io(
                    "verify spawned daemon pid",
                    acl::outdated_pipe_server_pid(spid, holder.pid),
                ));
            }
            if discovery.pid != holder.pid {
                return Err(ClientError::io(
                    "verify discovery pid",
                    acl::outdated_pipe_server_pid(discovery.pid, holder.pid),
                ));
            }
            let Some(pipe_name) = paths.read_pipe_name_until(deadline).await? else {
                match pipe_mismatch_error(
                    paths,
                    deadline,
                    &holder,
                    "missing persisted named pipe path in run/pipe-name",
                    false,
                )
                .await
                {
                    ClientError::NotRunning(sock) => finish_or_retry_unlocked!(sock),
                    err => return Err(err),
                }
            };
            if pipe_name != std::path::Path::new(&holder.pipe) {
                match pipe_mismatch_error(
                    paths,
                    deadline,
                    &holder,
                    "persisted named pipe path does not match daemon lock",
                    false,
                )
                .await
                {
                    ClientError::NotRunning(sock) => finish_or_retry_unlocked!(sock),
                    err => return Err(err),
                }
            }
            if discovery.socket != pipe_name {
                match pipe_mismatch_error(
                    paths,
                    deadline,
                    &holder,
                    "discovery pipe path does not match run/pipe-name",
                    true,
                )
                .await
                {
                    ClientError::NotRunning(sock) => finish_or_retry_unlocked!(sock),
                    err => return Err(err),
                }
            }
            let token = match self.resolve_token(paths.read_token_until(deadline).await) {
                Ok(token) => token,
                Err(ClientError::NotRunning(sock)) => finish_or_retry_unlocked!(sock),
                Err(err) => return Err(err),
            };
            let (stream, server_pid, server_handle) =
                match connect_named_pipe(&pipe_name, deadline, Some(holder.pid)).await {
                    Ok(conn) => conn,
                    Err(ClientError::NotRunning(sock)) => finish_or_retry_unlocked!(sock),
                    Err(err) => return Err(err),
                };
            let ct = acl::process_creation_time(server_handle.as_handle()).map_err(|e| {
                ClientError::ServerIdentity(format!(
                    "could not read named pipe server creation time: {e}"
                ))
            })?;
            if ct != holder.creation_time {
                drop((stream, server_handle));
                match pipe_mismatch_error(
                    paths,
                    deadline,
                    &holder,
                    "named pipe server creation time does not match daemon lock",
                    false,
                )
                .await
                {
                    ClientError::NotRunning(sock) => finish_or_retry_unlocked!(sock),
                    err => return Err(err),
                }
            }
            let pipe = stream.as_handle().try_clone_to_owned().ok();
            let client = Client::start_detailed(
                stream,
                token.as_deref(),
                &self.inner.options,
                Some(self.clone()),
                Some(deadline),
                Some((server_pid, server_handle, pipe, Some(expected_inst))),
                budget,
            )
            .await?;
            return Ok(ConnectProbe::Connected(client));
        }
    }

    /// Connects, starting `fleetd` first when none is running. See
    /// [`SpawnOptions`] and the crate docs for the spawn protocol.
    pub async fn connect_or_spawn(&self, spawn: &SpawnOptions) -> Result<Client> {
        crate::spawn::connect_or_spawn(self, spawn).await
    }

    /// Like [`Connector::connect_or_spawn`], also reporting whether this call
    /// connected to an existing daemon, connected to a daemon it launched, or
    /// handed off to a concurrent daemon after launching.
    pub async fn connect_or_spawn_with_status(
        &self,
        spawn: &SpawnOptions,
    ) -> Result<(Client, crate::ConnectSpawnStatus)> {
        crate::spawn::connect_or_spawn_with_status(self, spawn).await
    }
}

#[cfg(windows)]
pub(crate) async fn check_unsupported_lock_or(
    paths: &Paths,
    deadline: tokio::time::Instant,
    fallback: ClientError,
) -> ClientError {
    check_unsupported_lock_or_with(paths, deadline, fallback, |p, a| {
        crate::paths::read_live_lock_holder_checked(p, a)
    })
    .await
}

#[cfg(windows)]
pub(crate) async fn check_unsupported_lock_or_with(
    paths: &Paths,
    deadline: tokio::time::Instant,
    fallback: ClientError,
    read_op: impl Fn(
        &std::path::Path,
        &dyn Fn() -> bool,
    ) -> std::io::Result<crate::paths::LiveLockHolder>
    + Send
    + Sync
    + 'static,
) -> ClientError {
    match paths
        .read_live_lock_holder_until_with(deadline, read_op)
        .await
    {
        Ok(crate::paths::LiveLockHolder::UnsupportedFormat) => {
            crate::paths::unsupported_lock_format_error()
        }
        Ok(_) => fallback,
        Err(err) => err,
    }
}

#[cfg(windows)]
pub(crate) async fn pipe_mismatch_error(
    paths: &Paths,
    deadline: tokio::time::Instant,
    holder: &fleet_core::win_ipc_acl::LockHolder,
    stable_msg: &str,
    discovery_mismatch: bool,
) -> ClientError {
    pipe_mismatch_error_with(
        paths,
        deadline,
        holder,
        stable_msg,
        discovery_mismatch,
        crate::paths::read_live_lock_holder_checked,
    )
    .await
}

#[cfg(windows)]
pub(crate) async fn pipe_mismatch_error_with(
    paths: &Paths,
    deadline: tokio::time::Instant,
    holder: &fleet_core::win_ipc_acl::LockHolder,
    stable_msg: &str,
    discovery_mismatch: bool,
    lock_op: impl Fn(
        &std::path::Path,
        &dyn Fn() -> bool,
    ) -> std::io::Result<crate::paths::LiveLockHolder>
    + Send
    + Sync
    + 'static,
) -> ClientError {
    use crate::paths::{
        LiveLockHolder, unbound_lock_identity_error, unsupported_lock_format_error,
    };
    use fleet_core::win_ipc_acl as acl;
    match paths
        .read_live_lock_holder_until_with(deadline, lock_op)
        .await
    {
        Ok(LiveLockHolder::Unlocked) => ClientError::NotRunning(paths.socket.clone()),
        Ok(LiveLockHolder::Starting) => ClientError::io(
            "daemon instance lock is updating",
            acl::outdated_pipe_server_publishing(),
        ),
        Ok(LiveLockHolder::Unbound) => unbound_lock_identity_error(),
        Ok(LiveLockHolder::UnsupportedFormat) => unsupported_lock_format_error(),
        Ok(LiveLockHolder::Bound(fresh)) if fresh != *holder => {
            if fresh.pid == holder.pid {
                ClientError::io(
                    "daemon lock holder updated",
                    acl::outdated_pipe_server_publishing(),
                )
            } else {
                ClientError::io(
                    "verify lock holder pid",
                    acl::outdated_pipe_server_pid(holder.pid, fresh.pid),
                )
            }
        }
        Ok(LiveLockHolder::Bound(fresh)) => {
            if discovery_mismatch {
                match paths
                    .starting_marker_matches_holder_until(&fresh, deadline)
                    .await
                {
                    Ok(true) => ClientError::io(
                        "daemon discovery is updating",
                        acl::outdated_pipe_server_publishing(),
                    ),
                    Ok(false) => ClientError::ServerIdentity(stable_msg.into()),
                    Err(err) => err,
                }
            } else {
                ClientError::ServerIdentity(stable_msg.into())
            }
        }
        Err(err) => err,
    }
}

#[cfg(windows)]
enum UnlockedRecheck {
    Missing,
    Leftover(std::path::PathBuf),
    Replaced(crate::paths::Discovery),
}

#[cfg(windows)]
async fn recheck_unlocked_discovery_until(
    paths: &Paths,
    deadline: tokio::time::Instant,
    observed: &crate::paths::Discovery,
    socket: std::path::PathBuf,
) -> Result<UnlockedRecheck> {
    match paths.read_discovery_until(deadline).await? {
        None => Ok(UnlockedRecheck::Missing),
        Some(fresh) if fresh != *observed && tokio::time::Instant::now() < deadline => {
            Ok(UnlockedRecheck::Replaced(fresh))
        }
        Some(_) => Ok(UnlockedRecheck::Leftover(socket)),
    }
}

#[cfg(windows)]
enum ConnectProbe {
    Connected(Client),
    MissingDiscovery,
    LeftoverDiscovery(std::path::PathBuf),
}

#[cfg(windows)]
#[derive(Debug, Clone)]
pub(crate) enum ConnectTarget {
    LiveDaemon,
    ExpectedPid(u32),
    ExpectedHolder(fleet_core::win_ipc_acl::LockHolder),
}

/// Validates that the discovery file specifies a local `fleetd` Windows named-pipe path.
#[cfg(windows)]
pub(crate) fn validate_local_pipe_path(path: &std::path::Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt as _;
    const PIPE_PREFIX: &[u8] = br"\\.\pipe\";
    const NAME_PREFIX: &[u8] = b"fleetd-";
    const MIN_HEX_LEN: usize = 16;
    const MAX_HEX_LEN: usize = 64;

    let invalid = |msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg);
    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    if wide.contains(&0) {
        return Err(invalid("named pipe path contains embedded NUL"));
    }
    let Some((prefix, rest)) = wide.split_at_checked(PIPE_PREFIX.len()) else {
        return Err(invalid(
            r"expected local named pipe path under \\.\pipe\fleetd-<hex>",
        ));
    };
    let prefix_ok = prefix
        .iter()
        .zip(PIPE_PREFIX)
        .all(|(&a, &e)| u8::try_from(a).is_ok_and(|b| b.to_ascii_lowercase() == e));
    if !prefix_ok {
        return Err(invalid(
            r"expected local named pipe path under \\.\pipe\fleetd-<hex>",
        ));
    }
    let Some((name_prefix, suffix)) = rest.split_at_checked(NAME_PREFIX.len()) else {
        return Err(invalid(
            r"expected local named pipe path under \\.\pipe\fleetd-<hex>",
        ));
    };
    let name_ok = name_prefix
        .iter()
        .zip(NAME_PREFIX)
        .all(|(&a, &e)| u8::try_from(a).is_ok_and(|b| b == e));
    let hex_ok = (MIN_HEX_LEN..=MAX_HEX_LEN).contains(&suffix.len())
        && suffix
            .iter()
            .all(|&c| u8::try_from(c).is_ok_and(|b| b.is_ascii_hexdigit()));
    (name_ok && hex_ok)
        .then_some(())
        .ok_or_else(|| invalid(r"expected local named pipe path under \\.\pipe\fleetd-<hex>"))
}

#[cfg(windows)]
type PipeConn = (
    tokio::net::windows::named_pipe::NamedPipeClient,
    u32,
    std::os::windows::io::OwnedHandle,
);

/// Connects to a local Windows named pipe with identification `QoS` and server SID/PID verification.
#[cfg(windows)]
pub(crate) async fn connect_named_pipe(
    path: &std::path::Path,
    deadline: tokio::time::Instant,
    expected: Option<u32>,
) -> Result<PipeConn> {
    let mut opts = tokio::net::windows::named_pipe::ClientOptions::new();
    opts.security_qos_flags(0x0011_0000); // SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION
    connect_named_pipe_with(path, deadline, expected, |p| {
        std::future::ready(opts.open(p))
    })
    .await
}

#[cfg(windows)]
pub(crate) async fn connect_named_pipe_with<F>(
    path: &std::path::Path,
    deadline: tokio::time::Instant,
    expected: Option<u32>,
    mut open_fn: impl FnMut(&std::path::Path) -> F,
) -> Result<PipeConn>
where
    F: std::future::Future<
            Output = std::io::Result<tokio::net::windows::named_pipe::NamedPipeClient>,
        >,
{
    use std::io::ErrorKind as K;
    use std::os::windows::io::AsHandle as _;
    let io_err = |op, err| ClientError::io(format!("{op} {}", path.display()), err);
    let id_err =
        |e: std::io::Error| ClientError::ServerIdentity(format!("{}: {e}", path.display()));
    if expected == Some(0) {
        return Err(ClientError::ServerIdentity(
            "invalid expected daemon pid 0".into(),
        ));
    }
    validate_local_pipe_path(path).map_err(|e| ClientError::io("connect local named pipe", e))?;
    let mut delay = Duration::from_millis(5);
    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err(ClientError::Timeout {
                method: "connect",
                after: Duration::ZERO,
            });
        }
        match open_fn(path).await {
            Ok(cli) => {
                let r = fleet_core::win_ipc_acl::verify_pipe_server_same_user(
                    cli.as_handle(),
                    expected,
                );
                let (pid, h) = r.map_err(|e| {
                    if e.kind() == K::PermissionDenied {
                        id_err(e)
                    } else {
                        io_err("verify", e)
                    }
                })?;
                return Ok((cli, pid, h));
            }
            Err(e) if e.raw_os_error() == Some(231) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(io_err("connect", e));
                }
                tokio::time::sleep_until((tokio::time::Instant::now() + delay).min(deadline)).await;
                if tokio::time::Instant::now() >= deadline {
                    return Err(io_err("connect", e));
                }
                delay = (delay * 2).min(Duration::from_millis(25));
            }
            Err(e) if e.kind() == K::NotFound && tokio::time::Instant::now() >= deadline => {
                return Err(ClientError::Timeout {
                    method: "connect",
                    after: Duration::ZERO,
                });
            }
            Err(e) if e.kind() == K::NotFound => return Err(ClientError::NotRunning(path.into())),
            Err(e) if e.kind() == K::PermissionDenied => return Err(id_err(e)),
            Err(e) => return Err(io_err("connect", e)),
        }
    }
}

/// Whether a connect error means "nobody is listening there".
#[cfg(unix)]
fn is_absent(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
    )
}

/// State behind all clones of one client.
struct Core {
    shared: Arc<Shared>,
    out: mpsc::Sender<Bytes>,
    welcome: Welcome,
    held_turn_replies: bool,
    build_id: compact_str::CompactString,
    codec: Codec,
    subscription_queue: usize,
    connector: Option<Connector>,
    #[cfg(windows)]
    server_process: Option<std::os::windows::io::OwnedHandle>,
    #[cfg(windows)]
    server_identity: Option<crate::paths::WindowsDaemonIdentity>,
}

/// What an opened session's subscription carries besides durable events
/// (see [`Client::open_session_with`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenOptions {
    /// Streaming deltas of the session's items.
    pub include_deltas: bool,
    /// `session_commands` events: the skills and commands the composer's `/`
    /// menu lists, whenever they change.
    pub include_commands: bool,
}

/// A handle to one authenticated connection to `fleetd`.
///
/// `Client` is cheap to clone and `Send + Sync`; clones share the connection,
/// so many requests can be in flight at once. The connection closes when the
/// last clone (and the last [`Subscription`]) is dropped.
///
/// Methods missing from the daemon's [`Manifest`] fail with
/// [`ClientError::Unsupported`] without touching the wire.
#[derive(Clone)]
pub struct Client {
    core: Arc<Core>,
    timeout: Option<Duration>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("daemon_pid", &self.core.welcome.daemon.pid)
            .field("protocol", &self.core.welcome.protocol)
            .field("codec", &self.core.codec)
            .field("timeout", &self.timeout)
            .field("disconnected", &self.core.shared.reason())
            .finish()
    }
}

impl Client {
    /// Connects to the running daemon of `paths` with default options.
    ///
    /// # Errors
    ///
    /// [`ClientError::NotRunning`] when no daemon is serving that data root.
    pub async fn connect(paths: &Paths) -> Result<Self> {
        Self::connect_with(paths, &ConnectOptions::default()).await
    }

    /// Like [`Client::connect`] with explicit options.
    pub async fn connect_with(paths: &Paths, options: &ConnectOptions) -> Result<Self> {
        Connector::new(paths.clone(), options.clone())
            .connect()
            .await
    }

    /// Connects, starting `fleetd` if none is running.
    ///
    /// Concurrent callers (any number of processes) start at most one daemon:
    /// the spawn is serialized by an advisory lock file in the run directory
    /// and everyone else just waits for the socket. The daemon is detached
    /// (its own process group, stdio redirected), so it outlives the caller.
    pub async fn connect_or_spawn(paths: &Paths, spawn: &SpawnOptions) -> Result<Self> {
        Self::connect_or_spawn_with(paths, &ConnectOptions::default(), spawn).await
    }

    /// Like [`Client::connect_or_spawn`] with explicit connection options.
    pub async fn connect_or_spawn_with(
        paths: &Paths,
        options: &ConnectOptions,
        spawn: &SpawnOptions,
    ) -> Result<Self> {
        Connector::new(paths.clone(), options.clone())
            .connect_or_spawn(spawn)
            .await
    }

    /// Like [`Client::connect_or_spawn_with`], also reporting whether this call
    /// launched a daemon process or connected to an existing one.
    pub async fn connect_or_spawn_with_status(
        paths: &Paths,
        options: &ConnectOptions,
        spawn: &SpawnOptions,
    ) -> Result<(Self, crate::ConnectSpawnStatus)> {
        Connector::new(paths.clone(), options.clone())
            .connect_or_spawn_with_status(spawn)
            .await
    }

    /// Performs the handshake over any byte stream and starts the I/O tasks.
    ///
    /// `token` is the daemon's token text as raw bytes (the HMAC key). This
    /// is what the connect functions use after dialing the socket; it is
    /// public for other transports and for tests with in-memory streams.
    pub async fn handshake_over<T>(io: T, token: &[u8], options: &ConnectOptions) -> Result<Self>
    where
        T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::start(
            io,
            Some(token),
            options,
            None,
            None,
            #[cfg(windows)]
            None,
        )
        .await
    }

    pub(crate) async fn start<T>(
        io: T,
        token: Option<&[u8]>,
        options: &ConnectOptions,
        connector: Option<Connector>,
        deadline: Option<tokio::time::Instant>,
        #[cfg(windows)] server: Option<(u32, std::os::windows::io::OwnedHandle)>,
    ) -> Result<Self>
    where
        T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::start_detailed(
            io,
            token,
            options,
            connector,
            deadline,
            #[cfg(windows)]
            server.map(|(p, h)| (p, h, None, None)),
            &mut AuthBudget::new(0),
        )
        .await
    }

    async fn start_detailed<T>(
        io: T,
        token: Option<&[u8]>,
        options: &ConnectOptions,
        connector: Option<Connector>,
        deadline: Option<tokio::time::Instant>,
        #[cfg(windows)] server: Option<(
            u32,
            OwnedHandle,
            Option<OwnedHandle>,
            Option<fleet_protocol::Nonce>,
        )>,
        budget: &mut AuthBudget,
    ) -> Result<Self>
    where
        T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        #[cfg(windows)]
        let (expected_pid, expected_inst) = match &server {
            Some((pid, _, _, inst)) => (Some(*pid), inst.as_ref()),
            None => (None, None),
        };
        #[cfg(not(windows))]
        let (expected_pid, expected_inst) = (None, None);
        let io = DeadlineIo(io, deadline, None);
        let run = handshake(
            io,
            token,
            options,
            connector.as_ref(),
            expected_pid,
            expected_inst,
            budget,
        );
        let limit = options.handshake_timeout;
        let (framed, welcome) = if let Some(dl) = deadline {
            match tokio::time::timeout_at(dl, run).await {
                Ok(Ok(out)) if tokio::time::Instant::now() < dl => out,
                Ok(Err(e)) if !matches!(&e, ClientError::Io { source, .. } if source.kind() == io::ErrorKind::TimedOut && tokio::time::Instant::now() >= dl) =>
                {
                    return Err(e);
                }
                _ => return Err(handshake_timeout(limit)),
            }
        } else {
            tokio::time::timeout(limit, run)
                .await
                .map_err(|_| handshake_timeout(limit))??
        };
        #[cfg(windows)]
        if let Some((expected_pid, _, _, _)) = &server
            && welcome.daemon.pid != *expected_pid
        {
            return Err(ClientError::ServerIdentity(format!(
                "welcome daemon pid {} does not match pipe server pid {expected_pid}",
                welcome.daemon.pid
            )));
        }

        // Nothing follows `Welcome` until we speak, so the read buffer is
        // normally empty; carry it over anyway.
        let mut parts = framed.into_parts();
        parts.codec.frames_mut().set_max_frame_len(MAX_FRAME_LEN);
        let (read_half, write_half) = tokio::io::split(parts.io.0);
        let mut frames = FramedRead::new(read_half, parts.codec);
        *frames.read_buffer_mut() = parts.read_buf;

        let (out, queue) = mpsc::channel(options.outbound_queue.max(1));
        let shared = Shared::new(options.codec, out.downgrade());
        #[cfg(windows)]
        let (server_process, server_identity) = match server {
            Some((pid, h, p, inst)) => {
                *shared.pipe.lock() = p;
                let identity = inst.and_then(|nonce| {
                    fleet_core::win_ipc_acl::process_creation_time(h.as_handle())
                        .ok()
                        .map(|creation_time| crate::paths::WindowsDaemonIdentity {
                            pid,
                            creation_time,
                            instance_id: nonce.0,
                        })
                });
                (Some(h), identity)
            }
            None => (None, None),
        };
        tokio::spawn(read_loop(frames, Arc::clone(&shared)));
        tokio::spawn(write_loop(
            write_half,
            queue,
            options.lease_interval,
            Arc::clone(&shared),
        ));

        tracing::debug!(
            protocol = welcome.protocol,
            daemon_pid = welcome.daemon.pid,
            codec = ?options.codec,
            "connected to fleetd"
        );
        let held_reply = feature::HELD_TURN_REPLIES;
        Ok(Self {
            core: Arc::new(Core {
                shared,
                out,
                held_turn_replies: welcome.manifest.has_feature(held_reply)
                    && options.features.iter().any(|name| name == held_reply),
                welcome,
                build_id: options.build_id.clone(),
                codec: options.codec,
                subscription_queue: options.subscription_queue.max(1),
                connector,
                #[cfg(windows)]
                server_process,
                #[cfg(windows)]
                server_identity,
            }),
            timeout: options.request_timeout,
        })
    }

    #[cfg(windows)]
    pub(crate) fn server_process(&self) -> Option<std::os::windows::io::BorrowedHandle<'_>> {
        use std::os::windows::io::AsHandle;
        self.core.server_process.as_ref().map(AsHandle::as_handle)
    }

    /// Verified Windows daemon identity bound to this named-pipe connection.
    #[cfg(windows)]
    #[must_use]
    pub fn windows_daemon_identity(&self) -> Option<crate::paths::WindowsDaemonIdentity> {
        self.core.server_identity
    }

    // -- connection facts -----------------------------------------------------

    /// The daemon's identity from `Welcome`.
    #[must_use]
    pub fn daemon(&self) -> &DaemonInfo {
        &self.core.welcome.daemon
    }

    /// How the daemon's build relates to this program's own
    /// (`fleet_core::build_id`): a daemon left running from an older build
    /// compares as [`BuildMatch::Differs`] or [`BuildMatch::DaemonPredates`].
    #[must_use]
    pub fn build_match(&self) -> BuildMatch {
        fleet_core::build_id::compare(&self.core.build_id, self.daemon().build.as_deref())
    }

    /// The methods and events the daemon serves.
    #[must_use]
    pub fn manifest(&self) -> &Manifest {
        &self.core.welcome.manifest
    }

    /// The journal epoch at connect time.
    #[must_use]
    pub fn epoch(&self) -> Epoch {
        self.core.welcome.epoch
    }

    /// The negotiated protocol version.
    #[must_use]
    pub fn protocol(&self) -> u32 {
        self.core.welcome.protocol
    }

    /// The codec this client sends with.
    #[must_use]
    pub fn codec(&self) -> Codec {
        self.core.codec
    }

    /// The recipe this client was connected with (absent for
    /// [`Client::handshake_over`]).
    #[must_use]
    pub fn connector(&self) -> Option<&Connector> {
        self.core.connector.as_ref()
    }

    /// Whether the connection is still up.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.core.shared.reason().is_none()
    }

    /// Why the connection ended, once it has.
    #[must_use]
    pub fn disconnect_reason(&self) -> Option<DisconnectReason> {
        self.core.shared.reason()
    }

    /// Completes when the connection ends and says why.
    pub async fn closed(&self) -> DisconnectReason {
        let mut rx = self.core.shared.watch_closed();
        match rx.wait_for(Option::is_some).await {
            Ok(reason) => reason.clone().unwrap_or(DisconnectReason::Eof),
            Err(_) => DisconnectReason::ClientClosed,
        }
    }

    /// A handle to the same connection whose requests time out after
    /// `timeout` (`None` = never). The timeout is client-side only: the
    /// daemon may still finish the work.
    #[must_use]
    pub fn with_timeout(&self, timeout: Option<Duration>) -> Self {
        Self {
            core: Arc::clone(&self.core),
            timeout,
        }
    }

    // -- requests -------------------------------------------------------------

    /// Sends a request and waits for its response.
    ///
    /// Many requests may be in flight at once; responses are matched by id.
    /// Dropping the returned future abandons the request (its response is
    /// discarded) but does not undo it on the daemon.
    ///
    /// # Errors
    ///
    /// [`ClientError::Unsupported`] (nothing sent) when the daemon's manifest
    /// lacks the method, [`ClientError::Daemon`] for a daemon-side error,
    /// [`ClientError::Disconnected`] if the connection ends first, and
    /// [`ClientError::Timeout`] past the client-side timeout.
    pub async fn request(&self, body: RequestBody) -> Result<ResponseBody> {
        self.request_with(RequestMeta::default(), body).await
    }

    /// [`Client::request`] with metadata (idempotency key, deadline, trace
    /// id).
    pub async fn request_with(
        &self,
        mut meta: RequestMeta,
        body: RequestBody,
    ) -> Result<ResponseBody> {
        self.check_request(&body)?;
        meta.validate().map_err(ClientError::Daemon)?;
        if meta.next_turn
            && (!self.core.held_turn_replies || !self.manifest().has_feature(feature::NEXT_TURN))
        {
            return Err(ClientError::Daemon(
                fleet_protocol::ProtoError::unsupported(
                    "next_turn requires held replies and a daemon with send_turn.next_turn",
                )
                .with_unsupported_feature(feature::NEXT_TURN),
            ));
        }
        if matches!(&body, RequestBody::SendTurn { .. })
            && meta.hold_if_busy
            && !self.core.held_turn_replies
        {
            meta.hold_if_busy = false;
            let fallback = meta.delegate_fallback_key.take();
            meta.idempotency_key = meta.idempotency_key.or(fallback);
        }
        self.limited(body.method(), self.call(meta, body)).await
    }

    fn check_request(&self, body: &RequestBody) -> Result<()> {
        let method = body.method();
        if let RequestBody::RunExtension(request) = body {
            use fleet_protocol::request::ExtensionAction;
            let required = match request.action {
                ExtensionAction::Panel { .. } => Some(feature::EXTENSION_PANEL),
                ExtensionAction::Press { .. } => Some(feature::EXTENSION_PRESS),
                _ => None,
            };
            if let Some(method) = required.filter(|name| !self.manifest().has_feature(name)) {
                return Err(ClientError::Unsupported { method });
            }
        }
        if let RequestBody::CreateSession(params)
        | RequestBody::CreateSessionWithTurn(params)
        | RequestBody::CreateSessionWithTurnAndSubscribe(params) = body
        {
            #[cfg(windows)]
            if let Some(cwd) = &params.cwd {
                crate::methods::check_client_path(cwd)?;
            }
            match params.select.as_deref() {
                Some(HarnessSelection::Acp(_))
                    if !self.manifest().has_feature(feature::SESSION_SELECT) =>
                {
                    return Err(ClientError::SelectUnsupported);
                }
                Some(HarnessSelection::DisableNativeSubagents(_))
                    if !self
                        .manifest()
                        .has_feature(feature::SESSION_NATIVE_SUBAGENTS) =>
                {
                    return Err(ClientError::Unsupported {
                        method: feature::SESSION_NATIVE_SUBAGENTS,
                    });
                }
                _ => {}
            }
        }
        if matches!(body,
            RequestBody::CreateSession(params)
            | RequestBody::CreateSessionWithTurn(params)
            | RequestBody::CreateSessionWithTurnAndSubscribe(params) if !params.labels.is_empty())
            && !self
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSION_LABELS)
        {
            return Err(ClientError::Unsupported {
                method: fleet_protocol::handshake::feature::SESSION_LABELS,
            });
        }
        if matches!(
            body,
            RequestBody::ScheduleSend {
                every_s: Some(_),
                ..
            }
        ) && !self
            .manifest()
            .has_feature(feature::SCHEDULED_SENDS_RECURRING)
        {
            return Err(ClientError::Unsupported {
                method: feature::SCHEDULED_SENDS_RECURRING,
            });
        }
        if matches!(
            body,
            RequestBody::UpdateProject {
                allow_unrelated_history: true,
                ..
            }
        ) && !self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::UPDATE_PROJECT_ALLOW_UNRELATED_HISTORY)
        {
            return Err(ClientError::Daemon(fleet_protocol::ProtoError::new(
                fleet_protocol::ErrorCode::Unsupported,
                "this older daemon does not support --allow-unrelated-history; it works after the person restarts Fleet",
            )));
        }
        if matches!(body, RequestBody::RemoveProject { force: true, .. })
            && !self.manifest().has_feature(feature::REMOVE_PROJECT_FORCE)
        {
            // An older daemon would ignore it and remove without the check.
            return Err(ClientError::Unsupported {
                method: feature::REMOVE_PROJECT_FORCE,
            });
        }
        let uses_worktree_reuse = match body {
            RequestBody::RecycleWorktree { .. }
            | RequestBody::ReuseWorktree { .. }
            | RequestBody::WorktreeHints { .. } => true,
            RequestBody::UpdateProject { reuse, .. } => reuse.is_some(),
            _ => false,
        };
        if uses_worktree_reuse
            && !self
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::WORKTREE_REUSE)
        {
            return Err(ClientError::Unsupported {
                method: "worktree.reuse",
            });
        }
        if !self.core.welcome.manifest.serves_method(method) {
            return Err(ClientError::Unsupported { method });
        }
        if matches!(body, RequestBody::CreateWorktree { group: Some(_), .. })
            && !self
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::WORKTREE_GROUPS)
        {
            // An older daemon would ignore the field and create an ungrouped
            // worktree: refuse instead of dropping the group silently.
            return Err(ClientError::Unsupported {
                method: "worktree.groups",
            });
        }
        if matches!(
            body,
            RequestBody::GetWorktreeBase { .. } | RequestBody::SetWorktreeBase { .. }
        ) && !self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::WORKTREE_BASE_BRANCH)
        {
            return Err(ClientError::Unsupported { method });
        }
        if matches!(
            body,
            RequestBody::UpdateSessionSettings {
                handoff: Some(_),
                ..
            }
        ) && !self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_HANDOFF)
        {
            // An older daemon would ignore the field and apply a model meant
            // for the new harness to the old one.
            return Err(ClientError::Unsupported {
                method: "session.handoff",
            });
        }
        if matches!(
            body,
            RequestBody::UpdateSessionSettings {
                handoff: Some(fleet_protocol::HandoffChange::Queue { force: true, .. }),
                ..
            }
        ) && !self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_HANDOFF_NAMED_FORCE)
        {
            // An older daemon takes the running tasks for a missing list and
            // cannot see a truncated report: its force could stop work
            // nobody was shown. Unforced handoffs and a cancel still go.
            return Err(ClientError::NamedForceUnsupported);
        }
        let sets_speed = match body {
            RequestBody::CreateSession(params)
            | RequestBody::CreateSessionWithTurn(params)
            | RequestBody::CreateSessionWithTurnAndSubscribe(params) => params.speed.is_some(),
            RequestBody::UpdateSessionSettings { speed, .. } => speed.is_some(),
            _ => false,
        };
        if sets_speed
            && !self
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSION_SPEED)
        {
            // An older daemon would ignore the field and falsely report success.
            return Err(ClientError::Unsupported {
                method: "session.speed",
            });
        }
        let uses_interrupted_cause = match body {
            RequestBody::ListSessions { filter, .. } => filter.interrupted_cause.is_some(),
            RequestBody::ResumeInterrupted { cause, .. }
            | RequestBody::DismissInterrupted { cause, .. } => cause.is_some(),
            _ => false,
        };
        if uses_interrupted_cause
            && !self
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSIONS_USAGE_LIMITED)
        {
            // An older daemon ignores it and acts on every interrupted session.
            return Err(ClientError::Unsupported {
                method: "sessions.usage_limited",
            });
        }
        if let RequestBody::SendTurn {
            options, if_busy, ..
        } = body
        {
            options
                .validate()
                .map_err(|m| ClientError::Daemon(fleet_protocol::ProtoError::invalid_request(m)))?;
            if (options.if_state.is_some() || options.steer)
                && !self
                    .manifest()
                    .has_feature(fleet_protocol::handshake::feature::SEND_TURN_OPTIONS)
            {
                return Err(ClientError::Daemon(
                    fleet_protocol::ProtoError::unsupported(
                        "this older daemon lacks send_turn.options for if_state/steer; they work after the person restarts Fleet",
                    ).with_unsupported_feature(fleet_protocol::handshake::feature::SEND_TURN_OPTIONS),
                ));
            }
            if !if_busy.is_queue()
                && !self
                    .manifest()
                    .has_feature(fleet_protocol::handshake::feature::QUEUED_TURN_REPLIES)
            {
                return Err(ClientError::Daemon(
                    fleet_protocol::ProtoError::unsupported(
                        "this older daemon cannot enforce if_busy for sends; it works after the person restarts Fleet",
                    )
                    .with_unsupported_feature(
                        fleet_protocol::handshake::feature::QUEUED_TURN_REPLIES,
                    ),
                ));
            }
        }
        if let RequestBody::UpdateSessionPlugins { patch, .. }
        | RequestBody::UpdateProjectPlugins { patch, .. } = body
            && !patch.extensions.is_empty()
            && !self
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::EXTENSION_CONSENT)
        {
            return Err(ClientError::Unsupported { method });
        }
        let managed = match body {
            RequestBody::CreateSession(params)
            | RequestBody::CreateSessionWithTurn(params)
            | RequestBody::CreateSessionWithTurnAndSubscribe(params) => {
                params.mcp_servers.as_ref().is_some_and(|v| !v.is_empty())
            }
            RequestBody::SetSessionPlugins { mcp_servers, .. } => {
                mcp_servers.as_ref().is_some_and(|v| !v.is_empty())
            }
            RequestBody::SetProjectPlugins {
                selection,
                mcp_servers,
                ..
            } => {
                !selection.mcp_servers.is_empty()
                    || mcp_servers.as_ref().is_some_and(|v| !v.is_empty())
            }
            RequestBody::UpdateSessionPlugins { patch, .. }
            | RequestBody::UpdateProjectPlugins { patch, .. } => {
                !patch.enable_mcp.is_empty() || !patch.disable_mcp.is_empty()
            }
            _ => false,
        };
        if managed
            && !self
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::MCP_SERVERS_SELECTION)
        {
            return Err(ClientError::Unsupported { method });
        }
        if matches!(
            body,
            RequestBody::StartMcpSignIn { .. }
                | RequestBody::WaitMcpSignIn { .. }
                | RequestBody::FinishMcpSignIn { .. }
                | RequestBody::CancelMcpSignIn { .. }
                | RequestBody::McpSignOut { .. }
        ) && !self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::MCP_SERVERS_OAUTH)
        {
            return Err(ClientError::Unsupported { method });
        }
        Ok(())
    }

    async fn limited<T>(
        &self,
        method: &'static str,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        match self.timeout {
            None => work.await,
            Some(after) => tokio::time::timeout(after, work)
                .await
                .map_err(|_| ClientError::Timeout { method, after })?,
        }
    }

    async fn call(&self, meta: RequestMeta, body: RequestBody) -> Result<ResponseBody> {
        let shared = &self.core.shared;
        let id = shared.next_id();
        let bytes = shared.encode(&ClientMessage::Request(
            Request::new(id, body).with_meta(meta),
        ))?;
        let (reply_tx, reply_rx) = oneshot::channel();
        shared.register(id, Slot::Reply(reply_tx))?;
        let _forget = Forget { shared, id };
        if self.core.out.send(bytes).await.is_err() {
            return Err(shared.disconnected());
        }
        reply_rx.await.map_err(|_| shared.disconnected())?
    }

    // -- subscriptions --------------------------------------------------------

    /// Starts a create and returns its live subscription before the receipt.
    /// Read the events while awaiting the receipt, which identifies the initial turn.
    pub async fn create_session_with_turn_and_subscribe(
        &self,
        params: CreateSession,
    ) -> Result<(
        SessionId,
        Subscription,
        impl Future<Output = Result<SessionCreateReceipt>>,
    )> {
        let request = RequestBody::CreateSessionWithTurnAndSubscribe(params);
        let method = request.method();
        self.check_request(&request)?;
        let shared = &self.core.shared;
        let id = shared.next_id();
        let bytes = shared.encode(&ClientMessage::Request(Request::new(id, request)))?;
        let (tx, rx) = mpsc::channel(self.core.subscription_queue);
        let state = Arc::new(SubState::default());
        let (start_tx, start_rx) = oneshot::channel();
        let (reply, mut response) = oneshot::channel();
        let forget = Forget { shared, id };
        let begin = tokio::time::Instant::now();
        let ready = self
            .limited(method, async {
                let permit = self
                    .core
                    .out
                    .reserve()
                    .await
                    .map_err(|_| shared.disconnected())?;
                shared.register(
                    id,
                    Slot::CreateSubscribe {
                        reply,
                        startup: Some((
                            start_tx,
                            Route {
                                tx,
                                state: Arc::clone(&state),
                            },
                        )),
                    },
                )?;
                permit.send(bytes);
                if let Ok(ready) = start_rx.await {
                    Ok(ready)
                } else {
                    let body = (&mut response).await.map_err(|_| shared.disconnected())??;
                    Err(ClientError::unexpected("create subscription start", &body))
                }
            })
            .await?;
        let events = Subscription::new(
            self.clone(),
            ready.sub,
            rx,
            state,
            ready.cursor,
            ready.cursor,
        );
        let receipt = async move {
            let _forget = forget;
            let wait = async { response.await.map_err(|_| shared.disconnected())? };
            let body = match self.timeout {
                Some(after) => tokio::time::timeout_at(begin + after, wait)
                    .await
                    .map_err(|_| ClientError::Timeout { method, after })??,
                None => wait.await?,
            };
            match body {
                ResponseBody::SessionCreatedAndSubscribed {
                    receipt,
                    sub,
                    cursor,
                } if sub == ready.sub
                    && cursor == ready.cursor
                    && receipt.session.id == ready.session =>
                {
                    Ok(receipt)
                }
                other => Err(ClientError::unexpected(method, &other)),
            }
        };
        Ok((ready.session, events, receipt))
    }

    /// Starts a subscription.
    ///
    /// With `after`, the daemon replays its journal from that cursor; if it
    /// cannot (the cursor fell off the journal, or the daemon restarted) it
    /// subscribes live and the stream's first item is
    /// [`SubscriptionItem::SnapshotRequired`](crate::SubscriptionItem).
    /// When the call returns the subscription is live: listing afterwards
    /// cannot miss changes.
    ///
    /// # Errors
    ///
    /// As [`Client::request`]; `ResourceExhausted` when the connection has too
    /// many subscriptions.
    pub async fn subscribe(
        &self,
        filter: SubscriptionFilter,
        after: Option<Cursor>,
    ) -> Result<Subscription> {
        const METHOD: &str = "subscribe";
        let (body, rx, state) = self
            .request_subscribing(METHOD, RequestBody::Subscribe { filter, after })
            .await?;
        match body {
            ResponseBody::Subscribed { sub, cursor } => Ok(Subscription::new(
                self.clone(),
                sub,
                rx,
                state,
                cursor,
                after.unwrap_or(cursor),
            )),
            other => Err(ClientError::unexpected(METHOD, &other)),
        }
    }

    /// Opens a session for viewing: a bounded snapshot (the session and its
    /// newest `tail` items, at most 500) and a subscription that continues it
    /// with no gap. The subscription may repeat what the snapshot already
    /// holds (harmless: [`OpenedSession`]'s model drops or re-applies it);
    /// see `fleet_protocol::SessionOpened`.
    ///
    /// # Errors
    ///
    /// As [`Client::request`]; `NotFound` for an unknown session,
    /// `ResourceExhausted` when the connection has too many subscriptions.
    pub async fn open_session(
        &self,
        session: SessionId,
        tail: u32,
        include_deltas: bool,
    ) -> Result<OpenedSession> {
        self.open_session_with(
            session,
            tail,
            OpenOptions {
                include_deltas,
                include_commands: false,
            },
        )
        .await
    }

    /// [`Client::open_session`] with every option: a subscription that also
    /// carries `session_commands` events (the answer's snapshot of the set is
    /// [`OpenedSession::take_commands`]).
    ///
    /// # Errors
    ///
    /// As [`Client::open_session`].
    pub async fn open_session_with(
        &self,
        session: SessionId,
        tail: u32,
        options: OpenOptions,
    ) -> Result<OpenedSession> {
        const METHOD: &str = "open_session";
        let OpenOptions {
            include_deltas,
            include_commands,
        } = options;
        let (body, rx, state) = self
            .request_subscribing(
                METHOD,
                RequestBody::OpenSession {
                    session,
                    tail,
                    include_deltas,
                    include_commands,
                },
            )
            .await?;
        match body {
            ResponseBody::SessionOpened(opened) => {
                let events = Subscription::new(
                    self.clone(),
                    opened.sub,
                    rx,
                    state,
                    opened.cursor,
                    opened.cursor,
                );
                Ok(OpenedSession::new(self.clone(), opened, events))
            }
            other => Err(ClientError::unexpected(METHOD, &other)),
        }
    }

    /// Sends a request whose answer starts a subscription; the reader
    /// installs the route before the answer is handed over, so no event of
    /// the new subscription can be missed.
    async fn request_subscribing(
        &self,
        method: &'static str,
        body: RequestBody,
    ) -> Result<(ResponseBody, mpsc::Receiver<Raw>, Arc<SubState>)> {
        if !self.core.welcome.manifest.serves_method(method) {
            return Err(ClientError::Unsupported { method });
        }
        let shared = &self.core.shared;
        let (tx, rx) = mpsc::channel(self.core.subscription_queue);
        let state = Arc::new(SubState::default());
        let id = shared.next_id();
        let bytes = shared.encode(&ClientMessage::Request(Request::new(id, body)))?;
        let (reply_tx, reply_rx) = oneshot::channel();
        shared.register(
            id,
            Slot::Subscribe {
                reply: reply_tx,
                route: Route {
                    tx,
                    state: Arc::clone(&state),
                },
            },
        )?;
        let wait = async {
            if self.core.out.send(bytes).await.is_err() {
                return Err(shared.disconnected());
            }
            reply_rx.await.map_err(|_| shared.disconnected())?
        };
        let body = self.limited(method, wait).await?;
        Ok((body, rx, state))
    }

    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.core.shared
    }

    /// Closes this connection now, failing in-flight requests and ending
    /// subscriptions. Other clones see [`ClientError::Disconnected`].
    pub fn close(&self) {
        self.core.shared.close(DisconnectReason::ClientClosed);
    }
}

/// Removes an abandoned plain request from the pending table.
struct Forget<'a> {
    shared: &'a Arc<Shared>,
    id: u64,
}

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        self.shared.forget(self.id);
    }
}

pub(crate) struct ChallengeCheck<'a> {
    pub(crate) strict: bool,
    pub(crate) client_nonce: &'a fleet_protocol::Nonce,
    pub(crate) challenge: &'a fleet_protocol::Challenge,
    pub(crate) expected_pid: Option<u32>,
    pub(crate) expected_instance_id: Option<&'a fleet_protocol::Nonce>,
    pub(crate) token: Option<&'a [u8]>,
    pub(crate) session_credential: Option<&'a fleet_core::session_credential::SessionCredential>,
    pub(crate) is_session_home: bool,
    pub(crate) remote: Option<&'a fleet_protocol::RemoteSecret>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ChallengeCheckOutcome {
    Ok,
    TokenProofMismatch,
    IdentityMismatch(String),
}

pub(crate) fn verify_challenge_proofs(check: &ChallengeCheck<'_>) -> ChallengeCheckOutcome {
    let ch = check.challenge;
    let mismatch = |msg: &str| ChallengeCheckOutcome::IdentityMismatch(msg.into());
    if ch.daemon_pid == Some(0) {
        return mismatch("challenge reported daemon pid 0");
    }
    if let Some(expected) = check.expected_pid
        && ch.daemon_pid != Some(expected)
    {
        return ChallengeCheckOutcome::IdentityMismatch(format!(
            "challenge daemon pid {:?} does not match expected pid {expected}",
            ch.daemon_pid
        ));
    }
    if let Some(expected_inst) = check.expected_instance_id
        && ch.instance_id.as_ref() != Some(expected_inst)
    {
        return mismatch("challenge instance id does not match daemon lock");
    }
    if check.strict {
        if ch.daemon_pid.is_none() {
            return mismatch("challenge missing daemon pid");
        }
        if ch.instance_id.is_none() {
            return mismatch("challenge missing instance id");
        }
        if check.token.is_none() && check.session_credential.is_none() && check.remote.is_none() {
            return mismatch("no credential available to verify challenge proof");
        }
    }
    if let Some(remote) = check.remote
        && (check.strict || ch.remote_server_proof.is_some())
    {
        let (Some(pid), Some(proof)) = (ch.daemon_pid, ch.remote_server_proof.as_ref()) else {
            return mismatch("challenge missing remote server proof or daemon pid");
        };
        if !remote.verify_server_proof(check.client_nonce, &ch.nonce, pid, proof) {
            return mismatch("invalid challenge remote server proof");
        }
    }
    if let Some(cred) = check.session_credential
        && ((check.strict && (check.token.is_none() || check.is_session_home))
            || ch.session_server_proof.is_some())
    {
        let (Some(pid), Some(proof)) = (ch.daemon_pid, ch.session_server_proof.as_ref()) else {
            return mismatch("challenge missing session server proof or daemon pid");
        };
        if !fleet_protocol::verify_server_session_proof(
            cred.secret(),
            check.client_nonce,
            &ch.nonce,
            pid,
            proof,
        ) {
            return mismatch("invalid challenge session server proof");
        }
    }
    if let Some(token) = check.token
        && (check.strict || ch.server_proof.is_some())
    {
        let (Some(pid), Some(inst), Some(proof)) = (
            ch.daemon_pid,
            ch.instance_id.as_ref(),
            ch.server_proof.as_ref(),
        ) else {
            return mismatch("challenge missing server proof, daemon pid, or instance id");
        };
        if !fleet_protocol::verify_server_token_proof(
            token,
            check.client_nonce,
            &ch.nonce,
            pid,
            inst,
            proof,
        ) {
            return ChallengeCheckOutcome::TokenProofMismatch;
        }
    }
    ChallengeCheckOutcome::Ok
}

fn handshake_timeout(after: Duration) -> ClientError {
    ClientError::Timeout {
        method: "handshake",
        after,
    }
}

struct DeadlineIo<T>(T, Option<tokio::time::Instant>, Option<Arc<AtomicBool>>);
impl<T> DeadlineIo<T> {
    fn check(&self) -> IoRes<()> {
        if self.1.is_some_and(|dl| tokio::time::Instant::now() >= dl) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for DeadlineIo<T> {
    fn poll_read(mut self: Pin<&mut Self>, c: &mut Ctx<'_>, b: &mut IoBuf<'_>) -> Poll<IoRes<()>> {
        self.check()?;
        Pin::new(&mut self.0).poll_read(c, b)
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for DeadlineIo<T> {
    fn poll_write(mut self: Pin<&mut Self>, c: &mut Ctx<'_>, b: &[u8]) -> Poll<IoRes<usize>> {
        self.check()?;
        let res = Pin::new(&mut self.0).poll_write(c, b);
        if matches!(res, Poll::Ready(Ok(n)) if n > 0)
            && let Some(flag) = &self.2
        {
            flag.store(true, Ordering::Release);
        }
        res
    }
    fn poll_flush(mut self: Pin<&mut Self>, c: &mut Ctx<'_>) -> Poll<IoRes<()>> {
        self.check()?;
        Pin::new(&mut self.0).poll_flush(c)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, c: &mut Ctx<'_>) -> Poll<IoRes<()>> {
        self.check()?;
        Pin::new(&mut self.0).poll_shutdown(c)
    }
}

struct AuthCharge<'a>(&'a mut AuthBudget, Arc<AtomicBool>);
impl Drop for AuthCharge<'_> {
    fn drop(&mut self) {
        if self.1.load(Ordering::Acquire) && self.0.max > 0 && self.0.retries == self.0.max {
            self.0.retries = self.0.max + 1;
        }
    }
}

/// `Hello` -> `Challenge` -> `Auth` -> `Welcome`, with the 64 KiB pre-auth
/// frame cap. Any decode failure before `Welcome` is fatal.
async fn handshake<T>(
    io: DeadlineIo<T>,
    token: Option<&[u8]>,
    options: &ConnectOptions,
    connector: Option<&Connector>,
    expected_pid: Option<u32>,
    expected_instance_id: Option<&fleet_protocol::Nonce>,
    budget: &mut AuthBudget,
) -> Result<(Framed<DeadlineIo<T>, ClientCodec>, Welcome)>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let mut framed = Framed::new(io, ClientCodec::pre_auth(options.codec));
    let mut client = options.client.clone();
    if options.remote.is_some() {
        client.kind = fleet_protocol::ClientKind::Remote;
    }
    let client_nonce = fleet_protocol::Nonce::random();
    framed
        .send(ClientMessage::Hello(Hello {
            protocol: ProtocolRange::CURRENT,
            codec: options.codec,
            client,
            features: options.features.clone(),
            client_nonce: Some(client_nonce),
            session: options.session_credential.as_ref().map(|c| *c.session()),
        }))
        .await?;

    let challenge = match next_server_message(&mut framed).await? {
        ServerMessage::Challenge(challenge) => challenge,
        other => return Err(unexpected_handshake("Challenge", &other)),
    };
    if ProtocolRange::CURRENT
        .negotiate(&challenge.server_protocol)
        .is_none()
    {
        return Err(ClientError::VersionMismatch {
            client: ProtocolRange::CURRENT,
            daemon: challenge.server_protocol,
        });
    }

    let uses_token = token.is_some()
        && options.remote.is_none()
        && options.client.kind != fleet_protocol::ClientKind::Remote;
    let after = options.handshake_timeout;
    let hs_dl = framed
        .get_ref()
        .1
        .unwrap_or_else(|| tokio::time::Instant::now() + after);
    #[cfg(windows)]
    let is_session_home = if options.session_credential.is_some()
        && token.is_some()
        && !options.session_homes_unknown
        && let (Some(issuer), Some(conn)) = (options.session_homes.first(), connector)
    {
        let (issuer, home) = (issuer.clone(), conn.paths().home.clone());
        let sem = Some(&conn.inner.blocking_reads);
        run_handshake_blocking("fleet-hs-issuer", (hs_dl, after), sem, move |c| {
            let stop = || c.load(Ordering::Acquire);
            fleet_core::session_credential::same_dir_checked_with(
                &issuer, &home, &stop, None, None, None,
            )
        })
        .await?
        .ok_or_else(|| handshake_timeout(after))?
    } else {
        false
    };
    #[cfg(not(windows))]
    let is_session_home = false;
    let check = ChallengeCheck {
        strict: cfg!(windows),
        client_nonce: &client_nonce,
        challenge: &challenge,
        expected_pid,
        expected_instance_id,
        token,
        session_credential: options.session_credential.as_ref(),
        is_session_home,
        remote: options.remote.as_ref().map(|r| r.secret.as_ref()),
    };
    match verify_challenge_proofs(&check) {
        ChallengeCheckOutcome::Ok => {}
        ChallengeCheckOutcome::IdentityMismatch(detail) => {
            return Err(ClientError::ServerIdentity(detail));
        }
        ChallengeCheckOutcome::TokenProofMismatch => {
            if let (Some(old_token), Some(conn)) = (token, connector) {
                #[cfg(windows)]
                let reread = conn.paths().read_token_until(hs_dl).await;
                #[cfg(not(windows))]
                let reread = {
                    let (p, sem) = (conn.paths().clone(), Some(&conn.inner.blocking_reads));
                    run_handshake_blocking("fleet-hs-token", (hs_dl, after), sem, move |_| {
                        p.read_token()
                    })
                    .await
                    .and_then(std::convert::identity)
                };
                if reread.is_ok() && tokio::time::Instant::now() >= hs_dl {
                    return Err(handshake_timeout(after));
                }
                return Err(classify_token_reread(
                    old_token, uses_token, after, budget, reread,
                ));
            }
            return Err(ClientError::ServerIdentity(
                "invalid challenge server proof".into(),
            ));
        }
    }

    let session = options
        .session_credential
        .as_ref()
        .map(|credential| SessionProof {
            session: *credential.session(),
            proof: Proof::compute(credential.secret(), &challenge.nonce),
        });
    let charge = (uses_token && budget.max > 0 && budget.retries == budget.max).then(|| {
        let sent = Arc::new(AtomicBool::new(false));
        framed.get_mut().2 = Some(Arc::clone(&sent));
        AuthCharge(budget, sent)
    });
    framed
        .send(ClientMessage::Auth(Auth {
            proof: token.map_or(Proof::ZERO, |token| Proof::compute(token, &challenge.nonce)),
            session,
            remote: options.remote.as_ref().map(|remote| RemoteProof {
                proof: remote.secret.proof(&challenge.nonce),
                controller: remote.controller.clone(),
            }),
        }))
        .await?;
    framed.get_mut().2 = None;
    drop(charge);
    let welcome = match next_server_message(&mut framed).await {
        Err(ClientError::Rejected(GoodbyeReason::Unauthorized))
            if token.is_none() && options.session_credential.is_some() =>
        {
            return Err(ClientError::SessionCredentialOnlyRejected(
                GoodbyeReason::Unauthorized,
            ));
        }
        Err(error @ ClientError::Rejected(GoodbyeReason::Unauthorized)) if uses_token => {
            budget.rejected = true;
            return Err(error);
        }
        Err(error) => return Err(error),
        Ok(ServerMessage::Welcome(welcome)) => welcome,
        Ok(other) => return Err(unexpected_handshake("Welcome", &other)),
    };
    if !ProtocolRange::CURRENT.contains(welcome.protocol) {
        return Err(ClientError::VersionMismatch {
            client: ProtocolRange::CURRENT,
            daemon: ProtocolRange {
                min: welcome.protocol,
                max: welcome.protocol,
            },
        });
    }
    if let Some(challenge_pid) = challenge.daemon_pid
        && welcome.daemon.pid != challenge_pid
    {
        return Err(ClientError::ServerIdentity(format!(
            "welcome daemon pid {} does not match challenge pid {challenge_pid}",
            welcome.daemon.pid
        )));
    }
    Ok((framed, welcome))
}

/// The next message of the handshake; a `Goodbye` becomes a rejection.
async fn next_server_message<T>(
    framed: &mut Framed<DeadlineIo<T>, ClientCodec>,
) -> Result<ServerMessage>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let io = framed.get_ref();
    io.check().map_err(|e| ClientError::io("handshake", e))?;
    match framed.next().await {
        None => Err(ClientError::Disconnected(DisconnectReason::Eof)),
        Some(Err(e)) => Err(e.into()),
        Some(Ok(Err(failure))) => {
            framed
                .get_ref()
                .check()
                .map_err(|e| ClientError::io("handshake", e))?;
            Err(ClientError::Protocol(format!(
                "undecodable message during the handshake: {failure}"
            )))
        }
        Some(Ok(Ok(message))) => {
            framed
                .get_ref()
                .check()
                .map_err(|e| ClientError::io("handshake", e))?;
            match message {
                ServerMessage::Goodbye { reason } => Err(ClientError::Rejected(reason)),
                other => Ok(other),
            }
        }
    }
}

fn unexpected_handshake(wanted: &str, got: &ServerMessage) -> ClientError {
    let text = format!("{got:?}");
    let kind = text.split(['(', ' ', '{']).next().unwrap_or_default();
    ClientError::Protocol(format!(
        "expected {wanted} during the handshake, got {kind}"
    ))
}

struct CancelOnDrop(
    Arc<AtomicBool>,
    #[cfg(windows)] Option<std::thread::JoinHandle<()>>,
);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
        #[cfg(windows)]
        if let Some(h) = self.1.take() {
            use std::os::windows::io::AsRawHandle as _;
            // SAFETY: `h` owns the live OS thread handle for this call.
            unsafe {
                windows_sys::Win32::System::IO::CancelSynchronousIo(h.as_raw_handle().cast())
            };
        }
    }
}

pub(crate) fn run_if_unexpired<T>(
    (h, dl): (&tokio::runtime::Handle, tokio::time::Instant),
    flag: &AtomicBool,
    work: impl FnOnce() -> T,
) -> Option<T> {
    (!flag.load(Ordering::Acquire)).then(|| {
        let _e = h.enter();
        (tokio::time::Instant::now() < dl).then(work)
    })?
}

/// Runs blocking handshake work on a detached OS thread bounded by `deadline`.
pub(crate) async fn run_handshake_blocking<T: Send + 'static>(
    name: &'static str,
    (deadline, after): (tokio::time::Instant, Duration),
    permits: Option<&Arc<tokio::sync::Semaphore>>,
    work: impl FnOnce(Arc<AtomicBool>) -> T + Send + 'static,
) -> Result<T> {
    let to = || handshake_timeout(after);
    if tokio::time::Instant::now() >= deadline {
        return Err(to());
    }
    let permit = if let Some(s) = permits {
        let acq = tokio::time::timeout_at(deadline, Arc::clone(s).acquire_owned()).await;
        Some(acq.map_err(|_| to())?.map_err(|_| to())?)
    } else {
        None
    };
    let (cancel, (tx, rx)) = (
        Arc::new(AtomicBool::new(false)),
        tokio::sync::oneshot::channel(),
    );
    let (flag, handle) = (Arc::clone(&cancel), tokio::runtime::Handle::current());
    let h = std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            let out = run_if_unexpired((&handle, deadline), &flag, || work(Arc::clone(&flag)));
            drop(permit);
            let _ = out.map(|v| tx.send(v));
        })
        .map_err(|e| ClientError::io(name, e))?;
    #[cfg(windows)]
    let mut guard = CancelOnDrop(cancel, Some(h));
    #[cfg(not(windows))]
    let (_guard, _) = (CancelOnDrop(cancel), h);
    let res = tokio::time::timeout_at(deadline, rx)
        .await
        .map_err(|_| handshake_timeout(after))?;
    #[cfg(windows)]
    {
        guard.1 = None;
    }
    (tokio::time::Instant::now() < deadline)
        .then_some(())
        .ok_or_else(to)?;
    res.map_err(|_| ClientError::io(name, io::Error::other("handshake worker exited")))
}

/// Reads discovery and token inputs on detached blocking threads bounded by `dl`.
#[cfg(any(unix, test))]
pub(crate) async fn read_connect_inputs_until<D: Send + 'static>(
    dl: (tokio::time::Instant, Duration),
    permits: Option<&Arc<tokio::sync::Semaphore>>,
    sock: std::path::PathBuf,
    rd: impl FnOnce() -> Result<Option<D>> + Send + 'static,
    rt: impl FnOnce() -> Result<Option<Vec<u8>>> + Send + 'static,
) -> Result<(D, Result<Option<Vec<u8>>>)> {
    let Some(d) = run_handshake_blocking("fleet-hs-disc", dl, permits, move |_| rd()).await??
    else {
        return Err(ClientError::NotRunning(sock));
    };
    let t = run_handshake_blocking("fleet-hs-token", dl, permits, move |_| rt()).await?;
    Ok((d, t))
}

/// Classifies a token reread after a Challenge token-proof mismatch.
pub(crate) fn classify_token_reread(
    old: &[u8],
    uses_token: bool,
    after: Duration,
    budget: &mut AuthBudget,
    reread: Result<Option<Vec<u8>>>,
) -> ClientError {
    match reread {
        Ok(Some(cur)) if cur.as_slice() != old => {
            if uses_token {
                (budget.rejected, budget.token_rotated) = (true, true);
            }
            ClientError::Rejected(GoodbyeReason::Unauthorized)
        }
        Ok(_) => ClientError::ServerIdentity("invalid challenge server proof".into()),
        Err(ClientError::Io { ref source, .. }) if source.kind() == io::ErrorKind::TimedOut => {
            handshake_timeout(after)
        }
        Err(err) => err,
    }
}

/// Cancellable directory-identity check for Windows issuer verification.
#[cfg(all(windows, test))]
pub(crate) fn check_same_dir_cancellable(
    issuer: &std::path::Path,
    home: &std::path::Path,
    cancel: &AtomicBool,
    meta: impl Fn(&std::path::Path) -> io::Result<()>,
) -> Option<bool> {
    use fleet_core::session_credential::same_dir_checked_with as same;
    let stop = || cancel.load(Ordering::Acquire);
    same(issuer, home, &stop, Some(&meta), None, None)
}

/// Whether `home` is the data root of a daemon above this process (any home
/// in `options.session_homes`, the chain that issued its session credential):
/// a client inside an agent session must never start that daemon (starting
/// the person's daemon is the person's to do). Directories compare by device
/// and inode.
#[must_use]
pub fn targets_session_home(options: &ConnectOptions, home: &std::path::Path) -> bool {
    // A credential whose chain is missing (unset, or a root that could not be
    // listed) could be any daemon's: fail closed and start none.
    options.session_homes_unknown
        || (options.session_credential.is_some() && options.session_homes.is_empty())
        || options
            .session_homes
            .iter()
            .any(|issuer| fleet_core::session_credential::same_dir(issuer, home))
}

/// Whether a daemon this client starts should leave the client's Unix
/// session (`fleetd --detach`): only for a client outside every agent session.
/// A daemon an agent starts stays in the agent's session, so the agent's
/// daemon still sees its whole subtree as an agent.
#[must_use]
pub fn detach_spawned_daemon(options: &ConnectOptions) -> bool {
    options.session_credential.is_none()
        && options.session_homes.is_empty()
        && !options.session_homes_unknown
}

#[cfg(test)]
mod auth_write_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    struct GatedIo(Vec<u8>, usize, bool, Arc<AtomicUsize>, u8);
    impl AsyncRead for GatedIo {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Ctx<'_>,
            b: &mut IoBuf<'_>,
        ) -> Poll<IoRes<()>> {
            if self.2 && self.1 < self.0.len() {
                let n = (self.0.len() - self.1).min(b.remaining());
                b.put_slice(&self.0[self.1..self.1 + n]);
                self.1 += n;
                return Poll::Ready(Ok(()));
            }
            if self.4 == 3 && self.3.load(Ordering::SeqCst) > 0 {
                return Poll::Ready(Ok(()));
            }
            Poll::Pending
        }
    }
    impl AsyncWrite for GatedIo {
        fn poll_write(self: Pin<&mut Self>, _: &mut Ctx<'_>, b: &[u8]) -> Poll<IoRes<usize>> {
            use fleet_protocol::{Challenge, Nonce, ServerCodec};
            use tokio_util::codec::{Decoder as _, Encoder as _};
            let me = self.get_mut();
            if !me.2 {
                let mut rx = bytes::BytesMut::from(b);
                let mut sc = ServerCodec::pre_auth(Codec::MessagePack);
                let Ok(Some(Ok(ClientMessage::Hello(h)))) = sc.decode(&mut rx) else {
                    panic!("hello");
                };
                let (nonce, inst, pid) = (Nonce::random(), Nonce::random(), 4242_u32);
                let sp = fleet_protocol::server_token_proof(
                    b"tok",
                    &h.client_nonce.unwrap(),
                    &nonce,
                    pid,
                    &inst,
                );
                let ch = ServerMessage::Challenge(Challenge {
                    nonce,
                    server_protocol: ProtocolRange::CURRENT,
                    daemon_pid: Some(pid),
                    instance_id: Some(inst),
                    server_proof: Some(sp),
                    session_server_proof: None,
                    remote_server_proof: None,
                });
                let mut dst = bytes::BytesMut::new();
                sc.encode(ch, &mut dst).unwrap();
                me.0 = dst.to_vec();
                me.2 = true;
                return Poll::Ready(Ok(b.len()));
            }
            match me.4 {
                1 if me.3.fetch_add(1, Ordering::SeqCst) == 0 => Poll::Ready(Ok(1.min(b.len()))),
                0 | 1 => Poll::Pending,
                _ => {
                    me.3.fetch_add(b.len(), Ordering::SeqCst);
                    Poll::Ready(Ok(b.len()))
                }
            }
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Ctx<'_>) -> Poll<IoRes<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Ctx<'_>) -> Poll<IoRes<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn auth_retry_charges_only_after_transport_write() {
        let opts = ConnectOptions::default();
        let mut cx = Ctx::from_waker(std::task::Waker::noop());
        for mode in 0u8..4 {
            let wr = Arc::new(AtomicUsize::new(0));
            let im = if mode == 2 { 0 } else { mode };
            let io = GatedIo(Vec::new(), 0, false, Arc::clone(&wr), im);
            let mut bd = AuthBudget::new(1);
            bd.retries = 1;
            if mode == 2 {
                tokio::time::pause();
            }
            let dl = (mode == 2).then(|| tokio::time::Instant::now() + Duration::from_millis(50));
            let run = handshake(
                DeadlineIo(io, dl, None),
                Some(b"tok"),
                &opts,
                None,
                Some(4242),
                None,
                &mut bd,
            );
            let mut ft = Box::pin(run);
            match mode {
                0 | 1 => {
                    assert!(ft.as_mut().poll(&mut cx).is_pending());
                    drop(ft);
                    let got = (wr.load(Ordering::SeqCst) > 0, bd.retries);
                    assert_eq!(got, (mode == 1, 1 + mode));
                }
                2 => {
                    assert!(ft.as_mut().poll(&mut cx).is_pending());
                    tokio::time::advance(Duration::from_millis(60)).await;
                    let ok = matches!(ft.await, Err(ClientError::Io { source, .. }) if source.kind() == io::ErrorKind::TimedOut);
                    assert!(ok && wr.load(Ordering::SeqCst) == 0 && bd.retries == 1);
                    tokio::time::resume();
                }
                _ => {
                    let ok = matches!(ft.await, Err(ClientError::Disconnected(_)));
                    assert!(ok && wr.load(Ordering::SeqCst) > 0 && bd.retries == 2);
                }
            }
        }
    }
}
