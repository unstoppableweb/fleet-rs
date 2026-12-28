//! The daemon's on-disk presence: where the socket, token and discovery file
//! live under a data root.
//!
//! This mirrors the layout `fleet-daemon` publishes (`run/fleetd.sock`,
//! `run/token`, `run/daemon.json`); it is duplicated here so that thin
//! clients (CLI, GUI, MCP bridge) do not link the whole daemon. The
//! integration tests connect to a real `fleetd`, which fails if the two ever
//! drift apart.

use std::io;
#[cfg(any(unix, windows))]
use std::io::Read as _;
use std::path::{Path, PathBuf};

use compact_str::CompactString;
use fleet_core::Timestamp;
#[cfg(unix)]
use fleet_core::file_lock::FileLock;
use fleet_protocol::ProtocolRange;
use serde::{Deserialize, Serialize};

use crate::error::{ClientError, Result};

/// Environment variable overriding the data root.
pub const FLEET_HOME_ENV: &str = "FLEET_HOME";

/// Paths of the files a client needs, derived from the data root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Paths {
    /// Data root (`$FLEET_HOME`, default `~/.fleet`).
    pub home: PathBuf,
    /// Runtime directory (mode 0700).
    pub run_dir: PathBuf,
    /// Unix socket the daemon listens on.
    pub socket: PathBuf,
    /// Discovery descriptor (`daemon.json`).
    pub discovery: PathBuf,
    /// Auth token file.
    pub token: PathBuf,
    /// Bearer token of the daemon's opt-in HTTP MCP endpoint (`mcp.token`).
    pub mcp_token: PathBuf,
    /// Advisory lock serializing daemon spawns.
    pub spawn_lock: PathBuf,
    /// Daemon log directory.
    pub logs: PathBuf,
}

impl Paths {
    /// Layout under `home`.
    #[must_use]
    pub fn new(home: impl Into<PathBuf>) -> Self {
        let home = home.into();
        let run_dir = home.join("run");
        Self {
            socket: run_dir.join("fleetd.sock"),
            discovery: run_dir.join("daemon.json"),
            token: run_dir.join("token"),
            mcp_token: run_dir.join("mcp.token"),
            spawn_lock: run_dir.join("spawn.lock"),
            logs: home.join("logs"),
            run_dir,
            home,
        }
    }

    /// Resolves the data root: `explicit`, else `$FLEET_HOME`, else
    /// `~/.fleet`.
    #[must_use]
    pub fn resolve(explicit: Option<&Path>) -> Self {
        if let Some(home) = explicit {
            return Self::new(home);
        }
        if let Some(home) = std::env::var_os(FLEET_HOME_ENV).filter(|v| !v.is_empty()) {
            return Self::new(PathBuf::from(home));
        }
        let base = std::env::home_dir().unwrap_or_else(|| PathBuf::from("."));
        Self::new(base.join(".fleet"))
    }

    /// Whether a live process holds fleetd's advisory instance lock. Unlike
    /// discovery, this also detects a daemon that has not bound its socket yet.
    pub fn daemon_is_locked(&self) -> Result<bool> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;

            use rustix::fs::{FlockOperation, OFlags, flock};
            let path = self.run_dir.join("fleetd.lock");
            let file = match std::fs::OpenOptions::new()
                .read(true)
                .custom_flags((OFlags::NONBLOCK | OFlags::NOFOLLOW).bits().cast_signed())
                .open(&path)
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(error) => return Err(ClientError::io("open daemon lock", error)),
            };
            let metadata = file
                .metadata()
                .map_err(|error| ClientError::io("inspect daemon lock", error))?;
            if !metadata.is_file() {
                return Err(ClientError::io(
                    "inspect daemon lock",
                    io::Error::new(io::ErrorKind::InvalidData, "expected a regular file"),
                ));
            }
            match flock(&file, FlockOperation::NonBlockingLockShared) {
                Ok(()) => {
                    drop(FileLock::adopt(file));
                    Ok(false)
                }
                Err(rustix::io::Errno::WOULDBLOCK) => Ok(true),
                Err(error) => Err(ClientError::io("probe daemon lock", error.into())),
            }
        }
        #[cfg(windows)]
        {
            self.daemon_is_locked_until(
                std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET,
            )
        }
        #[cfg(not(any(unix, windows)))]
        {
            Err(ClientError::io(
                "probe daemon lock",
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "daemon lock probing is not implemented on this platform",
                ),
            ))
        }
    }

    #[cfg(windows)]
    pub(crate) fn daemon_is_locked_until(&self, deadline: std::time::Instant) -> Result<bool> {
        use fleet_core::win_ipc_acl::{
            INSTANCE_MARKER_LEN, INSTANCE_MARKER_OFFSET, LOCK_HOLDER_OFFSET, LOCK_MARKER_LEN,
            LOCK_MARKER_OFFSET, is_private_file_write_exclusive_checked, open_private_read_until,
            try_lock_range, unlock_range,
        };
        let path = self.run_dir.join("fleetd.lock");
        let file = match open_private_read_until(&path, deadline) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(ClientError::io("open daemon lock", error)),
        };
        for (offset, len) in [
            (INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN),
            (LOCK_MARKER_OFFSET, LOCK_MARKER_LEN),
            (LOCK_HOLDER_OFFSET, 1),
        ] {
            match try_lock_range(&file, offset, len, false) {
                Ok(true) => {
                    let _ = unlock_range(&file, offset, len);
                }
                Ok(false) => return Ok(true),
                Err(error) => return Err(ClientError::io("probe daemon lock", error)),
            }
        }
        drop(file);
        is_private_file_write_exclusive_checked(&path, None)
            .map_err(|error| ClientError::io("probe daemon lock", error))
    }

    /// Best-effort PID of a daemon in startup, including backup/migration.
    /// Unreadable, invalid or stale advisory metadata is absent, never a
    /// readiness error. The live PID and held lock are hints only; readiness
    /// still requires an authenticated socket connection.
    #[cfg(unix)]
    pub fn starting_pid(&self) -> Option<u32> {
        const MAX_MARKER: u64 = 4096;
        #[derive(Deserialize)]
        struct Starting {
            pid: u32,
            state: String,
        }
        // Do not take a transient probe lock before a startup marker exists:
        // that could race the daemon's first attempt to acquire its lock.
        let path = self.run_dir.join("starting.json");
        // Opening a FIFO for read can block before any timeout is polled.
        // O_NONBLOCK avoids that even if the directory entry changes between
        // inspection and open; fstat rejects every special file before reading.
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.custom_flags(
                (rustix::fs::OFlags::NONBLOCK | rustix::fs::OFlags::NOFOLLOW)
                    .bits()
                    .cast_signed(),
            );
        }
        if !std::fs::symlink_metadata(&path).ok()?.is_file() {
            return None;
        }
        let file = options.open(&path).ok()?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() || meta.len() > MAX_MARKER {
            return None;
        }
        let mut bytes = Vec::new();
        file.take(MAX_MARKER + 1).read_to_end(&mut bytes).ok()?;
        if bytes.len() > usize::try_from(MAX_MARKER).ok()? {
            return None;
        }
        let status = serde_json::from_slice::<Starting>(&bytes)
            .ok()
            .filter(|s| s.state == "starting")?;
        let pid = i32::try_from(status.pid)
            .ok()
            .and_then(rustix::process::Pid::from_raw)?;
        if rustix::process::test_kill_process(pid) == Err(rustix::io::Errno::SRCH) {
            return None;
        }
        self.daemon_is_locked().ok()?.then_some(status.pid)
    }

    /// Verified PID of a daemon in startup, including backup/migration.
    #[cfg(windows)]
    pub fn starting_pid(&self) -> Option<u32> {
        let pid = Self::read_starting_marker(&self.run_dir.join("starting.json"))?;
        let lock = self.run_dir.join("fleetd.lock");
        let LiveLockHolder::Bound(holder) = read_live_lock_holder_checked(&lock, &|| true).ok()?
        else {
            return None;
        };
        (holder.pid == pid && verify_live_holder_process(&holder)).then_some(pid)
    }

    /// Verified PID of a starting daemon, bounded by `deadline`.
    ///
    /// Absent, oversized, invalid, or unmatched markers return `Ok(None)`.
    /// Probe timeouts, contention, permission errors, and unsupported lock
    /// formats return `Err`.
    #[cfg(windows)]
    pub async fn starting_pid_until(&self, deadline: tokio::time::Instant) -> Result<Option<u32>> {
        self.starting_pid_until_with(
            deadline,
            read_starting_marker_bytes_checked,
            read_live_lock_holder_checked,
            verify_live_holder_process,
        )
        .await
    }

    #[cfg(windows)]
    pub(crate) async fn starting_pid_until_with(
        &self,
        deadline: tokio::time::Instant,
        marker_op: impl Fn(&Path, &dyn Fn() -> bool) -> io::Result<Vec<u8>> + Send + Sync + 'static,
        lock_op: impl Fn(&Path, &dyn Fn() -> bool) -> io::Result<LiveLockHolder> + Send + Sync + 'static,
        verify_op: impl Fn(&fleet_core::win_ipc_acl::LockHolder) -> bool + Send + Sync + 'static,
    ) -> Result<Option<u32>> {
        enum StartingLockProbe {
            Matched,
            Absent,
            Unbound,
            UnsupportedFormat,
        }
        let lock_op: LiveLockReadOp = std::sync::Arc::new(lock_op);
        let before = self
            .read_live_lock_holder_once_with(deadline, std::sync::Arc::clone(&lock_op))
            .await?;
        let marker = self.run_dir.join("starting.json");
        let bytes = match run_runtime_op_with(&marker, deadline, marker_op).await {
            Ok(bytes) => bytes,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::InvalidData
                ) =>
            {
                return Ok(None);
            }
            Err(e) if is_contention_or_timeout(&e) => {
                return Err(ClientError::Timeout {
                    method: "connect",
                    after: std::time::Duration::ZERO,
                });
            }
            Err(e) => return Err(ClientError::io("read starting marker", e)),
        };
        let Some(pid) = Self::parse_starting_marker(&bytes) else {
            return Ok(None);
        };
        let before = match before {
            LiveLockHolder::Bound(holder) if holder.pid == pid => holder,
            LiveLockHolder::Bound(_) | LiveLockHolder::Unlocked | LiveLockHolder::Starting => {
                return Ok(None);
            }
            LiveLockHolder::Unbound => return Err(unbound_lock_identity_error()),
            LiveLockHolder::UnsupportedFormat => return Err(unsupported_lock_format_error()),
        };
        let lock = self.run_dir.join("fleetd.lock");
        match run_runtime_op_with(&lock, deadline, move |p, a| match lock_op(p, a)? {
            LiveLockHolder::Bound(holder) => {
                if holder != before {
                    return Ok(StartingLockProbe::Absent);
                }
                a().then_some(()).ok_or_else(runtime_read_timeout)?;
                let verified = verify_op(&holder);
                a().then_some(()).ok_or_else(runtime_read_timeout)?;
                Ok(if verified {
                    StartingLockProbe::Matched
                } else {
                    StartingLockProbe::Absent
                })
            }
            LiveLockHolder::Unlocked | LiveLockHolder::Starting => Ok(StartingLockProbe::Absent),
            LiveLockHolder::Unbound => Ok(StartingLockProbe::Unbound),
            LiveLockHolder::UnsupportedFormat => Ok(StartingLockProbe::UnsupportedFormat),
        })
        .await
        {
            Ok(StartingLockProbe::Matched) => Ok(Some(pid)),
            Ok(StartingLockProbe::Absent) => Ok(None),
            Ok(StartingLockProbe::Unbound) => Err(unbound_lock_identity_error()),
            Ok(StartingLockProbe::UnsupportedFormat) => Err(unsupported_lock_format_error()),
            Err(e) if is_contention_or_timeout(&e) => Err(ClientError::Timeout {
                method: "connect",
                after: std::time::Duration::ZERO,
            }),
            Err(e) => Err(ClientError::io("read daemon lock", e)),
        }
    }

    /// Classifies the live Windows daemon lock within `deadline` without relying on
    /// the advisory `starting.json` marker or spawning a daemon.
    #[cfg(windows)]
    pub async fn windows_startup_state_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<WindowsStartupState> {
        self.windows_startup_state_with(deadline, || {}).await
    }

    #[cfg(all(test, windows))]
    pub(crate) async fn windows_startup_state_until_after_metadata(
        &self,
        deadline: tokio::time::Instant,
        on_after_metadata: impl FnMut(),
    ) -> Result<WindowsStartupState> {
        self.windows_startup_state_with(deadline, on_after_metadata)
            .await
    }

    #[cfg(windows)]
    async fn windows_startup_state_with(
        &self,
        deadline: tokio::time::Instant,
        mut on_after_metadata: impl FnMut(),
    ) -> Result<WindowsStartupState> {
        let mut current = self.read_live_lock_holder_until(deadline).await?;
        let mut rechecked_dead = false;
        loop {
            match current {
                LiveLockHolder::Unlocked => return Ok(WindowsStartupState::NotRunning),
                LiveLockHolder::Starting => {
                    return Ok(WindowsStartupState::Starting { pid: None });
                }
                LiveLockHolder::Unbound => return Err(unbound_lock_identity_error()),
                LiveLockHolder::UnsupportedFormat => return Err(unsupported_lock_format_error()),
                LiveLockHolder::Bound(holder) => {
                    if !verify_live_holder_process(&holder) {
                        if rechecked_dead {
                            return Ok(WindowsStartupState::Starting { pid: None });
                        }
                        rechecked_dead = true;
                        current = self.read_live_lock_holder_until(deadline).await?;
                        continue;
                    }
                    rechecked_dead = false;
                    let discovery = self.read_discovery_until(deadline).await?;
                    let pipe_name = self.read_pipe_name_until(deadline).await?;
                    on_after_metadata();
                    let holder_pipe = std::path::Path::new(&holder.pipe);
                    let metadata_matches = discovery
                        .is_some_and(|d| d.pid == holder.pid && d.socket == holder_pipe)
                        && pipe_name.as_deref() == Some(holder_pipe);
                    let fresh = self.read_live_lock_holder_until(deadline).await?;
                    match fresh {
                        LiveLockHolder::Bound(ref same)
                            if *same == holder && verify_live_holder_process(same) =>
                        {
                            return Ok(if metadata_matches {
                                WindowsStartupState::Ready { pid: holder.pid }
                            } else {
                                WindowsStartupState::Starting {
                                    pid: Some(holder.pid),
                                }
                            });
                        }
                        other => current = other,
                    }
                }
            }
        }
    }

    #[cfg(windows)]
    pub(crate) async fn starting_marker_matches_holder_until(
        &self,
        holder: &fleet_core::win_ipc_acl::LockHolder,
        deadline: tokio::time::Instant,
    ) -> Result<bool> {
        self.starting_marker_matches_holder_with(
            holder,
            deadline,
            read_starting_marker_bytes_checked,
        )
        .await
    }

    #[cfg(windows)]
    pub(crate) async fn starting_marker_matches_holder_with(
        &self,
        holder: &fleet_core::win_ipc_acl::LockHolder,
        deadline: tokio::time::Instant,
        read_op: impl Fn(&Path, &dyn Fn() -> bool) -> io::Result<Vec<u8>> + Send + Sync + 'static,
    ) -> Result<bool> {
        let path = self.run_dir.join("starting.json");
        let holder = holder.clone();
        match run_runtime_op_with(&path, deadline, move |p, a| {
            let buf = read_op(p, a)?;
            a().then_some(()).ok_or_else(runtime_read_timeout)?;
            let matched = Self::parse_starting_marker(&buf) == Some(holder.pid)
                && verify_live_holder_process(&holder);
            a().then_some(()).ok_or_else(runtime_read_timeout)?;
            Ok(matched)
        })
        .await
        {
            Ok(matched) => Ok(matched),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::InvalidData
                ) =>
            {
                Ok(false)
            }
            Err(e) if is_contention_or_timeout(&e) => Err(ClientError::Timeout {
                method: "connect",
                after: std::time::Duration::ZERO,
            }),
            Err(e) => Err(ClientError::io("read starting marker", e)),
        }
    }

    #[cfg(windows)]
    fn parse_starting_marker(buf: &[u8]) -> Option<u32> {
        #[derive(Deserialize)]
        struct Starting {
            pid: u32,
            state: String,
        }
        if buf.len() > 4096 {
            return None;
        }
        serde_json::from_slice::<Starting>(buf)
            .ok()
            .filter(|s| s.state == "starting")
            .map(|s| s.pid)
    }

    #[cfg(windows)]
    pub(crate) fn read_starting_marker(path: &Path) -> Option<u32> {
        let file = fleet_core::win_ipc_acl::open_private_read(path).ok()?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() || meta.len() > 4096 {
            return None;
        }
        let mut buf = Vec::new();
        file.take(4097).read_to_end(&mut buf).ok()?;
        Self::parse_starting_marker(&buf)
    }

    /// Best-effort PID of a daemon in startup, including backup/migration.
    #[cfg(not(any(unix, windows)))]
    pub fn starting_pid(&self) -> Option<u32> {
        None
    }

    /// Reads the discovery descriptor; `None` when the file does not exist.
    pub(crate) fn read_discovery(&self) -> Result<Option<Discovery>> {
        #[cfg(windows)]
        let res = read_file_checked(&self.discovery, &|| true);
        #[cfg(not(windows))]
        let res = std::fs::read(&self.discovery);
        self.decode_discovery(res)
    }

    fn decode_discovery(&self, res: io::Result<Vec<u8>>) -> Result<Option<Discovery>> {
        match res {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|e| {
                ClientError::Protocol(format!(
                    "bad discovery file {}: {e}",
                    self.discovery.display()
                ))
            }),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(ClientError::io(
                format!("read {}", self.discovery.display()),
                e,
            )),
        }
    }

    /// Reads the auth token (the file's text, trimmed, as raw bytes — the
    /// HMAC key); `None` when the file does not exist.
    #[cfg(not(windows))]
    pub(crate) fn read_token(&self) -> Result<Option<Vec<u8>>> {
        self.decode_token(std::fs::read(&self.token))
    }

    fn decode_token(&self, res: io::Result<Vec<u8>>) -> Result<Option<Vec<u8>>> {
        match res {
            Ok(bytes) => Ok(Some(bytes.trim_ascii().to_vec())),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(ClientError::io(format!("read {}", self.token.display()), e)),
        }
    }

    #[cfg(windows)]
    pub(crate) async fn read_discovery_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<Discovery>> {
        match read_runtime_file_until(&self.discovery, deadline).await {
            Err(e) if e.kind() == io::ErrorKind::TimedOut => Err(ClientError::Timeout {
                method: "connect",
                after: std::time::Duration::ZERO,
            }),
            res => self.decode_discovery(res),
        }
    }

    #[cfg(windows)]
    pub(crate) async fn read_token_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<Vec<u8>>> {
        match read_runtime_file_until(&self.token, deadline).await {
            Err(e) if e.kind() == io::ErrorKind::TimedOut => Err(ClientError::Timeout {
                method: "connect",
                after: std::time::Duration::ZERO,
            }),
            res => self.decode_token(res),
        }
    }

    #[cfg(windows)]
    pub(crate) async fn read_pipe_name_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<PathBuf>> {
        let path = self.run_dir.join("pipe-name");
        match read_runtime_file_until(&path, deadline).await {
            Err(e) if e.kind() == io::ErrorKind::TimedOut => Err(ClientError::Timeout {
                method: "connect",
                after: std::time::Duration::ZERO,
            }),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(ClientError::io("read run/pipe-name", e)),
            Ok(bytes) => {
                let text = std::str::from_utf8(&bytes).map_err(|_| {
                    ClientError::ServerIdentity("invalid persisted named pipe path".into())
                })?;
                let pipe = PathBuf::from(text);
                crate::client::validate_local_pipe_path(&pipe).map_err(|_| {
                    ClientError::ServerIdentity("invalid persisted named pipe path".into())
                })?;
                Ok(Some(pipe))
            }
        }
    }

    #[cfg(windows)]
    async fn read_live_lock_holder_once_with(
        &self,
        deadline: tokio::time::Instant,
        read_op: LiveLockReadOp,
    ) -> Result<LiveLockHolder> {
        let path = self.run_dir.join("fleetd.lock");
        match run_runtime_op_with(&path, deadline, move |p, a| read_op(p, a)).await {
            Err(e) if is_contention_or_timeout(&e) => Err(ClientError::Timeout {
                method: "connect",
                after: std::time::Duration::ZERO,
            }),
            Err(e) => Err(ClientError::io("read daemon lock", e)),
            Ok(holder) => Ok(holder),
        }
    }

    #[cfg(windows)]
    pub(crate) async fn read_live_lock_holder_until_with(
        &self,
        deadline: tokio::time::Instant,
        read_op: impl Fn(&Path, &dyn Fn() -> bool) -> io::Result<LiveLockHolder> + Send + Sync + 'static,
    ) -> Result<LiveLockHolder> {
        self.read_live_lock_holder_until_inner(
            deadline,
            Self::UNSUPPORTED_CONFIRM_BUDGET,
            Self::UNSUPPORTED_CONFIRM_POLL,
            std::sync::Arc::new(read_op),
            || {},
        )
        .await
    }

    #[cfg(windows)]
    pub(crate) async fn read_live_lock_holder_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<LiveLockHolder> {
        self.read_live_lock_holder_until_with(deadline, |p, a| read_live_lock_holder_checked(p, a))
            .await
    }

    #[cfg(all(test, windows))]
    pub(crate) async fn read_live_lock_holder_until_on_unsupported(
        &self,
        deadline: tokio::time::Instant,
        on_unsupported: impl FnMut(),
    ) -> Result<LiveLockHolder> {
        self.read_live_lock_holder_until_inner(
            deadline,
            Self::UNSUPPORTED_CONFIRM_BUDGET,
            Self::UNSUPPORTED_CONFIRM_POLL,
            std::sync::Arc::new(|p, a| read_live_lock_holder_checked(p, a)),
            on_unsupported,
        )
        .await
    }

    #[cfg(all(test, windows))]
    pub(crate) async fn read_live_lock_holder_until_with_budget(
        &self,
        deadline: tokio::time::Instant,
        confirm_budget: std::time::Duration,
        poll_interval: std::time::Duration,
        read_op: impl Fn(&Path, &dyn Fn() -> bool) -> io::Result<LiveLockHolder> + Send + Sync + 'static,
    ) -> Result<LiveLockHolder> {
        self.read_live_lock_holder_until_inner(
            deadline,
            confirm_budget,
            poll_interval,
            std::sync::Arc::new(read_op),
            || {},
        )
        .await
    }

    #[cfg(windows)]
    const UNSUPPORTED_CONFIRM_BUDGET: std::time::Duration = std::time::Duration::from_millis(50);

    #[cfg(windows)]
    const UNSUPPORTED_CONFIRM_POLL: std::time::Duration = std::time::Duration::from_millis(10);

    #[cfg(windows)]
    async fn read_live_lock_holder_until_inner(
        &self,
        deadline: tokio::time::Instant,
        confirm_budget: std::time::Duration,
        poll_interval: std::time::Duration,
        read_op: LiveLockReadOp,
        mut on_unsupported: impl FnMut(),
    ) -> Result<LiveLockHolder> {
        loop {
            match self
                .read_live_lock_holder_once_with(deadline, std::sync::Arc::clone(&read_op))
                .await?
            {
                LiveLockHolder::UnsupportedFormat => {
                    on_unsupported();
                    match self
                        .confirm_unsupported_lock_holder(
                            deadline,
                            confirm_budget,
                            poll_interval,
                            std::sync::Arc::clone(&read_op),
                        )
                        .await?
                    {
                        ConfirmProbe::Resolved(holder) => return Ok(holder),
                        ConfirmProbe::Inconclusive => {
                            if tokio::time::Instant::now() >= deadline {
                                return Err(ClientError::Timeout {
                                    method: "connect",
                                    after: std::time::Duration::ZERO,
                                });
                            }
                        }
                    }
                }
                other => return Ok(other),
            }
        }
    }

    #[cfg(windows)]
    async fn confirm_unsupported_lock_holder(
        &self,
        deadline: tokio::time::Instant,
        confirm_budget: std::time::Duration,
        poll_interval: std::time::Duration,
        read_op: LiveLockReadOp,
    ) -> Result<ConfirmProbe> {
        let confirm_dl = (tokio::time::Instant::now() + confirm_budget).min(deadline);
        let mut confirmed = false;
        let finish_probe = |confirmed: bool, now: tokio::time::Instant| {
            if now >= deadline {
                return Err(ClientError::Timeout {
                    method: "connect",
                    after: std::time::Duration::ZERO,
                });
            }
            Ok(if confirmed {
                ConfirmProbe::Resolved(LiveLockHolder::UnsupportedFormat)
            } else {
                ConfirmProbe::Inconclusive
            })
        };
        loop {
            let now = tokio::time::Instant::now();
            if now >= confirm_dl {
                return finish_probe(confirmed, now);
            }
            tokio::time::sleep_until((now + poll_interval).min(confirm_dl)).await;
            let after_sleep = tokio::time::Instant::now();
            if after_sleep >= confirm_dl {
                return finish_probe(confirmed, after_sleep);
            }
            match self
                .read_live_lock_holder_once_with(confirm_dl, std::sync::Arc::clone(&read_op))
                .await
            {
                Ok(LiveLockHolder::UnsupportedFormat) => confirmed = true,
                Ok(other) => return Ok(ConfirmProbe::Resolved(other)),
                Err(ClientError::Timeout { .. }) => {
                    return finish_probe(confirmed, tokio::time::Instant::now());
                }
                Err(err) => return Err(err),
            }
        }
    }
}

#[cfg(windows)]
enum ConfirmProbe {
    Resolved(LiveLockHolder),
    Inconclusive,
}

/// Verified Windows daemon process identity bound to a live lock holder or
/// authenticated named-pipe connection.
#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowsDaemonIdentity {
    /// Daemon process identifier.
    pub pid: u32,
    /// OS process creation timestamp (`FILETIME` ticks).
    pub creation_time: u64,
    /// Daemon instance nonce from the instance lock and handshake challenge.
    pub instance_id: [u8; 32],
}

/// Live Windows daemon lock classification used by non-spawning CLI commands.
#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowsStartupState {
    /// No daemon holds `run/fleetd.lock`.
    NotRunning,
    /// A daemon holds `run/fleetd.lock` and has not published matching current
    /// discovery; `pid` is populated only from a verified live `Bound` lock
    /// holder.
    Starting {
        /// Verified PID of the live lock holder, when bound.
        pid: Option<u32>,
    },
    /// A verified live `Bound` lock holder has already published matching
    /// current discovery (`run/daemon.json` and `run/pipe-name` match its PID
    /// and pipe).
    Ready {
        /// Verified PID of the live lock holder.
        pid: u32,
    },
}

#[cfg(windows)]
type LiveLockReadOp =
    std::sync::Arc<dyn Fn(&Path, &dyn Fn() -> bool) -> io::Result<LiveLockHolder> + Send + Sync>;

#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LiveLockHolder {
    Unlocked,
    Starting,
    Bound(fleet_core::win_ipc_acl::LockHolder),
    Unbound,
    UnsupportedFormat,
}

#[cfg(windows)]
pub(crate) fn unbound_lock_identity_error() -> ClientError {
    ClientError::ServerIdentity("daemon instance lock is unbound".into())
}

#[cfg(windows)]
pub(crate) fn unsupported_lock_format_error() -> ClientError {
    ClientError::ServerIdentity(
        "running fleetd uses an unsupported lock format without holder identity; \
         stop it with that fleet binary or end the running fleetd process before starting again"
            .into(),
    )
}

#[cfg(windows)]
fn probe_range_locked(
    file: &std::fs::File,
    offset: u64,
    len: u64,
    active: &dyn Fn() -> bool,
) -> io::Result<bool> {
    use fleet_core::win_ipc_acl::{try_lock_range, unlock_range};
    active().then_some(()).ok_or_else(runtime_read_timeout)?;
    if try_lock_range(file, offset, len, false)? {
        let _ = unlock_range(file, offset, len);
        Ok(false)
    } else {
        Ok(true)
    }
}

#[cfg(windows)]
pub(crate) fn read_live_lock_holder_checked(
    p: &Path,
    active: &dyn Fn() -> bool,
) -> io::Result<LiveLockHolder> {
    read_live_lock_holder_with_hook(p, active, || {})
}

#[cfg(windows)]
fn verify_live_holder_process(holder: &fleet_core::win_ipc_acl::LockHolder) -> bool {
    use fleet_core::win_ipc_acl as acl;
    use std::os::windows::io::AsHandle as _;
    let Ok(proc_h) = acl::verify_process_same_user_access(holder.pid, 0x0010_0000) else {
        return false;
    };
    if !acl::is_process_handle_alive(proc_h.as_handle()) {
        return false;
    }
    acl::process_creation_time(proc_h.as_handle()).is_ok_and(|ct| ct == holder.creation_time)
}

#[cfg(windows)]
pub(crate) fn read_live_lock_holder_with_hook(
    p: &Path,
    active: &dyn Fn() -> bool,
    after_read: impl FnOnce(),
) -> io::Result<LiveLockHolder> {
    read_live_lock_holder_with_reader(
        p,
        active,
        fleet_core::win_ipc_acl::read_lock_holder_bytes_checked,
        after_read,
    )
}

#[cfg(windows)]
pub(crate) fn read_live_lock_holder_with_reader(
    p: &Path,
    active: &dyn Fn() -> bool,
    read_bytes: impl FnOnce(&std::fs::File, &dyn Fn() -> bool) -> io::Result<Option<Vec<u8>>>,
    after_read: impl FnOnce(),
) -> io::Result<LiveLockHolder> {
    use fleet_core::win_ipc_acl::{
        FULL_LOCK_PROBE_LEN, FULL_LOCK_PROBE_OFFSET, INSTANCE_MARKER_LEN, INSTANCE_MARKER_OFFSET,
        LOCK_HOLDER_LEN, LOCK_HOLDER_OFFSET, LOCK_MARKER_LEN, LOCK_MARKER_OFFSET, LockHolder,
        is_private_file_write_exclusive_checked, open_private_read_no_retry_checked,
        try_lock_range, unlock_range,
    };
    struct SharedLockGuard<'a>(&'a std::fs::File, u64, u64);
    impl Drop for SharedLockGuard<'_> {
        fn drop(&mut self) {
            let _ = unlock_range(self.0, self.1, self.2);
        }
    }
    enum Snapshot {
        Done(LiveLockHolder),
        ProbeWriteExclusive,
    }
    let check_markers = |file: &std::fs::File| -> io::Result<Option<Snapshot>> {
        let owned = probe_range_locked(file, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, active)?;
        let ready = probe_range_locked(file, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, active)?;
        match (owned, ready) {
            (true, true) => Ok(None),
            (false, true) => Ok(Some(Snapshot::Done(LiveLockHolder::Unbound))),
            (true, false) => Ok(Some(Snapshot::Done(LiveLockHolder::Starting))),
            (false, false) => Ok(Some(Snapshot::ProbeWriteExclusive)),
        }
    };

    let file = match open_private_read_no_retry_checked(p, active) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(LiveLockHolder::Unlocked),
        Err(e) => return Err(e),
    };
    let snap = {
        active().then_some(()).ok_or_else(runtime_read_timeout)?;
        let _shared = if try_lock_range(&file, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false)? {
            SharedLockGuard(&file, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN)
        } else {
            if probe_range_locked(&file, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN, active)? {
                return Ok(LiveLockHolder::UnsupportedFormat);
            }
            if probe_range_locked(&file, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, active)? {
                return Ok(LiveLockHolder::Starting);
            }
            active().then_some(()).ok_or_else(runtime_read_timeout)?;
            if try_lock_range(&file, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false)? {
                SharedLockGuard(&file, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN)
            } else if probe_range_locked(
                &file,
                INSTANCE_MARKER_OFFSET,
                INSTANCE_MARKER_LEN,
                active,
            )? {
                return Ok(LiveLockHolder::Starting);
            } else {
                return Ok(LiveLockHolder::UnsupportedFormat);
            }
        };
        if let Some(snap) = check_markers(&file)? {
            snap
        } else {
            let parsed = read_bytes(&file, active)?
                .as_deref()
                .and_then(LockHolder::parse);
            after_read();
            if let Some(snap) = check_markers(&file)? {
                snap
            } else {
                Snapshot::Done(parsed.map_or(LiveLockHolder::Unbound, LiveLockHolder::Bound))
            }
        }
    };
    drop(file);
    match snap {
        Snapshot::Done(state) => Ok(state),
        Snapshot::ProbeWriteExclusive => {
            if is_private_file_write_exclusive_checked(p, Some(active))? {
                Ok(LiveLockHolder::Starting)
            } else {
                Ok(LiveLockHolder::Unlocked)
            }
        }
    }
}

#[cfg(windows)]
const MAX_RUNTIME_FILE_BYTES: u64 = 64 * 1024;
#[cfg(windows)]
pub(crate) const MAX_STARTING_MARKER_BYTES: u64 = 4096;

#[cfg(windows)]
fn is_contention_or_timeout(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    ) || matches!(err.raw_os_error(), Some(32 | 33))
}

#[cfg(windows)]
fn runtime_read_timeout() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "runtime file read timed out")
}

#[cfg(windows)]
pub(crate) fn read_file_checked(p: &Path, active: &dyn Fn() -> bool) -> io::Result<Vec<u8>> {
    read_file_checked_limit(p, MAX_RUNTIME_FILE_BYTES, active)
}

#[cfg(windows)]
pub(crate) fn read_starting_marker_bytes_checked(
    p: &Path,
    active: &dyn Fn() -> bool,
) -> io::Result<Vec<u8>> {
    read_file_checked_limit(p, MAX_STARTING_MARKER_BYTES, active)
}

#[cfg(windows)]
fn read_file_checked_limit(p: &Path, limit: u64, active: &dyn Fn() -> bool) -> io::Result<Vec<u8>> {
    let mut f = fleet_core::win_ipc_acl::open_private_read_no_retry_checked(p, active)?;
    active().then_some(()).ok_or_else(runtime_read_timeout)?;
    read_bounded_limit(f.metadata()?.len(), limit, &mut f, active)
}

#[cfg(all(windows, test))]
pub(crate) fn read_bounded(
    len: u64,
    f: &mut impl io::Read,
    active: &dyn Fn() -> bool,
) -> io::Result<Vec<u8>> {
    read_bounded_limit(len, MAX_RUNTIME_FILE_BYTES, f, active)
}

#[cfg(windows)]
pub(crate) fn read_bounded_limit(
    len: u64,
    limit: u64,
    f: &mut impl io::Read,
    active: &dyn Fn() -> bool,
) -> io::Result<Vec<u8>> {
    let check = || active().then_some(()).ok_or_else(runtime_read_timeout);
    let too_big = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "runtime file exceeds size limit",
        )
    };
    if len > limit {
        return Err(too_big());
    }
    let cap = usize::try_from(len).unwrap_or(0);
    let (mut buf, mut chunk) = (Vec::with_capacity(cap), [0u8; 8192]);
    loop {
        check()?;
        let rem = limit
            .saturating_add(1)
            .saturating_sub(u64::try_from(buf.len()).unwrap_or(u64::MAX));
        let take = usize::try_from(rem).unwrap_or(chunk.len()).min(chunk.len());
        match f.read(&mut chunk[..take])? {
            0 => return Ok(buf),
            n => {
                if u64::try_from(buf.len().saturating_add(n)).unwrap_or(u64::MAX) > limit {
                    return Err(too_big());
                }
                buf.extend_from_slice(&chunk[..n]);
            }
        }
    }
}
#[cfg(windows)]
fn run_worker_op<T>(
    dl: std::time::Instant,
    st: &std::sync::atomic::AtomicU8,
    op: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T>,
) -> Option<io::Result<T>> {
    use std::sync::atomic::Ordering::{AcqRel, Acquire, Release};
    st.compare_exchange(0, 1, AcqRel, Acquire).ok()?;
    let active = || st.load(Acquire) == 1 && std::time::Instant::now() < dl;
    let res = active().then(|| op(&active));
    st.store(2, Release);
    res
}
#[cfg(windows)]
async fn read_runtime_file_until(p: &Path, dl: tokio::time::Instant) -> io::Result<Vec<u8>> {
    read_runtime_file_with(p, dl, |p, a| read_file_checked(p, a)).await
}
#[cfg(windows)]
pub(crate) async fn read_runtime_file_with(
    path: &Path,
    deadline: tokio::time::Instant,
    read_op: impl Fn(&Path, &dyn Fn() -> bool) -> io::Result<Vec<u8>> + Send + Sync + 'static,
) -> io::Result<Vec<u8>> {
    run_runtime_op_with(path, deadline, read_op).await
}
#[cfg(windows)]
async fn run_runtime_op_with<T: Send + 'static>(
    path: &Path,
    deadline: tokio::time::Instant,
    read_op: impl Fn(&Path, &dyn Fn() -> bool) -> io::Result<T> + Send + Sync + 'static,
) -> io::Result<T> {
    use std::os::windows::io::AsRawHandle as _;
    use std::sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    };
    use tokio::time::Instant;
    use windows_sys::Win32::System::IO::CancelSynchronousIo;
    const ERROR_SHARING_VIOLATION: i32 = 32;
    struct CancelGuard(Arc<AtomicU8>, Option<std::thread::JoinHandle<()>>);
    impl Drop for CancelGuard {
        fn drop(&mut self) {
            if self.0.swap(3, Ordering::AcqRel) == 1
                && let Some(handle) = self.1.take()
            {
                for _ in 0..64 {
                    // SAFETY: Each worker is a dedicated single-operation thread; `JoinHandle`
                    // keeps the OS thread handle valid until `CancelSynchronousIo` returns.
                    if unsafe { CancelSynchronousIo(handle.as_raw_handle().cast()) } != 0
                        || io::Error::last_os_error().raw_os_error() != Some(1168)
                        || self.0.load(Ordering::Acquire) == 2
                    {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
        }
    }
    let read_op = Arc::new(read_op);
    let mut delay = std::time::Duration::from_millis(2);
    let mut last_sharing: Option<io::Error> = None;
    let expired = |last: &mut Option<io::Error>| last.take().unwrap_or_else(runtime_read_timeout);
    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err(expired(&mut last_sharing));
        }
        let std_dl = std::time::Instant::now() + deadline.saturating_duration_since(Instant::now());
        let (owned, state) = (path.to_path_buf(), Arc::new(AtomicU8::new(0)));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (st, op) = (Arc::clone(&state), Arc::clone(&read_op));
        let handle = std::thread::spawn(move || {
            let _ = run_worker_op(std_dl, &st, |a| op(&owned, a)).map(|r| tx.send(r));
        });
        let mut guard = CancelGuard(state, Some(handle));
        let Ok(Ok(res)) = tokio::time::timeout_at(deadline, rx).await else {
            return Err(expired(&mut last_sharing));
        };
        let _ = guard.1.take();
        match res {
            Err(e) if e.raw_os_error() == Some(ERROR_SHARING_VIOLATION) => {
                last_sharing = Some(e);
                tokio::time::sleep_until((tokio::time::Instant::now() + delay).min(deadline)).await;
                if tokio::time::Instant::now() >= deadline {
                    return Err(expired(&mut last_sharing));
                }
                delay = (delay * 2).min(std::time::Duration::from_millis(25));
            }
            _ if Instant::now() >= deadline => return Err(expired(&mut last_sharing)),
            other => return other,
        }
    }
}

/// Contents of the discovery file (`run/daemon.json`), as `fleetd` writes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Discovery {
    /// Daemon process id.
    pub pid: u32,
    /// When the daemon started.
    pub started_at: Timestamp,
    /// Daemon build version.
    pub version: CompactString,
    /// Protocol versions the daemon speaks.
    pub protocol: ProtocolRange,
    /// Socket to connect to.
    pub socket: PathBuf,
    /// The daemon's HTTP MCP endpoint, when it serves one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_http: Option<fleet_protocol::McpHttpInfo>,
}

impl Discovery {
    /// Reads the discovery file for `paths`, if a daemon published one.
    pub fn read(paths: &Paths) -> Result<Option<Self>> {
        paths.read_discovery()
    }
}
