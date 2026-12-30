//! Client-facing server: listener, handshake/auth, connections, subscriptions.
//!
//! The server owns the daemon's presence on disk (`$FLEET_HOME/run`):
//!
//! | file | mode | content |
//! |---|---|---|
//! | `fleetd.sock` | 0600 | the listening Unix socket |
//! | `token` | 0600 | 64 hex chars, fresh per daemon run |
//! | `daemon.json` | 0600 | [`Discovery`] descriptor |
//! | `fleetd.lock` | 0600 | advisory single-instance lock |
//! | `starting.json` | 0600 | PID and starting state, removed when ready |
//!
//! and the run directory itself is forced to 0700. **Authentication key:** a
//! client proves it can read the token file by answering the challenge with
//! `HMAC-SHA256(key, nonce)` where `key` is the token file's text, trimmed of
//! whitespace, used as raw bytes (the 64 ASCII hex characters; it is *not*
//! hex-decoded first). Peers must also run as the daemon's uid.
//!
//! # Lifecycle
//!
//! [`Server::bind`] takes the single-instance lock, refuses to start when a
//! live daemon answers on the socket ([`ServerError::AlreadyRunning`]),
//! replaces a stale socket, and publishes the token and discovery file.
//! [`Server::run`] accepts until a `Shutdown` request, [`Server::stop_token`]
//! or the kernel's own shutdown token fires. It then stops accepting and
//! awaits the pre-shutdown hook. Connections send `Goodbye{Shutdown}`.
//! The server shuts the kernel down and waits for in-flight requests within
//! a time limit. It removes the socket and discovery file.
//! The files are also removed if the `run` future is dropped.
//!
//! # Connection model
//!
//! The `conn` submodule documents tasks and backpressure, `sub` subscription
//! forwarding, and `writer` the outbound path. In short: bounded everything — a
//! bounded outbound queue per connection, bounded in-flight requests (per
//! connection **and** daemon-wide), bounded subscriptions and subscription
//! filters, write timeouts for peers that stop reading, and an idle timeout
//! (the 60 s client lease).
//!
//! # Deadlines
//!
//! `RequestMeta::deadline_ms` bounds how long the *client* waits: when it
//! elapses the client gets `Timeout`, but the request is not cancelled
//! mid-flight, so **a `Timeout` means "may have been applied"**. Mutations
//! that must not be repeated carry an idempotency key. Waiting that is only on
//! the client's behalf (session admission) uses a smaller budget than the
//! deadline and is abandoned when the connection goes away.
//!
//! # Idle exit
//!
//! With `idle_exit_after` configured, `run` returns (after the normal
//! graceful shutdown) once there have been no connections, no in-flight
//! requests and no live or starting sessions for that long.

#[cfg(any(unix, windows))]
mod conn;
#[cfg(all(unix, feature = "test-support"))]
#[doc(hidden)]
pub use conn::github_session_read_fixture;
#[cfg(all(test, unix))]
pub(crate) use conn::queued_run_tool_response_for_test;
#[cfg(any(unix, windows))]
mod files;
#[cfg(any(unix, windows))]
mod handshake;
#[cfg(any(unix, windows))]
const EXTENSION_SOCKET: bool = false;
#[cfg(any(unix, windows))]
mod idle;
#[cfg(any(unix, windows))]
mod peer;
#[cfg(unix)]
pub(crate) use peer::ListPeer;
#[cfg(all(
    test,
    feature = "ext-host",
    any(target_os = "linux", target_os = "macos")
))]
pub(crate) fn test_peer(root: crate::ctx::ProcessIdentity) -> ListPeer {
    ListPeer(root, u32::MAX - 1)
}
#[cfg(all(
    test,
    feature = "ext-host",
    any(target_os = "linux", target_os = "macos")
))]
tokio::task_local! {
    static EXTENSION_TEST_PID: Option<u32>;
}

#[cfg(all(
    test,
    feature = "ext-host",
    any(target_os = "linux", target_os = "macos")
))]
impl Server {
    pub(crate) async fn wait_for_request_slot(&self) {
        assert!(self.inner.shared.request_slots.acquire().await.is_ok());
    }

    pub(crate) fn extension_test_stream(&self, pid: Option<u32>) -> std::io::Result<Stream> {
        let (client, server) = Stream::pair()?;
        let shared = Arc::clone(&self.inner.shared);
        let guard = ConnGuard::new(&shared.metrics);
        let id = shared
            .next_conn
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tokio::spawn(EXTENSION_TEST_PID.scope(pid, conn::serve(shared, server, id, guard)));
        Ok(client)
    }
}
#[cfg(any(unix, windows))]
mod sub;
#[cfg(windows)]
pub(crate) mod win_pipe;
#[cfg(any(unix, windows))]
mod writer;

#[cfg(any(unix, windows))]
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(any(unix, windows))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::Timestamp;
#[cfg(unix)]
use fleet_core::file_lock::FileLock;
use fleet_protocol::ProtocolRange;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
#[cfg(any(unix, windows))]
use tokio_util::task::TaskTracker;

use crate::kernel::Kernel;

#[cfg(any(unix, windows))]
use crate::server::files::FilesGuard;
#[cfg(unix)]
use tokio::net::UnixListener;

#[cfg(unix)]
pub(super) type Stream = tokio::net::UnixStream;
#[cfg(unix)]
pub(super) type StreamReadHalf = tokio::net::unix::OwnedReadHalf;
#[cfg(unix)]
pub(super) type StreamWriteHalf = tokio::net::unix::OwnedWriteHalf;

#[cfg(windows)]
pub(super) type Stream = tokio::net::windows::named_pipe::NamedPipeServer;
#[cfg(windows)]
pub(super) type StreamReadHalf = tokio::io::ReadHalf<Stream>;
#[cfg(windows)]
pub(super) type StreamWriteHalf = tokio::io::WriteHalf<Stream>;

/// Tunables for the server. [`Default`] is what `fleetd` uses.
#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// Max concurrent connections; further connects are closed immediately.
    pub max_connections: usize,
    /// Max in-flight service requests per connection (excess requests get
    /// `ResourceExhausted`).
    pub max_in_flight: usize,
    /// Max in-flight service requests across all connections. Requests
    /// outlive their connection (a disconnect does not abort a mutation) and
    /// a request whose deadline passed keeps running, so the per-connection
    /// limit alone does not bound the daemon.
    pub max_requests: usize,
    /// Max live subscriptions per connection.
    pub max_subscriptions: usize,
    /// Max live subscriptions per connection for the MCP bridges
    /// ([`ClientKind::McpStdio`](fleet_protocol::ClientKind::McpStdio) /
    /// [`McpHttp`](fleet_protocol::ClientKind::McpHttp)): one bridge connection
    /// serves many agents' waiting tools, each holding a subscription. Never
    /// lower than `max_subscriptions`.
    pub max_subscriptions_mcp: usize,
    /// Capacity of each connection's outbound queue (messages).
    pub outbound_queue: usize,
    /// Deadline for `Hello` -> `Welcome`.
    pub handshake_timeout: Duration,
    /// A connection that sends no frame for this long is dropped with
    /// `LeaseExpired` (clients renew every 15 s; TTL 60 s).
    pub idle_timeout: Duration,
    /// A socket write that makes no progress for this long disconnects the
    /// peer.
    pub write_timeout: Duration,
    /// Minimum spacing between delta batches on one subscription (~60 Hz).
    pub delta_interval: Duration,
    /// How long shutdown waits for each drain stage: the pre-shutdown hook,
    /// connections and in-flight requests.
    pub shutdown_grace: Duration,
}

const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const CHILDREN_FLUSH: Duration = Duration::from_millis(500);
#[cfg(windows)]
const CLOSE_HANDOFF_LIMIT: Duration = Duration::from_millis(500);
#[cfg(windows)]
const WIN_CLOSE_LIMIT: Duration = CLOSE_HANDOFF_LIMIT.saturating_add(win_pipe::CLOSE_WAIT_LIMIT);
#[cfg(not(windows))]
const WIN_CLOSE_LIMIT: Duration = Duration::ZERO;

/// The sum of the fixed limits of a server's stop: the hook, the connections
/// and the requests, the sessions, the queued texts, the scheduled sends, the list of children.
pub const STOP_LIMIT: Duration = SHUTDOWN_GRACE
    .saturating_mul(3)
    .saturating_add(crate::sessions::SHUTDOWN_LIMIT)
    .saturating_add(crate::broker::UNSENT_LIMIT)
    .saturating_add(crate::scheduled::DRAIN_WAIT)
    .saturating_add(CHILDREN_FLUSH)
    .saturating_add(WIN_CLOSE_LIMIT);

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            max_connections: 256,
            max_in_flight: 64,
            max_requests: 1024,
            max_subscriptions: 64,
            max_subscriptions_mcp: 256,
            outbound_queue: 256,
            handshake_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(60),
            write_timeout: Duration::from_secs(15),
            delta_interval: Duration::from_millis(16),
            shutdown_grace: SHUTDOWN_GRACE,
        }
    }
}

/// Errors from binding or running the server.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// Another daemon already serves this data root.
    #[cfg_attr(
        not(windows),
        error("another fleetd is already running (socket {})", socket.display())
    )]
    #[cfg_attr(windows, error("another fleetd is already running"))]
    AlreadyRunning {
        /// The live socket.
        socket: PathBuf,
    },
    /// A filesystem or socket operation failed.
    #[error("{context} {}: {source}", path.display())]
    Io {
        /// What was being done.
        context: &'static str,
        /// The path involved.
        path: PathBuf,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
    /// This platform has no transport yet.
    #[error("the fleetd server is not implemented for this platform")]
    Unsupported,
}

#[cfg(any(unix, windows))]
impl ServerError {
    pub(crate) fn io(context: &'static str, path: &Path, source: std::io::Error) -> Self {
        Self::Io {
            context,
            path: path.to_owned(),
            source,
        }
    }
}

/// Result alias for the server.
pub type Result<T, E = ServerError> = std::result::Result<T, E>;

/// Contents of the discovery file (`run/daemon.json`).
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
    /// The HTTP MCP endpoint, when `[daemon.mcp_http]` is enabled. Additive:
    /// absent from older daemons. The bearer token is in `run/mcp.token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_http: Option<fleet_protocol::McpHttpInfo>,
}

/// A fresh 256-bit secret as 64 lowercase hex characters (auth tokens).
#[cfg(any(unix, windows))]
#[must_use]
pub fn new_token() -> String {
    files::new_token()
}

/// A fresh 256-bit secret as 64 lowercase hex characters (auth tokens).
#[cfg(not(any(unix, windows)))]
#[must_use]
pub fn new_token() -> String {
    use rand::RngExt as _;
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut bytes = [0u8; 32];
    rand::rng().fill(&mut bytes);
    let mut out = String::with_capacity(64);
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    out
}

/// Writes `bytes` to `path` atomically with mode 0600 (a secret such as
/// `run/mcp.token`).
///
/// # Errors
///
/// The file could not be written.
#[cfg(any(unix, windows))]
pub fn write_private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    files::write_atomic(path, bytes, 0o600)
}

/// Writes `bytes` to `path` atomically as a private file.
///
/// # Errors
///
/// Always returns [`ServerError::Unsupported`] on non-Unix platforms.
#[cfg(not(any(unix, windows)))]
pub fn write_private_file(_path: &Path, _bytes: &[u8]) -> Result<()> {
    Err(ServerError::Unsupported)
}

/// Daemon-wide connection gauges and counters.
#[cfg(any(unix, windows))]
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    /// Open connections (including ones still handshaking).
    pub(crate) connections: AtomicU64,
    /// Live subscriptions.
    pub(crate) subscriptions: AtomicU64,
    /// Connections accepted since start.
    pub(crate) accepted: AtomicU64,
    /// Requests received since start.
    pub(crate) requests: AtomicU64,
}

/// State shared by every connection task.
#[cfg(any(unix, windows))]
pub(crate) struct Shared {
    pub(crate) kernel: Arc<Kernel>,
    pub(crate) opts: ServerOptions,
    /// HMAC key: the token text as raw bytes. Never logged.
    pub(crate) token: Box<[u8]>,
    /// Per-instance identifier bound into `Challenge.server_proof`.
    pub(crate) instance_id: fleet_protocol::Nonce,
    /// Cancelled to begin graceful shutdown.
    pub(crate) stop: CancellationToken,
    /// Connection and subscription-forwarder tasks.
    pub(crate) conns: TaskTracker,
    /// Service request tasks (outlive their connection on purpose).
    pub(crate) requests: TaskTracker,
    /// Daemon-wide in-flight request slots (`ServerOptions::max_requests`).
    pub(crate) request_slots: Arc<tokio::sync::Semaphore>,
    pub(crate) compaction_observers: Arc<tokio::sync::Semaphore>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) next_conn: AtomicU64,
    /// The Unix session the daemon is in, for the caller check (fixed for
    /// the process's life).
    pub(crate) sessions: peer::Sessions,
}

#[cfg(all(unix, feature = "test-support"))]
pub fn held_input_test_socket(
    kernel: Arc<Kernel>,
    proof_key: &[u8],
) -> std::io::Result<tokio::net::UnixStream> {
    let (client, server) = tokio::net::UnixStream::pair()?;
    let opts = ServerOptions::default();
    let slots = opts.max_requests;
    let shared = Arc::new(Shared {
        kernel,
        opts,
        token: proof_key.into(),
        instance_id: fleet_protocol::Nonce([0; fleet_protocol::auth::AUTH_LEN]),
        stop: CancellationToken::new(),
        conns: TaskTracker::new(),
        requests: TaskTracker::new(),
        request_slots: Arc::new(tokio::sync::Semaphore::new(slots)),
        compaction_observers: Arc::new(tokio::sync::Semaphore::new(slots)),
        metrics: Arc::new(Metrics::default()),
        next_conn: AtomicU64::new(2),
        sessions: peer::Sessions {
            daemon: peer::daemon_session(std::process::id()),
            shared_before: Vec::new(),
            shared_unknown: false,
        },
    });
    let guard = ConnGuard::new(&shared.metrics);
    tokio::spawn(conn::serve(shared, server, 1, guard));
    Ok(client)
}

#[cfg(any(unix, windows))]
impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared")
            .field("opts", &self.opts)
            .field("metrics", &self.metrics)
            .finish_non_exhaustive()
    }
}

/// Keeps the connection gauge accurate for the lifetime of a connection.
#[cfg(any(unix, windows))]
#[derive(Debug)]
pub(crate) struct ConnGuard(Arc<Metrics>);

#[cfg(any(unix, windows))]
impl ConnGuard {
    fn new(metrics: &Arc<Metrics>) -> Self {
        metrics.connections.fetch_add(1, Ordering::Relaxed);
        metrics.accepted.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(metrics))
    }
}

#[cfg(any(unix, windows))]
impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.connections.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Proof that this process is the only `fleetd` for a data root: the
/// exclusive advisory lock on `run/fleetd.lock`, taken after checking that no
/// live daemon answers on the socket. Released on drop (or process exit).
///
/// [`Server::bind`] takes it implicitly. A binary that must do destructive
/// startup work first (sweeping the previous run's orphaned children) takes it
/// explicitly with [`InstanceLock::acquire`] so a second `fleetd` cannot sweep
/// a running daemon's children, then hands it to [`Server::bind_locked`].
#[derive(Debug)]
pub struct InstanceLock {
    /// The child list of this daemon: closed before the lock is given up.
    pub children: Option<fleet_proc::OrphanRegistry>,
    #[cfg(unix)]
    _file: FileLock,
    #[cfg(windows)]
    pipe_name_file: Option<std::fs::File>,
    #[cfg(windows)]
    file: Arc<std::fs::File>,
    #[cfg(windows)]
    run_dir: std::fs::File,
    #[cfg(windows)]
    home_id: fleet_core::win_fs::StableFileId,
    #[cfg(windows)]
    pipe: PathBuf,
    #[cfg(windows)]
    instance_id: fleet_protocol::Nonce,
    #[cfg(windows)]
    creation_time: u64,
    #[cfg(unix)]
    starting: Option<PathBuf>,
    #[cfg(windows)]
    starting: Option<fleet_core::win_fs::StableFileId>,
    #[cfg(windows)]
    pub(super) mcp_token_id: std::sync::OnceLock<fleet_core::win_fs::StableFileId>,
    #[cfg(windows)]
    swept_shared_session: bool,
    #[cfg(windows)]
    pending_startup: Option<Box<PendingStartup>>,
}

#[cfg(windows)]
type WinId = fleet_core::win_fs::StableFileId;
#[cfg(windows)]
#[derive(Debug, Clone, Copy)]
enum PendingStartup {
    Unrotated(Option<WinId>),
    Rotated(Option<WinId>, WinId),
}

/// Owned handle keeping the Windows instance lock alive across blocking startup sweeps.
#[cfg(windows)]
#[derive(Debug, Clone)]
pub(crate) struct VaultSweepGuard {
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "keeps instance lock handle alive")
    )]
    lock_file: Arc<std::fs::File>,
    home_id: fleet_core::win_fs::StableFileId,
}

#[cfg(windows)]
impl VaultSweepGuard {
    pub(crate) const fn home_id(&self) -> fleet_core::win_fs::StableFileId {
        self.home_id
    }

    #[cfg(test)]
    pub(crate) fn with_home_id(&self, home_id: fleet_core::win_fs::StableFileId) -> Self {
        Self {
            lock_file: Arc::clone(&self.lock_file),
            home_id,
        }
    }
}

#[cfg(windows)]
fn pin_run_dir_under(
    home_h: &std::fs::File,
    leaf: &std::ffi::OsStr,
    run_h: &std::fs::File,
    abs: &Path,
) -> Result<std::fs::File> {
    use fleet_core::win_fs as wfs;
    let e = |err| ServerError::io("pin run dir", abs, err);
    let sid = |f| wfs::file_identity(f).and_then(|i| i.stable_id()).map_err(e);
    let (a, s) = (wfs::DIR_READ_ACCESS, wfs::SHARE_NO_DELETE);
    let (oe, dk) = (
        wfs::ChildDisposition::OpenExisting,
        wfs::ChildKind::Directory,
    );
    let pin = wfs::open_child_no_follow(home_h, leaf, a, s, oe, dk).map_err(e)?;
    if sid(&pin)? != sid(run_h)? {
        let m = std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "run dir handle mismatch",
        );
        return Err(ServerError::io("validate run dir", abs, m));
    }
    crate::win_fs::verify_private_handle(&pin, true, true)
        .map_err(|err| ServerError::io("validate run dir", abs, err))?;
    Ok(pin)
}

#[cfg(windows)]
fn prepare_and_pin_home_and_run(
    abs_home: &Path,
    abs_run: &Path,
) -> Result<(fleet_core::win_fs::StableFileId, std::fs::File)> {
    use fleet_core::win_fs::{
        file_identity, open_dir_walk_pinned_no_follow, walk_existing_prefix_pinned_no_follow,
    };
    let bad = |msg: &'static str| {
        ServerError::io(
            "validate run dir",
            abs_run,
            std::io::Error::new(std::io::ErrorKind::PermissionDenied, msg),
        )
    };
    let Some(run_leaf) = abs_run.file_name() else {
        return Err(bad("run dir has no leaf"));
    };
    if !run_leaf
        .to_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("run"))
    {
        return Err(bad("run dir does not match home dir"));
    }
    let Some(run_parent) = abs_run.parent() else {
        return Err(bad("run dir has no parent"));
    };
    let (home_id, run_pin) = match (
        open_dir_walk_pinned_no_follow(abs_home),
        open_dir_walk_pinned_no_follow(run_parent),
    ) {
        (Ok(hp), Ok(rp)) => {
            let hid = file_identity(hp.dir())
                .and_then(|i| i.stable_id())
                .map_err(|e| ServerError::io("inspect home dir", abs_home, e))?;
            let rid = file_identity(rp.dir())
                .and_then(|i| i.stable_id())
                .map_err(|e| ServerError::io("inspect run parent", run_parent, e))?;
            if hid != rid {
                return Err(bad("run dir does not match home dir"));
            }
            let run_h =
                crate::win_fs::create_private_child_dir(hp.dir(), run_leaf).map_err(|e| {
                    ServerError::io(
                        "prepare run dir",
                        abs_run,
                        crate::win_fs::dir_sharing_err(abs_run, e),
                    )
                })?;
            (hid, pin_run_dir_under(hp.dir(), run_leaf, &run_h, abs_run)?)
        }
        (Err(he), Err(re))
            if he.kind() == std::io::ErrorKind::NotFound
                && re.kind() == std::io::ErrorKind::NotFound =>
        {
            let (mut hp, h_tail) = walk_existing_prefix_pinned_no_follow(abs_home)
                .map_err(|e| ServerError::io("walk home dir", abs_home, e))?;
            let (rp, r_tail) = walk_existing_prefix_pinned_no_follow(run_parent)
                .map_err(|e| ServerError::io("walk run parent", run_parent, e))?;
            let (Some(hd), Some(rd)) = (hp.last(), rp.last()) else {
                return Err(bad("missing existing ancestor"));
            };
            let hid = file_identity(hd)
                .and_then(|i| i.stable_id())
                .map_err(|e| ServerError::io("inspect home ancestor", abs_home, e))?;
            let rid = file_identity(rd)
                .and_then(|i| i.stable_id())
                .map_err(|e| ServerError::io("inspect run ancestor", run_parent, e))?;
            let tail_eq =
                h_tail.len() == r_tail.len() && h_tail.iter().zip(&r_tail).all(|(a, b)| a == b);
            if hid != rid || !tail_eq {
                return Err(bad("run dir does not match home dir"));
            }
            for comp in &h_tail {
                let cur = hp.last().ok_or_else(|| bad("missing existing ancestor"))?;
                let next = crate::win_fs::create_private_intermediate_dir(cur, comp)
                    .map_err(|e| ServerError::io("prepare home dir", abs_home, e))?;
                hp.push(next);
            }
            let home_h = hp.last().ok_or_else(|| bad("missing home dir"))?;
            let home_id = file_identity(home_h)
                .and_then(|i| i.stable_id())
                .map_err(|e| ServerError::io("inspect home dir", abs_home, e))?;
            let run_h = crate::win_fs::create_private_child_dir(home_h, run_leaf).map_err(|e| {
                ServerError::io(
                    "prepare run dir",
                    abs_run,
                    crate::win_fs::dir_sharing_err(abs_run, e),
                )
            })?;
            let pin = pin_run_dir_under(home_h, run_leaf, &run_h, abs_run)?;
            (home_id, pin)
        }
        (Ok(_), Err(e)) | (Err(e), Ok(_)) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(bad("run dir does not match home dir"));
        }
        (Err(e), _) => return Err(ServerError::io("open home dir", abs_home, e)),
        (_, Err(e)) => return Err(ServerError::io("open run parent", run_parent, e)),
    };
    Ok((home_id, run_pin))
}

#[cfg(windows)]
fn read_pinned_pipe_name(mut file: &std::fs::File) -> std::io::Result<PathBuf> {
    use std::io::{Read as _, Seek as _, SeekFrom};
    file.seek(SeekFrom::Start(0))?;
    let mut bytes = Vec::new();
    file.take(129).read_to_end(&mut bytes)?;
    if bytes.len() > 128 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "persisted named pipe path exceeds size limit",
        ));
    }
    win_pipe::validate_pipe_path(&bytes)
}

#[cfg(not(any(unix, windows)))]
impl InstanceLock {
    /// Not implemented on this platform.
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "matches the Unix async signature while non-Unix locking is unimplemented"
    )]
    pub async fn acquire(_paths: &crate::config::Paths) -> Result<Self> {
        Err(ServerError::Unsupported)
    }
}

#[cfg(any(unix, windows))]
impl InstanceLock {
    /// Creates the run directory (mode 0700), takes the lock, and verifies
    /// that nothing live is listening on the socket.
    ///
    /// # Errors
    ///
    /// [`ServerError::AlreadyRunning`] when another daemon holds the lock or
    /// answers on the socket.
    pub async fn acquire(paths: &crate::config::Paths) -> Result<Self> {
        Self::acquire_inner(
            paths,
            #[cfg(windows)]
            || {},
            #[cfg(windows)]
            win_pipe::probe_pipe_is_live,
        )
        .await
    }

    /// Writes the HTTP MCP token file and records its Windows file id for cleanup.
    pub fn write_mcp_token(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        #[cfg(unix)]
        files::write_atomic(path, bytes, 0o600)?;
        #[cfg(windows)]
        {
            let id = files::write_atomic_in_dir(&self.run_dir, path, "mcp.token".as_ref(), bytes)?;
            let _ = self.mcp_token_id.set(id);
        }
        Ok(())
    }

    #[cfg(windows)]
    pub(crate) fn vault_sweep_guard(&self) -> VaultSweepGuard {
        VaultSweepGuard {
            lock_file: Arc::clone(&self.file),
            home_id: self.home_id,
        }
    }

    #[cfg(windows)]
    pub(crate) fn pipe_path(&self) -> &Path {
        &self.pipe
    }

    #[cfg(windows)]
    pub(crate) const fn instance_id(&self) -> fleet_protocol::Nonce {
        self.instance_id
    }

    #[cfg(windows)]
    pub(crate) const fn run_dir(&self) -> &std::fs::File {
        &self.run_dir
    }

    #[cfg(all(test, windows))]
    pub(crate) async fn acquire_with_sweep_hook(
        paths: &crate::config::Paths,
        before_sweep: impl FnOnce() + Send + 'static,
    ) -> Result<Self> {
        Self::acquire_inner(paths, before_sweep, win_pipe::probe_pipe_is_live).await
    }

    #[cfg(all(test, windows))]
    pub(crate) async fn acquire_with_probe_hook(
        paths: &crate::config::Paths,
        probe_pipe: impl FnOnce(&Path) -> std::io::Result<bool> + Send + 'static,
    ) -> Result<Self> {
        Self::acquire_inner(paths, || {}, probe_pipe).await
    }

    async fn acquire_inner(
        paths: &crate::config::Paths,
        #[cfg(windows)] before_sweep: impl FnOnce() + Send + 'static,
        #[cfg(windows)] probe_pipe: impl FnOnce(&Path) -> std::io::Result<bool> + Send + 'static,
    ) -> Result<Self> {
        #[cfg(windows)]
        let (abs_run, home_id, run_dir_h) = {
            let abs_home = std::path::absolute(&paths.home)
                .map_err(|e| ServerError::io("resolve home dir", &paths.home, e))?;
            let abs_run = std::path::absolute(&paths.run_dir)
                .map_err(|e| ServerError::io("resolve run dir", &paths.run_dir, e))?;
            let (home_id, run_dir_h) = prepare_and_pin_home_and_run(&abs_home, &abs_run)?;
            (abs_run, home_id, run_dir_h)
        };
        #[cfg(unix)]
        files::ensure_run_dir(&paths.run_dir)?;
        #[cfg(windows)]
        let file =
            files::acquire_instance_lock_file(&run_dir_h, &paths.run_dir, files::LOCK_RETRY_BUDGET)
                .await?;
        #[cfg(unix)]
        let file = FileLock::adopt(files::acquire_lock(&paths.run_dir, &paths.socket).await?);
        #[cfg(unix)]
        {
            if paths.socket.exists() && files::socket_is_live(&paths.socket).await {
                // E.g. an older daemon that predates the lock file.
                return Err(ServerError::AlreadyRunning {
                    socket: paths.socket.clone(),
                });
            }
            let starting = paths.run_dir.join("starting.json");
            let status = format!("{{\"pid\":{},\"state\":\"starting\"}}", std::process::id());
            let starting = match files::write_atomic(&starting, status.as_bytes(), 0o600) {
                Ok(()) => Some(starting),
                Err(error) => {
                    tracing::warn!(%error, "could not publish advisory startup status");
                    None
                }
            };
            Ok(Self {
                children: None,
                _file: file,
                starting,
            })
        }
        #[cfg(windows)]
        {
            let (run_dir, p) = (PathBuf::from("run"), abs_run.join("starting.json"));
            let status = format!("{{\"pid\":{},\"state\":\"starting\"}}", std::process::id());
            // Build `InstanceLock` inside the blocking task while holding `file`.
            // Dropping `InstanceLock` on cancellation removes `starting.json` before releasing `fleetd.lock`.
            tokio::task::spawn_blocking(move || {
                use fleet_core::win_ipc_acl as acl;
                before_sweep();
                let pipe_file = PathBuf::from("run/pipe-name");
                let stored = win_pipe::read_pipe_name_in_dir(&run_dir_h)
                    .map_err(|e| ServerError::io("read named pipe name", &pipe_file, e))?;
                let (pipe, need_write) = match stored {
                    Some(p) => match probe_pipe(&p) {
                        Ok(true) => return Err(ServerError::AlreadyRunning { socket: p }),
                        Ok(false) => (p, false),
                        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                            tracing::warn!(
                                "stored named pipe in run/pipe-name is held by another account; rotating pipe name"
                            );
                            (win_pipe::generate_pipe_path(), true)
                        }
                        Err(e) => {
                            return Err(ServerError::io(
                                "probe named pipe from run/pipe-name",
                                &p,
                                e,
                            ));
                        }
                    },
                    None => (win_pipe::generate_pipe_path(), true),
                };
                let swept_shared_session =
                    crate::win_fs::sweep_private_staging_leftovers_in(&run_dir_h)
                        .map_err(|e| ServerError::io("sweep run dir", &run_dir, e))?;
                let pf = std::ffi::OsStr::new(win_pipe::PIPE_NAME_FILE);
                let created_pipe_id = if need_write {
                    let pipe_text = pipe.to_string_lossy();
                    Some(files::write_atomic_in_dir(
                        &run_dir_h,
                        &pipe_file,
                        pf,
                        pipe_text.as_bytes(),
                    )?)
                } else {
                    None
                };
                let publish_res = (|| -> Result<(std::fs::File, PathBuf, fleet_protocol::Nonce, u64)> {
                    let pipe_name_file = acl::open_private_read_in_dir(
                        &run_dir_h,
                        pf,
                        fleet_core::win_fs::SHARE_READ,
                        std::time::Instant::now() + files::LOCK_RETRY_BUDGET,
                    )
                    .map_err(|e| ServerError::io("pin named pipe name", &pipe_file, e))?;
                    let pin_id = fleet_core::win_fs::file_identity(&pipe_name_file)
                        .and_then(|id| id.stable_id())
                        .map_err(|e| ServerError::io("verify pinned pipe name", &pipe_file, e))?;
                    let pinned_pipe = read_pinned_pipe_name(&pipe_name_file)
                        .map_err(|e| ServerError::io("verify pinned pipe name", &pipe_file, e))?;
                    if created_pipe_id.is_some_and(|id| id != pin_id) || pinned_pipe != pipe {
                        return Err(ServerError::io(
                            "verify pinned pipe name",
                            &pipe_file,
                            std::io::Error::new(
                                std::io::ErrorKind::PermissionDenied,
                                "run/pipe-name changed before pin",
                            ),
                        ));
                    }
                    let instance_id = fleet_protocol::Nonce::random();
                    let creation_time = acl::current_process_creation_time()
                        .map_err(|e| ServerError::io("read process creation time", &run_dir, e))?;
                    let holder = acl::LockHolder::new(
                        std::process::id(),
                        creation_time,
                        pinned_pipe.to_string_lossy().into_owned(),
                        instance_id.as_bytes(),
                    );
                    files::lock_and_publish_holder(&run_dir, &file, files::LOCK_RETRY_BUDGET, || {
                        holder.write_to_file(&file).map_err(|e| {
                            ServerError::io("write lock holder", Path::new("run/fleetd.lock"), e)
                        })
                    })?;
                    Ok((pipe_name_file, pinned_pipe, instance_id, creation_time))
                })();
                let (pipe_name_file, pinned_pipe, instance_id, creation_time) = match publish_res {
                    Ok(ok) => ok,
                    Err(err) => {
                        if let Some(id) = created_pipe_id {
                            let _ = crate::win_fs::delete_private_child_in_dir(
                                &run_dir_h,
                                win_pipe::PIPE_NAME_FILE,
                                id,
                            );
                        }
                        return Err(err);
                    }
                };
                let sf = std::ffi::OsStr::new("starting.json");
                let wr = files::write_atomic_in_dir(&run_dir_h, &p, sf, status.as_bytes());
                let starting = match wr {
                    Ok(id) => Some(id),
                    Err(error) => {
                        tracing::warn!(%error, "could not publish advisory startup status");
                        None
                    }
                };
                Ok::<_, ServerError>(Self {
                    children: None,
                    pipe_name_file: Some(pipe_name_file),
                    file: Arc::new(file),
                    run_dir: run_dir_h,
                    home_id,
                    pipe: pinned_pipe,
                    instance_id,
                    creation_time,
                    starting,
                    mcp_token_id: std::sync::OnceLock::new(),
                    swept_shared_session,
                    pending_startup: Some(Box::new(PendingStartup::Unrotated(None))),
                })
            })
            .await
            .map_err(|e| {
                ServerError::io("sweep run dir", &paths.run_dir, std::io::Error::other(e))
            })?
        }
    }
}

#[cfg(any(unix, windows))]
impl InstanceLock {
    fn startup_complete(&self) {
        let Some(starting) = &self.starting else {
            return;
        };
        #[cfg(unix)]
        let res = std::fs::remove_file(starting);
        #[cfg(windows)]
        let res =
            crate::win_fs::delete_private_child_in_dir(&self.run_dir, "starting.json", *starting);
        if let Err(error) = res
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "could not remove startup status");
        }
    }
    #[cfg(windows)]
    fn pending_token_mut(&mut self) -> Option<&mut Option<WinId>> {
        match self.pending_startup.as_deref_mut()? {
            PendingStartup::Unrotated(t) | PendingStartup::Rotated(t, _) => Some(t),
        }
    }
    #[cfg(windows)]
    fn commit_startup(&mut self) {
        use fleet_core::win_ipc_acl as acl;
        if let Some(PendingStartup::Rotated(..)) = self.pending_startup.take().as_deref() {
            warn_rollback(
                "unlock lock holder",
                acl::unlock_range(&self.file, acl::LOCK_HOLDER_OFFSET, acl::LOCK_HOLDER_LEN),
            );
        }
    }
    #[cfg(windows)]
    fn teardown_windows(&mut self, before_unpin: impl FnOnce()) {
        use fleet_core::win_ipc_acl as acl;
        match self.pending_startup.take().map(|b| *b) {
            Some(PendingStartup::Rotated(tok, id)) => {
                rollback_rotated_pipe_blocking(self, id);
                delete_pending_token(&self.run_dir, tok);
            }
            other => {
                let _ =
                    acl::unlock_range(&self.file, acl::LOCK_MARKER_OFFSET, acl::LOCK_MARKER_LEN);
                if let Some(PendingStartup::Unrotated(tok)) = other {
                    let (f, b) = (&*self.file, files::LOCK_RETRY_BUDGET);
                    match files::lock_holder_write_guard(Path::new("run"), f, b) {
                        Ok(_g) => {
                            warn_rollback("truncate lock holder", f.set_len(0));
                            warn_rollback("flush lock holder", std::io::Write::flush(&mut &*f));
                            warn_rollback("sync lock holder", f.sync_data());
                        }
                        Err(e) => warn_rollback("lock holder", Err(std::io::Error::other(e))),
                    }
                    delete_pending_token(&self.run_dir, tok);
                }
            }
        }
        before_unpin();
        self.pipe_name_file = None;
        #[cfg(test)]
        let pipe_closed = probe_pipe_if_hooked(self.instance_id.as_bytes(), &self.pipe);
        let _ = acl::unlock_range(
            &self.file,
            acl::INSTANCE_MARKER_OFFSET,
            acl::INSTANCE_MARKER_LEN,
        );
        #[cfg(test)]
        fire_rollback_hook(self.instance_id.as_bytes(), pipe_closed);
    }
}

#[cfg(all(test, windows))]
type RollbackHook = (
    [u8; 32],
    tokio::sync::oneshot::Sender<(std::thread::ThreadId, bool)>,
);
#[cfg(all(test, windows))]
static ROLLBACK_HOOKS: parking_lot::Mutex<Vec<RollbackHook>> = parking_lot::Mutex::new(Vec::new());
#[cfg(all(test, windows))]
fn probe_pipe_if_hooked(id: &[u8; 32], pipe: &Path) -> bool {
    let hooked = ROLLBACK_HOOKS.lock().iter().any(|(k, _)| k == id);
    hooked
        && matches!(std::fs::File::open(pipe), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}
#[cfg(all(test, windows))]
fn fire_rollback_hook(id: &[u8; 32], closed: bool) {
    let mut h = ROLLBACK_HOOKS.lock();
    if let Some(i) = h.iter().position(|(k, _)| k == id) {
        let tx = h.swap_remove(i).1;
        let _ = tx.send((std::thread::current().id(), closed));
    }
}

#[cfg(any(unix, windows))]
impl Drop for InstanceLock {
    fn drop(&mut self) {
        if let Some(children) = &self.children {
            children.close();
        }
        // Still holding the instance lock: a successor cannot publish its
        // marker until this one has been removed.
        self.startup_complete();
        #[cfg(windows)]
        self.teardown_windows(|| {});
    }
}

/// What a stopped server still holds: the lock of the data root. Drop it when
/// nothing of this daemon works any more: then the next one can start.
#[derive(Debug)]
pub struct InstanceHold {
    #[cfg(any(unix, windows))]
    _files: FilesGuard,
}

/// The bound, not-yet-running server.
#[derive(Debug)]
pub struct Server {
    #[cfg(any(unix, windows))]
    inner: UnixServer,
    #[cfg(not(any(unix, windows)))]
    _unsupported: (),
}

#[cfg(unix)]
type Listener = UnixListener;
#[cfg(windows)]
type Listener = win_pipe::WinPipeListener;

#[cfg(any(unix, windows))]
#[derive(Debug)]
struct UnixServer {
    shared: Arc<Shared>,
    listener: Listener,
    /// Removes the socket (Unix) and discovery files and releases the lock on drop.
    files: FilesGuard,
}

#[cfg(not(any(unix, windows)))]
impl Server {
    /// Not implemented on this platform.
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "matches the async signature while transport is unimplemented"
    )]
    pub async fn bind(_kernel: Arc<Kernel>, _opts: ServerOptions) -> Result<Self> {
        Err(ServerError::Unsupported)
    }

    /// Not implemented on this platform.
    pub fn bind_locked(
        _kernel: Arc<Kernel>,
        _opts: ServerOptions,
        _lock: InstanceLock,
    ) -> Result<Self> {
        Err(ServerError::Unsupported)
    }

    /// Not implemented on this platform.
    #[must_use]
    pub fn stop_token(&self) -> CancellationToken {
        CancellationToken::new()
    }

    /// Not implemented on this platform.
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "matches the async signature while transport is unimplemented"
    )]
    pub async fn run(self) -> Result<()> {
        Err(ServerError::Unsupported)
    }

    /// Not implemented on this platform.
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "matches the async signature while transport is unimplemented"
    )]
    pub async fn run_with_pre_shutdown(
        self,
        _pre_shutdown: impl std::future::Future<Output = ()> + Send,
    ) -> Result<InstanceHold> {
        Err(ServerError::Unsupported)
    }
}

#[cfg(windows)]
struct RollbackOnDrop {
    lock: Option<InstanceLock>,
    #[cfg(test)]
    on_drop: Option<tokio::sync::oneshot::Sender<std::thread::ThreadId>>,
}

#[cfg(windows)]
impl RollbackOnDrop {
    fn run(&mut self) {
        if let Some(lock) = self.lock.take() {
            drop(lock);
            #[cfg(test)]
            if let Some(tx) = self.on_drop.take() {
                let _ = tx.send(std::thread::current().id());
            }
        }
    }
}

#[cfg(windows)]
impl Drop for RollbackOnDrop {
    fn drop(&mut self) {
        self.run();
    }
}

#[cfg(windows)]
struct PendingPipeRotation {
    rollback: Option<RollbackOnDrop>,
    new_pipe: PathBuf,
    rt: Option<tokio::runtime::Handle>,
}

#[cfg(windows)]
impl PendingPipeRotation {
    fn into_uncommitted_lock(mut self) -> Option<InstanceLock> {
        self.rollback.take()?.lock.take()
    }

    #[cfg(test)]
    fn commit(self) -> Option<InstanceLock> {
        let mut lock = self.into_uncommitted_lock()?;
        lock.commit_startup();
        Some(lock)
    }

    fn take_rollback(mut self) -> Option<RollbackOnDrop> {
        self.rollback.take()
    }
}

#[cfg(windows)]
fn warn_rollback(step: &'static str, res: std::io::Result<()>) {
    if let Err(error) = res {
        tracing::warn!(step, %error, "pipe rotation rollback step failed");
    }
}

#[cfg(windows)]
fn offload_or_inline(rt: Option<tokio::runtime::Handle>, work: impl FnOnce(bool) + Send + 'static) {
    struct RunOnDrop<F: FnOnce(bool)>(Arc<parking_lot::Mutex<Option<F>>>);
    impl<F: FnOnce(bool)> Drop for RunOnDrop<F> {
        fn drop(&mut self) {
            if let Some(f) = self.0.lock().take() {
                f(false);
            }
        }
    }
    let slot = Arc::new(parking_lot::Mutex::new(Some(work)));
    let guard = RunOnDrop(Arc::clone(&slot));
    let Some(h) = tokio::runtime::Handle::try_current().ok().or(rt) else {
        return;
    };
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let task = move || {
            if let Some(f) = guard.0.lock().take() {
                f(true);
            }
        };
        #[cfg(test)]
        let task = win_tests::maybe_retain_and_panic(task);
        drop(h.spawn_blocking(task));
    }));
    let _ = res.is_err().then(|| RunOnDrop(slot));
}

#[cfg(windows)]
impl Drop for PendingPipeRotation {
    fn drop(&mut self) {
        let Some(mut guard) = self.rollback.take() else {
            return;
        };
        offload_or_inline(self.rt.take(), move |_poll| guard.run());
    }
}

#[cfg(windows)]
fn rotate_pipe_name_blocking(
    mut lock: InstanceLock,
    run_dir: &Path,
    _pipe_name: &Path,
    fresh: &Path,
    #[cfg(test)] before_return: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)] on_drop: Option<tokio::sync::oneshot::Sender<std::thread::ThreadId>>,
) -> Result<PendingPipeRotation> {
    use fleet_core::win_ipc_acl as acl;
    let (lock_lbl, pipe_name) = (Path::new("run/fleetd.lock"), Path::new("run/pipe-name"));
    let pf = std::ffi::OsStr::new(win_pipe::PIPE_NAME_FILE);
    let write_guard =
        files::lock_holder_write_guard(run_dir, &lock.file, files::LOCK_RETRY_BUDGET)?;
    acl::unlock_range(&lock.file, acl::LOCK_MARKER_OFFSET, acl::LOCK_MARKER_LEN)
        .map_err(|err| ServerError::io("unlock lock marker", lock_lbl, err))?;
    lock.pipe_name_file = None;
    let new_pipe_id = files::write_atomic_in_dir(
        lock.run_dir(),
        pipe_name,
        pf,
        fresh.to_string_lossy().as_bytes(),
    )?;
    let publish = (|| -> Result<(std::fs::File, PathBuf)> {
        let pin = acl::open_private_read_in_dir(
            lock.run_dir(),
            pf,
            fleet_core::win_fs::SHARE_READ,
            std::time::Instant::now() + files::LOCK_RETRY_BUDGET,
        )
        .map_err(|err| ServerError::io("pin named pipe name", pipe_name, err))?;
        let pin_id = fleet_core::win_fs::file_identity(&pin)
            .and_then(|id| id.stable_id())
            .map_err(|err| ServerError::io("verify pinned pipe name", pipe_name, err))?;
        let pinned_pipe = read_pinned_pipe_name(&pin)
            .map_err(|err| ServerError::io("verify pinned pipe name", pipe_name, err))?;
        if pin_id != new_pipe_id || pinned_pipe != fresh {
            return Err(ServerError::io(
                "verify pinned pipe name",
                pipe_name,
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "run/pipe-name changed before pin",
                ),
            ));
        }
        let holder = acl::LockHolder::new(
            std::process::id(),
            lock.creation_time,
            pinned_pipe.to_string_lossy().into_owned(),
            lock.instance_id.as_bytes(),
        );
        holder
            .write_to_file(&lock.file)
            .map_err(|err| ServerError::io("write lock holder", lock_lbl, err))?;
        files::lock_marker_exclusive_blocking(run_dir, &lock.file, files::LOCK_RETRY_BUDGET)?;
        Ok((pin, pinned_pipe))
    })();
    match publish {
        Ok((pin, pinned_pipe)) => {
            write_guard.disarm();
            lock.pipe_name_file = Some(pin);
            lock.pipe.clone_from(&pinned_pipe);
            let tok = lock.pending_token_mut().and_then(Option::take);
            lock.pending_startup = Some(Box::new(PendingStartup::Rotated(tok, new_pipe_id)));
            let pending = PendingPipeRotation {
                rollback: Some(RollbackOnDrop {
                    lock: Some(lock),
                    #[cfg(test)]
                    on_drop,
                }),
                new_pipe: pinned_pipe,
                rt: tokio::runtime::Handle::try_current().ok(),
            };
            #[cfg(test)]
            if let Some(hook) = before_return {
                hook();
            }
            Ok(pending)
        }
        Err(err) => {
            rollback_lock_and_pipe(&lock.file, lock.run_dir(), new_pipe_id);
            drop(write_guard);
            let tok = lock.pending_token_mut().and_then(Option::take);
            lock.pending_startup = None;
            delete_pending_token(lock.run_dir(), tok);
            Err(err)
        }
    }
}

#[cfg(windows)]
fn delete_pending_token(run_dir: &std::fs::File, token_id: Option<WinId>) {
    if let Some(id) = token_id
        && let Err(e) = crate::win_fs::delete_private_child_in_dir(run_dir, "token", id)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        warn_rollback("delete token", Err(e));
    }
}

#[cfg(windows)]
fn rollback_lock_and_pipe(
    file: &std::fs::File,
    run_dir: &std::fs::File,
    new_pipe_id: fleet_core::win_fs::StableFileId,
) {
    warn_rollback("truncate lock holder", file.set_len(0));
    warn_rollback("flush lock holder", std::io::Write::flush(&mut &*file));
    warn_rollback("sync lock holder", file.sync_data());
    let del =
        crate::win_fs::delete_private_child_in_dir(run_dir, win_pipe::PIPE_NAME_FILE, new_pipe_id);
    warn_rollback("delete pipe name", del);
}

#[cfg(windows)]
fn rollback_rotated_pipe_blocking(
    lock: &mut InstanceLock,
    new_pipe_id: fleet_core::win_fs::StableFileId,
) {
    use fleet_core::win_ipc_acl as acl;
    warn_rollback(
        "unlock lock marker",
        acl::unlock_range(&lock.file, acl::LOCK_MARKER_OFFSET, acl::LOCK_MARKER_LEN),
    );
    lock.pipe_name_file = None;
    rollback_lock_and_pipe(&lock.file, lock.run_dir(), new_pipe_id);
    warn_rollback(
        "unlock lock holder",
        acl::unlock_range(&lock.file, acl::LOCK_HOLDER_OFFSET, acl::LOCK_HOLDER_LEN),
    );
}

#[cfg(windows)]
#[derive(Default)]
struct WinStartResources {
    listener: Option<Listener>,
    files: Option<FilesGuard>,
    lock: Option<InstanceLock>,
}
#[cfg(windows)]
struct WinStartOwner {
    res: Option<Box<WinStartResources>>,
    rt: Option<tokio::runtime::Handle>,
    blocking: Option<std::thread::ThreadId>,
}
#[cfg(windows)]
impl WinStartOwner {
    fn new(lock: InstanceLock, rt: tokio::runtime::Handle) -> Self {
        let mut inner = Box::<WinStartResources>::default();
        inner.lock = Some(lock);
        let (res, rt, blocking) = (Some(inner), Some(rt), None);
        Self { res, rt, blocking }
    }
    fn for_run(listener: Listener, files: FilesGuard) -> Self {
        let mut r = Box::<WinStartResources>::default();
        (r.listener, r.files) = (Some(listener), Some(files));
        let (res, rt, blocking) = (Some(r), None, None);
        Self { res, rt, blocking }
    }
    fn listener_mut(&mut self) -> Option<&mut Listener> {
        self.res.as_deref_mut().and_then(|r| r.listener.as_mut())
    }
    async fn close_listener(&mut self) -> Result<FilesGuard> {
        self.close_listener_with(CLOSE_HANDOFF_LIMIT, win_pipe::CLOSE_WAIT_LIMIT, || {})
            .await
    }
    async fn close_listener_with(
        &mut self,
        handoff: Duration,
        wait: Duration,
        after_take: impl FnOnce() + Send + 'static,
    ) -> Result<FilesGuard> {
        if let Some(mut l) = self.res_mut()?.listener.take() {
            l.close_handles();
            let slot = Arc::new(parking_lot::Mutex::new(Some(l)));
            let worker_slot = Arc::clone(&slot);
            let spawn_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let task = move || {
                    let Some(mut l) = worker_slot.lock().take() else {
                        return;
                    };
                    after_take();
                    l.close_blocking(true);
                };
                #[cfg(test)]
                let task = win_tests::maybe_retain_and_panic(task);
                tokio::task::spawn_blocking(task)
            }));
            match spawn_res {
                Ok(mut jh) => match tokio::time::timeout(handoff, &mut jh).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        let _ = slot.lock().take();
                    }
                    Err(_) => {
                        if slot.lock().take().is_none()
                            && tokio::time::timeout(wait, jh).await.is_err()
                        {
                            tracing::warn!("named pipe close poll timed out");
                        }
                    }
                },
                Err(_) => {
                    let _ = slot.lock().take();
                }
            }
        }
        self.res
            .take()
            .and_then(|mut res| res.files.take())
            .ok_or_else(Self::missing)
    }
    fn missing() -> ServerError {
        let e = std::io::Error::other("missing");
        ServerError::io("win start", Path::new("run"), e)
    }
    fn res_mut(&mut self) -> Result<&mut WinStartResources> {
        self.res.as_deref_mut().ok_or_else(Self::missing)
    }
    fn take_lock(&mut self) -> Result<InstanceLock> {
        self.res_mut()?.lock.take().ok_or_else(Self::missing)
    }
    fn commit(mut self) -> Option<(Listener, FilesGuard)> {
        let mut res = self.res.take()?;
        let (listener, mut files) = (res.listener.take()?, res.files.take()?);
        files.lock.commit_startup();
        Some((listener, files))
    }
}
#[cfg(windows)]
impl Drop for WinStartOwner {
    fn drop(&mut self) {
        let Some(mut res) = self.res.take() else {
            return;
        };
        let run = move |poll| {
            if let Some(mut l) = res.listener.take() {
                l.close_blocking(poll);
            }
            drop(res);
        };
        if self.blocking == Some(std::thread::current().id()) {
            run(!std::thread::panicking());
        } else {
            offload_or_inline(self.rt.take(), run);
        }
    }
}
#[cfg(unix)]
type FinalizedIpc = (Listener, FilesGuard, String, peer::Sessions);
#[cfg(windows)]
type FinalizedIpc = (WinStartOwner, String, peer::Sessions);

#[cfg(any(unix, windows))]
impl Server {
    /// Takes the [`InstanceLock`] and binds; see [`Server::bind_locked`].
    pub async fn bind(kernel: Arc<Kernel>, opts: ServerOptions) -> Result<Self> {
        let lock = InstanceLock::acquire(&kernel.deps.paths).await?;
        #[cfg(windows)]
        {
            Self::bind_locked(kernel, opts, lock).await
        }
        #[cfg(not(windows))]
        {
            Self::bind_locked(kernel, opts, lock)
        }
    }

    #[cfg(unix)]
    fn publish_ipc(
        paths: &crate::config::Paths,
        info: &fleet_protocol::DaemonInfo,
        mcp_http: Option<&fleet_protocol::McpHttpInfo>,
        lock: InstanceLock,
    ) -> Result<(Listener, FilesGuard, String, peer::Sessions)> {
        if paths.socket.exists() {
            // We hold the lock and the probe found nobody listening.
            tracing::info!(socket = %paths.socket.display(), "removing stale socket");
            files::remove_socket_file(&paths.socket)?;
        }

        let token = files::new_token();
        files::write_atomic(&paths.token, token.as_bytes(), 0o600)?;
        let listener = UnixListener::bind(&paths.socket)
            .map_err(|e| ServerError::io("bind socket", &paths.socket, e))?;
        Self::finalize_ipc(paths, &paths.socket, info, mcp_http, lock, listener, token)
    }

    #[cfg(windows)]
    async fn publish_ipc(
        paths: &crate::config::Paths,
        info: &fleet_protocol::DaemonInfo,
        mcp_http: Option<&fleet_protocol::McpHttpInfo>,
        lock: InstanceLock,
    ) -> Result<(Listener, FilesGuard, String, peer::Sessions)> {
        Self::publish_ipc_with(paths, info, mcp_http, lock, win_pipe::WinPipeListener::bind).await
    }

    #[cfg(windows)]
    async fn publish_ipc_with(
        paths: &crate::config::Paths,
        info: &fleet_protocol::DaemonInfo,
        mcp_http: Option<&fleet_protocol::McpHttpInfo>,
        lock: InstanceLock,
        bind_pipe: impl FnMut(PathBuf) -> win_pipe::BindResult,
    ) -> Result<(Listener, FilesGuard, String, peer::Sessions)> {
        Self::publish_ipc_with_hooks(
            paths,
            info,
            mcp_http,
            lock,
            bind_pipe,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
        )
        .await
    }

    #[cfg(windows)]
    #[cfg_attr(
        test,
        expect(clippy::too_many_arguments, reason = "Windows test hooks")
    )]
    async fn publish_ipc_with_hooks(
        paths: &crate::config::Paths,
        info: &fleet_protocol::DaemonInfo,
        mcp_http: Option<&fleet_protocol::McpHttpInfo>,
        lock: InstanceLock,
        mut bind_pipe: impl FnMut(PathBuf) -> win_pipe::BindResult,
        #[cfg(test)] before_rotate_return: Option<Box<dyn FnOnce() + Send>>,
        #[cfg(test)] on_rotate_drop: Option<tokio::sync::oneshot::Sender<std::thread::ThreadId>>,
        #[cfg(test)] on_sessions: Option<Box<dyn FnOnce() -> std::io::Result<()> + Send>>,
    ) -> Result<(Listener, FilesGuard, String, peer::Sessions)> {
        let token = files::new_token();
        let rt = tokio::runtime::Handle::current();
        let mut socket_buf = lock.pipe_path().to_path_buf();
        let mut owner = WinStartOwner::new(lock, rt.clone());
        let lock = owner
            .res_mut()?
            .lock
            .as_mut()
            .ok_or_else(WinStartOwner::missing)?;
        let tok_res = files::write_atomic_in_dir(
            lock.run_dir(),
            &paths.token,
            "token".as_ref(),
            token.as_bytes(),
        );
        match tok_res {
            Ok(token_id) => {
                if let Some(slot) = lock.pending_token_mut() {
                    *slot = Some(token_id);
                }
            }
            Err(err) => {
                if let Some(res) = owner.res.take() {
                    let _ = rt.spawn_blocking(move || drop(res)).await;
                }
                return Err(err);
            }
        }

        match bind_pipe(socket_buf.clone()) {
            Ok(l) => owner.res_mut()?.listener = Some(l),
            Err(e) if e.is_first_instance_denied() => {
                tracing::warn!(
                    "first-instance named pipe creation from run/pipe-name was denied; rotating pipe name"
                );
                let lock = owner.take_lock()?;
                let fresh = win_pipe::generate_pipe_path();
                let (run_dir, pipe_name) = (paths.run_dir.clone(), paths.pipe_name.clone());
                let pending = tokio::task::spawn_blocking(move || {
                    rotate_pipe_name_blocking(
                        lock,
                        &run_dir,
                        &pipe_name,
                        &fresh,
                        #[cfg(test)]
                        before_rotate_return,
                        #[cfg(test)]
                        on_rotate_drop,
                    )
                })
                .await
                .map_err(|err| {
                    ServerError::io(
                        "rotate named pipe",
                        Path::new("run/pipe-name"),
                        std::io::Error::other(err),
                    )
                })??;
                socket_buf = pending.new_pipe.clone();
                match bind_pipe(socket_buf.clone()) {
                    Ok(l) => {
                        let Some(rotated_lock) = pending.into_uncommitted_lock() else {
                            return Err(ServerError::io(
                                "rotate named pipe",
                                Path::new("run/pipe-name"),
                                std::io::Error::other("missing rotated instance lock"),
                            ));
                        };
                        owner = WinStartOwner::new(rotated_lock, rt);
                        owner.res_mut()?.listener = Some(l);
                    }
                    Err(e2) => {
                        if let Some(mut guard) = pending.take_rollback() {
                            let _ = tokio::task::spawn_blocking(move || guard.run()).await;
                        }
                        return Err(ServerError::io(
                            "bind named pipe from run/pipe-name",
                            Path::new("run/pipe-name"),
                            e2.1,
                        ));
                    }
                }
            }
            Err(e) => {
                if let Some(res) = owner.res.take() {
                    let _ = tokio::task::spawn_blocking(move || drop(res)).await;
                }
                return Err(ServerError::io(
                    "bind named pipe from run/pipe-name",
                    Path::new("run/pipe-name"),
                    e.1,
                ));
            }
        }
        let (paths, info, mcp_http) = (paths.clone(), info.clone(), mcp_http.cloned());
        let fin_err =
            |e: std::io::Error| ServerError::io("finalize ipc", Path::new("run/daemon.json"), e);
        #[cfg(test)]
        let inst_id = owner
            .res
            .as_deref()
            .and_then(|r| r.lock.as_ref())
            .map(|l| *l.instance_id.as_bytes());
        let fin_task = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(id) = inst_id {
                win_tests::record_fin_entry(id);
            }
            owner.blocking = Some(std::thread::current().id());
            Self::finalize_ipc(
                &paths,
                &socket_buf,
                &info,
                mcp_http.as_ref(),
                owner,
                token,
                #[cfg(test)]
                on_sessions,
            )
        });
        let (pending, token, sessions) = tokio_util::task::AbortOnDropHandle::new(fin_task)
            .await
            .map_err(|e| fin_err(std::io::Error::other(e)))??;
        let (listener, files) = pending
            .commit()
            .ok_or_else(|| fin_err(std::io::Error::other("missing finalized ipc")))?;
        Ok((listener, files, token, sessions))
    }

    fn finalize_ipc(
        paths: &crate::config::Paths,
        socket: &Path,
        info: &fleet_protocol::DaemonInfo,
        mcp_http: Option<&fleet_protocol::McpHttpInfo>,
        #[cfg(unix)] lock: InstanceLock,
        #[cfg(unix)] listener: Listener,
        #[cfg(windows)] mut owner: WinStartOwner,
        token: String,
        #[cfg(all(test, windows))] on_sessions: Option<
            Box<dyn FnOnce() -> std::io::Result<()> + Send>,
        >,
    ) -> Result<FinalizedIpc> {
        // From here on the guard removes the socket if anything below fails.
        #[cfg(windows)]
        let lock = owner.take_lock()?;
        #[cfg(windows)]
        let files = owner.res_mut()?.files.insert(FilesGuard {
            socket: socket.to_path_buf(),
            discovery: paths.discovery.clone(),
            mcp_token: paths.mcp_token.clone(),
            discovery_id: None,
            lock,
        });
        #[cfg(unix)]
        let files = FilesGuard {
            socket: socket.to_path_buf(),
            discovery: paths.discovery.clone(),
            mcp_token: paths.mcp_token.clone(),
            lock,
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&paths.socket, std::fs::Permissions::from_mode(0o600))
                .map_err(|e| ServerError::io("chmod socket", &paths.socket, e))?;
        }

        let discovery = Discovery {
            pid: info.pid,
            started_at: info.started_at,
            version: info.version.clone(),
            protocol: ProtocolRange::CURRENT,
            socket: socket.to_path_buf(),
            mcp_http: mcp_http.cloned(),
        };
        let json = serde_json::to_vec_pretty(&discovery).map_err(|e| {
            ServerError::io(
                "encode discovery",
                &paths.discovery,
                std::io::Error::other(e),
            )
        })?;
        #[cfg(unix)]
        files::write_atomic(&paths.discovery, &json, 0o600)?;
        #[cfg(windows)]
        {
            files.discovery_id = Some(files::write_atomic_in_dir(
                files.lock.run_dir(),
                &paths.discovery,
                "daemon.json".as_ref(),
                &json,
            )?);
        }
        #[cfg(unix)]
        files.lock.startup_complete();

        tracing::info!(
            socket = %socket.display(),
            pid = info.pid,
            "fleetd listening"
        );
        #[cfg(all(test, windows))]
        if let Some(hook) = on_sessions {
            hook().map_err(|source| ServerError::Io {
                context: "record the shared terminal session in",
                path: paths.run_dir.clone(),
                source,
            })?;
        }
        let sessions = peer::sessions_at_start(
            &paths.run_dir,
            #[cfg(windows)]
            Some(files.lock.run_dir()),
            #[cfg(windows)]
            files.lock.swept_shared_session,
            peer::daemon_session(std::process::id()),
        )
        .map_err(|source| ServerError::Io {
            context: "record the shared terminal session in",
            path: paths.run_dir.clone(),
            source,
        })?;
        #[cfg(windows)]
        {
            files.lock.startup_complete();
            Ok((owner, token, sessions))
        }
        #[cfg(unix)]
        Ok((listener, files, token, sessions))
    }

    /// Replaces any stale socket (Unix) and binds, publishing the token and
    /// discovery file.
    ///
    /// Order matters: the lock (and liveness probe) come first, so a second
    /// daemon can never clobber the token of a running one; the token is
    /// written before the socket appears, so a client that sees the socket
    /// can always read a valid token; the discovery file comes last.
    #[cfg(windows)]
    pub async fn bind_locked(
        kernel: Arc<Kernel>,
        opts: ServerOptions,
        lock: InstanceLock,
    ) -> Result<Self> {
        let paths = Arc::clone(&kernel.deps.paths);
        let ipc = Self::publish_ipc(&paths, kernel.info(), kernel.mcp_http(), lock).await?;
        Ok(Self::finish_bind(kernel, opts, ipc))
    }

    /// Binds under an owned [`InstanceLock`], publishing the token and
    /// discovery file.
    #[cfg(unix)]
    pub fn bind_locked(
        kernel: Arc<Kernel>,
        opts: ServerOptions,
        lock: InstanceLock,
    ) -> Result<Self> {
        let paths = Arc::clone(&kernel.deps.paths);
        let ipc = Self::publish_ipc(&paths, kernel.info(), kernel.mcp_http(), lock)?;
        Ok(Self::finish_bind(kernel, opts, ipc))
    }

    fn finish_bind(
        kernel: Arc<Kernel>,
        opts: ServerOptions,
        (listener, files, token, sessions): (Listener, FilesGuard, String, peer::Sessions),
    ) -> Self {
        let request_slots = Arc::new(tokio::sync::Semaphore::new(opts.max_requests.max(1)));
        // The restart sweep's survivors: never taken for the person.
        if !sessions.shared_before.is_empty() {
            tracing::warn!(
                sids = ?sessions.shared_before,
                "an earlier fleetd shared this terminal session; until it closes, \
                 its processes are treated as unverified callers"
            );
        }
        if !matches!(sessions.daemon, peer::DaemonSession::Leads(_)) {
            tracing::warn!(
                session = ?sessions.daemon,
                "fleetd does not lead its own Unix session (started as a shell job?): \
                 processes sharing its session that are not its descendants are treated \
                 as unverified callers"
            );
        }
        let compaction_observers = Arc::new(tokio::sync::Semaphore::new(opts.max_requests));
        #[cfg(windows)]
        let instance_id = files.lock.instance_id();
        #[cfg(not(windows))]
        let instance_id = fleet_protocol::Nonce([0; fleet_protocol::auth::AUTH_LEN]);
        let shared = Arc::new(Shared {
            kernel,
            opts,
            token: token.into_bytes().into_boxed_slice(),
            instance_id,
            stop: CancellationToken::new(),
            conns: TaskTracker::new(),
            requests: TaskTracker::new(),
            request_slots,
            compaction_observers,
            metrics: Arc::new(Metrics::default()),
            next_conn: AtomicU64::new(1),
            sessions,
        });
        Self {
            inner: UnixServer {
                shared,
                listener,
                files,
            },
        }
    }

    /// The socket this server listens on.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.inner.files.socket
    }

    /// Cancel this token to begin graceful shutdown (what a signal handler
    /// does). A client `Shutdown` request cancels the same token.
    #[must_use]
    pub fn stop_token(&self) -> CancellationToken {
        self.inner.shared.stop.clone()
    }

    /// Accepts connections until shutdown, then tears everything down; see
    /// the module docs for the sequence.
    pub async fn run(self) -> Result<()> {
        self.run_with_pre_shutdown(std::future::ready(()))
            .await
            .map(drop)
    }

    /// Runs the server and awaits `pre_shutdown` before the kernel stops.
    ///
    /// The hook runs on a Shutdown request, a stop signal or idle exit.
    /// Use it to drain services that need the kernel during shutdown.
    /// It has at most [`ServerOptions::shutdown_grace`] to finish.
    /// The lock of the data root goes to the caller.
    pub async fn run_with_pre_shutdown(
        self,
        pre_shutdown: impl std::future::Future<Output = ()> + Send,
    ) -> Result<InstanceHold> {
        let UnixServer {
            shared,
            #[cfg(unix)]
            mut listener,
            #[cfg(windows)]
            listener,
            files,
        } = self.inner;
        #[cfg(windows)]
        let mut win = WinStartOwner::for_run(listener, files);
        // If this future is dropped, connections must still wind down.
        let _stop_on_drop = shared.stop.clone().drop_guard();
        shared.kernel.start_restart_recovery();
        shared.kernel.start_scheduled_sends();
        let kernel_down = shared.kernel.deps.shutdown.clone();
        let mut idle = shared
            .kernel
            .deps
            .config
            .idle_exit_after
            .map(idle::IdleWatch::new);
        let mut idle_ticker = idle.as_ref().map(idle::IdleWatch::ticker);

        loop {
            tokio::select! {
                biased;
                () = shared.stop.cancelled() => break,
                () = kernel_down.cancelled() => break,
                () = idle::tick(&mut idle_ticker) => {
                    let busy = shared.metrics.connections.load(Ordering::Relaxed) > 0
                        || !shared.requests.is_empty()
                        || shared.kernel.sessions.counters().live > 0
                        || shared.kernel.scheduled.has_open();
                    if let Some(watch) = idle.as_mut()
                        && watch.observe(busy, tokio::time::Instant::now())
                    {
                        tracing::info!("idle; exiting");
                        break;
                    }
                }
                accepted = accept_next(
                    #[cfg(unix)]
                    &mut listener,
                    #[cfg(windows)]
                    &mut win,
                ) => match accepted {
                    Ok(stream) => accept(&shared, stream),
                    Err(error) => {
                        // EMFILE and friends: back off instead of spinning.
                        tracing::error!(%error, "accept failed");
                        tokio::select! {
                            () = shared.stop.cancelled() => break,
                            () = tokio::time::sleep(Duration::from_millis(100)) => {}
                        }
                    }
                },
            }
        }

        tracing::info!("shutting down");
        // A stalled remote must not prevent kernel shutdown.
        if tokio::time::timeout(shared.opts.shutdown_grace, pre_shutdown)
            .await
            .is_err()
        {
            tracing::warn!("pre-shutdown hook did not finish in time");
        }
        // Stop accepting and make the socket unreachable first.
        #[cfg(unix)]
        drop(listener);
        #[cfg(windows)]
        if let Some(l) = win.listener_mut() {
            l.close_handles();
        }
        #[cfg(unix)]
        if let Err(error) = std::fs::remove_file(&files.socket) {
            tracing::debug!(%error, "socket already gone");
        }
        // Connections send Goodbye{Shutdown} and close.
        shared.stop.cancel();
        shared.conns.close();
        if shared.kernel.is_shutting_down() {
            shared.kernel.deps.mcp_servers.calls.drain().await;
        } else {
            shared.kernel.shutdown().await;
        }
        let grace = shared.opts.shutdown_grace;
        if tokio::time::timeout(grace, shared.conns.wait())
            .await
            .is_err()
        {
            tracing::warn!(
                ?grace,
                open = shared.conns.len(),
                "connections did not close in time"
            );
        }
        shared.requests.close();
        if tokio::time::timeout(grace, shared.requests.wait())
            .await
            .is_err()
        {
            tracing::warn!(
                ?grace,
                in_flight = shared.requests.len(),
                "requests still running at exit"
            );
        }
        tracing::info!(
            accepted = shared.metrics.accepted.load(Ordering::Relaxed),
            requests = shared.metrics.requests.load(Ordering::Relaxed),
            "server stopped"
        );
        #[cfg(windows)]
        let files = win.close_listener().await?;
        if let Some(children) = &files.lock.children {
            let _ = tokio::time::timeout(CHILDREN_FLUSH, children.flush()).await;
        }
        Ok(InstanceHold { _files: files })
    }
}

#[cfg(unix)]
type AcceptedStream = Stream;
#[cfg(windows)]
type AcceptedStream = (Stream, u64);

#[cfg(unix)]
async fn accept_next(listener: &mut Listener) -> std::io::Result<AcceptedStream> {
    listener.accept().await.map(|(stream, _addr)| stream)
}

#[cfg(windows)]
async fn accept_next(win: &mut WinStartOwner) -> std::io::Result<AcceptedStream> {
    win.listener_mut()
        .ok_or_else(|| std::io::Error::other("no listener"))?
        .accept()
        .await
}

#[cfg(any(unix, windows))]
fn accept(shared: &Arc<Shared>, accepted: AcceptedStream) {
    if shared.metrics.connections.load(Ordering::Relaxed)
        >= u64::try_from(shared.opts.max_connections).unwrap_or(u64::MAX)
    {
        tracing::warn!(
            limit = shared.opts.max_connections,
            "connection limit reached; refusing"
        );
        return;
    }
    let id = shared.next_conn.fetch_add(1, Ordering::Relaxed);
    let guard = ConnGuard::new(&shared.metrics);
    #[cfg(unix)]
    let fut = conn::serve(Arc::clone(shared), accepted, id, guard);
    #[cfg(windows)]
    let fut = conn::serve(Arc::clone(shared), accepted.0, id, guard, accepted.1);
    shared.conns.spawn(fut);
}

#[cfg(test)]
#[cfg(windows)]
mod win_tests {
    use super::*;

    fn assert_published_token_eq(read: &str, expected: &str) {
        assert!(read == expected, "published token mismatch");
    }

    #[test]
    fn verified_run_dir_stays_pinned_against_rename() {
        let d = crate::test_tempdir::tempdir().unwrap();
        let r = d.path().join("run");
        let _pin = prepare_and_pin_home_and_run(d.path(), &r).unwrap();
        assert!(std::fs::rename(&r, d.path().join("run-moved")).is_err());
        let hh = fleet_core::win_fs::open_dir_walk_no_follow(d.path()).unwrap();
        let other = crate::win_fs::create_private_dir(&d.path().join("other-run")).unwrap();
        let mm = pin_run_dir_under(&hh, "run".as_ref(), &other, &r).unwrap_err();
        assert!(mm.to_string().contains("run dir handle mismatch"), "{mm}");
        let nested = d.path().join("mid/home");
        let _ = prepare_and_pin_home_and_run(&nested, &nested.join("run")).unwrap();
        let _ = crate::win_fs::open_existing_private_dir(&d.path().join("mid")).unwrap();
        let plain = d.path().join("plain");
        std::fs::create_dir(&plain).unwrap();
        let pe = crate::win_fs::create_private_intermediate_dir(&hh, "plain".as_ref()).unwrap_err();
        let denied = pe.kind() == std::io::ErrorKind::PermissionDenied;
        assert!(denied && crate::win_fs::open_existing_private_dir(&plain).is_err());
    }

    #[tokio::test]
    async fn acquire_busy_foreign_run_dir_retries_and_names_dir() {
        let d = crate::test_tempdir::tempdir().unwrap();
        let paths = crate::config::Paths::new(d.path());
        std::fs::create_dir(&paths.run_dir).unwrap();
        let busy = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
        let t0 = std::time::Instant::now();
        let msg = InstanceLock::acquire(&paths).await.unwrap_err().to_string();
        let dt = t0.elapsed();
        assert!(msg.contains("in use by another process") && msg.contains("run"));
        assert!(dt >= Duration::from_millis(200) && dt < Duration::from_secs(2));
        drop(busy);
        drop(InstanceLock::acquire(&paths).await.unwrap());
    }

    #[tokio::test]
    async fn interrupted_shared_session_move_sets_shared_unknown() {
        use std::os::windows::io::AsHandle as _;
        let d = crate::test_tempdir::tempdir().unwrap();
        let paths = crate::config::Paths::new(d.path());
        files::ensure_run_dir(&paths.run_dir).unwrap();
        let old = paths
            .run_dir
            .join(".fleet-move-old-shared-session-0123456789abcdef");
        std::fs::write(&old, b"4294967289 1\n").unwrap();
        let info = fleet_protocol::DaemonInfo {
            pid: std::process::id(),
            version: "t".into(),
            started_at: fleet_core::Timestamp::now(),
            build: None,
        };
        let (me, other) = (std::process::id(), u32::MAX - 7);
        let h = fleet_core::win_ipc_acl::verify_process_same_user_access(me, 0x0010_1000).unwrap();
        let no = std::sync::atomic::AtomicBool::new(false);
        for _ in 0..2 {
            let lock = InstanceLock::acquire(&paths).await.unwrap();
            let (_l, _f, _t, mut s) = Server::publish_ipc(&paths, &info, None, lock)
                .await
                .unwrap();
            (s.daemon, s.shared_before_started) = (peer::DaemonSession::Leads(other), vec![]);
            let cls = peer::classify_windows_blocking(
                Some(me),
                Some(h.as_handle()),
                other,
                Some(false),
                &s,
                &no,
            );
            let rec = std::fs::read_to_string(paths.run_dir.join("shared-session")).unwrap();
            assert!(!old.exists() && s.shared_unknown && cls == peer::PeerClass::Uncertain);
            assert!(rec.lines().any(|line| line == "unknown leader"));
        }
    }

    #[tokio::test]
    async fn fresh_verbatim_home_acquires_instance_lock() {
        let d = crate::test_tempdir::tempdir().unwrap();
        let v = PathBuf::from(format!(r"\\?\{}", d.path().display()));
        let paths = crate::config::Paths::new(&v);
        let lock = InstanceLock::acquire(&paths).await.unwrap();
        let pipe = lock.pipe_path().to_path_buf();
        let info = fleet_protocol::DaemonInfo {
            pid: std::process::id(),
            version: "test".into(),
            started_at: fleet_core::Timestamp::now(),
            build: None,
        };
        let (_listener, files, token, _sessions) = Server::publish_ipc(&paths, &info, None, lock)
            .await
            .unwrap();
        assert_published_token_eq(&std::fs::read_to_string(&paths.token).unwrap(), &token);
        let p = std::panic::catch_unwind(|| assert_published_token_eq("dummy-r", "dummy-e"))
            .unwrap_err();
        let t = *p.downcast_ref::<&str>().unwrap();
        assert!(!t.contains("dummy-r") && !t.contains("dummy-e"));
        let disc: Discovery =
            serde_json::from_slice(&std::fs::read(&paths.discovery).unwrap()).unwrap();
        assert_eq!(disc.socket, pipe);
        drop(files);
        assert!(!paths.discovery.exists());
    }

    #[tokio::test]
    async fn live_pipe_skips_staging_sweep() {
        let d = crate::test_tempdir::tempdir().unwrap();
        let paths = crate::config::Paths::new(d.path());
        let lock = InstanceLock::acquire(&paths).await.unwrap();
        let pipe = lock.pipe_path().to_path_buf();
        drop(lock);
        let _listener = win_pipe::WinPipeListener::bind(pipe).unwrap();
        let staged = paths.run_dir.join(".fleet-stage-live");
        std::fs::write(&staged, b"keep").unwrap();
        let err = InstanceLock::acquire(&paths).await.unwrap_err();
        assert!(matches!(err, ServerError::AlreadyRunning { .. }), "{err:?}");
        assert!(staged.exists());
    }

    #[tokio::test]
    async fn stored_pipe_blocked_rotates_and_already_running_avoids_pipe_name_file() {
        use std::io::{Error, ErrorKind as K};
        // Holding `fleetd.lock` before `run/pipe-name` exists reports the lock file, not `run/pipe-name`.
        let (d0, d1) = (
            crate::test_tempdir::tempdir().unwrap(),
            crate::test_tempdir::tempdir().unwrap(),
        );
        let (p0, p1) = (
            crate::config::Paths::new(d0.path()),
            crate::config::Paths::new(d1.path()),
        );
        files::ensure_run_dir(&p0.run_dir).unwrap();
        let rh = crate::win_fs::open_existing_private_dir(&p0.run_dir).unwrap();
        let held =
            fleet_core::win_ipc_acl::open_private_file_in_dir(&rh, "fleetd.lock".as_ref(), true)
                .unwrap();
        held.try_lock().unwrap();
        let ar = InstanceLock::acquire(&p0).await.unwrap_err();
        assert!(
            matches!(ar, ServerError::AlreadyRunning { ref socket } if socket != &p0.pipe_name)
        );
        drop(held);

        // Once `run/pipe-name` exists, lock contention reports the real pipe path.
        let lock0 = InstanceLock::acquire(&p0).await.unwrap();
        let ar2 = InstanceLock::acquire(&p0).await.unwrap_err();
        assert!(
            matches!(ar2, ServerError::AlreadyRunning { ref socket } if socket == lock0.pipe_path())
        );
        drop(lock0);

        // Probe `PermissionDenied` rotates `run/pipe-name`; `WouldBlock` refuses and names `run/pipe-name`.
        let first = InstanceLock::acquire(&p1).await.unwrap();
        let old = first.pipe_path().to_path_buf();
        drop(first);
        let rot = InstanceLock::acquire_with_probe_hook(&p1, |_| {
            Err(Error::new(K::PermissionDenied, "other"))
        })
        .await
        .unwrap();
        let after = rot.pipe_path().to_path_buf();
        assert_ne!(after, old);
        assert_eq!(
            std::fs::read(&p1.pipe_name).unwrap(),
            after.to_string_lossy().as_bytes()
        );
        drop(rot);
        let busy =
            InstanceLock::acquire_with_probe_hook(&p1, |_| Err(Error::new(K::WouldBlock, "busy")))
                .await
                .unwrap_err();
        assert!(busy.to_string().contains("run/pipe-name"), "{busy}");
        assert_eq!(
            std::fs::read(&p1.pipe_name).unwrap(),
            after.to_string_lossy().as_bytes()
        );

        // First-instance `bind` `ERROR_ACCESS_DENIED` while holding the lock rotates `run/pipe-name` and binds.
        let lock = InstanceLock::acquire(&p1).await.unwrap();
        let cur = lock.pipe_path().to_path_buf();
        let _blocker = win_pipe::WinPipeListener::bind(cur.clone()).unwrap();
        let info = fleet_protocol::DaemonInfo {
            pid: std::process::id(),
            version: "test".into(),
            started_at: fleet_core::Timestamp::now(),
            build: None,
        };
        let (_l, files, _t, _s) = Server::publish_ipc(&p1, &info, None, lock).await.unwrap();
        assert_ne!(files.socket, cur);
        assert_eq!(
            std::fs::read(&p1.pipe_name).unwrap(),
            files.socket.to_string_lossy().as_bytes()
        );
        let disc: Discovery =
            serde_json::from_slice(&std::fs::read(&p1.discovery).unwrap()).unwrap();
        assert_eq!(disc.socket, files.socket);
        let lp = p1.run_dir.join("fleetd.lock");
        let rd = fleet_core::win_ipc_acl::open_private_read(&lp).unwrap();
        assert!(
            !fleet_core::win_ipc_acl::try_lock_range(
                &rd,
                fleet_core::win_ipc_acl::LOCK_MARKER_OFFSET,
                fleet_core::win_ipc_acl::LOCK_MARKER_LEN,
                false,
            )
            .unwrap()
        );
        let raw = fleet_core::win_ipc_acl::read_lock_holder_bytes(&rd)
            .unwrap()
            .unwrap();
        let holder = fleet_core::win_ipc_acl::LockHolder::parse(&raw).unwrap();
        assert_eq!(Path::new(&holder.pipe), files.socket.as_path());
        assert_eq!(
            std::fs::remove_file(&p1.pipe_name)
                .unwrap_err()
                .raw_os_error(),
            Some(32)
        );
    }

    #[tokio::test]
    async fn bind_rotation_only_runs_for_first_instance_anchor_denial() {
        use win_pipe::{BindError, BindStage as S};
        let d = crate::test_tempdir::tempdir().unwrap();
        let p = crate::config::Paths::new(d.path());
        let info = fleet_protocol::DaemonInfo {
            pid: std::process::id(),
            version: "test".into(),
            started_at: fleet_core::Timestamp::now(),
            build: None,
        };
        let cur = InstanceLock::acquire(&p).await.unwrap().pipe.clone();
        let read = || std::fs::read(&p.pipe_name).unwrap();
        let e5 = |st| BindError(st, std::io::Error::from_raw_os_error(5));
        let s = [
            S::Descriptor,
            S::AnchorSelfConnect,
            S::AnchorDisconnect,
            S::StandbyCreate,
        ];
        for stage in s {
            let (lock, mut calls) = (InstanceLock::acquire(&p).await.unwrap(), 0usize);
            let err = Server::publish_ipc_with(&p, &info, None, lock, |_| {
                calls += 1;
                Err(e5(stage))
            })
            .await
            .unwrap_err();
            assert!(matches!(err, ServerError::Io { .. }) && calls == 1);
            assert_eq!(read(), cur.to_string_lossy().as_bytes());
        }
        // Failed second bind rolls back replacement run/pipe-name and invalidates fleetd.lock.
        let (lock, mut fail_calls) = (InstanceLock::acquire(&p).await.unwrap(), 0usize);
        let err = Server::publish_ipc_with(&p, &info, None, lock, |_| {
            fail_calls += 1;
            Err(e5(S::AnchorCreate))
        })
        .await
        .unwrap_err();
        assert!(matches!(err, ServerError::Io { .. }) && fail_calls == 2);
        assert!(!p.pipe_name.exists());
        assert_eq!(
            std::fs::read(p.run_dir.join("fleetd.lock")).unwrap().len(),
            0
        );

        let (lock, mut calls) = (InstanceLock::acquire(&p).await.unwrap(), 0usize);
        let (_l, f, _t, _s) = Server::publish_ipc_with(&p, &info, None, lock, |pipe| {
            calls += 1;
            match calls {
                1 => Err(e5(S::AnchorCreate)),
                _ => win_pipe::WinPipeListener::bind(pipe),
            }
        })
        .await
        .unwrap();
        assert!(calls == 2 && f.socket != cur && read() == f.socket.to_string_lossy().as_bytes());
    }

    #[tokio::test]
    async fn instance_lock_marks_startup_ownership_and_verifies_pinned_pipe_name() {
        use fleet_core::win_ipc_acl::{
            FULL_LOCK_PROBE_LEN, FULL_LOCK_PROBE_OFFSET, INSTANCE_MARKER_LEN,
            INSTANCE_MARKER_OFFSET, LOCK_MARKER_LEN, LOCK_MARKER_OFFSET, open_private_read,
            try_lock_range, unlock_range,
        };
        let d = crate::test_tempdir::tempdir().unwrap();
        let p = crate::config::Paths::new(d.path());
        let lp = p.run_dir.join("fleetd.lock");

        // During startup before holder publication, byte 4097 is locked while 4096 and 4098 are free.
        let lp_hook = lp.clone();
        let lock = InstanceLock::acquire_with_sweep_hook(&p, move || {
            let rd = open_private_read(&lp_hook).unwrap();
            assert!(
                !try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap()
            );
            assert!(try_lock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false).unwrap());
            unlock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN).unwrap();
            assert!(
                try_lock_range(&rd, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN, false).unwrap()
            );
            unlock_range(&rd, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN).unwrap();
        })
        .await
        .unwrap();
        let rd = open_private_read(&lp).unwrap();
        assert!(!try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap());
        assert!(!try_lock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false).unwrap());
        assert!(try_lock_range(&rd, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN, false).unwrap());
        unlock_range(&rd, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN).unwrap();
        // Teardown revokes readiness (4096) before unpinning run/pipe-name, then unlocks 4097.
        let mut lock = lock;
        let mut checked = false;
        lock.teardown_windows(|| {
            assert!(try_lock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false).unwrap());
            unlock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN).unwrap();
            assert!(
                !try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap()
            );
            assert_eq!(
                std::fs::remove_file(&p.pipe_name)
                    .unwrap_err()
                    .raw_os_error(),
                Some(32)
            );
            checked = true;
        });
        assert!(checked);
        assert!(try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap());
        unlock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN).unwrap();
        drop((rd, lock));

        // Replacing run/pipe-name between initial read and pin fails verification on the pinned handle.
        let pf = p.pipe_name.clone();
        let err = InstanceLock::acquire_with_probe_hook(&p, move |_| {
            let other = win_pipe::generate_pipe_path();
            files::write_atomic(&pf, other.to_string_lossy().as_bytes(), 0o600).unwrap();
            Ok(false)
        })
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                ServerError::Io { ref source, .. }
                    if source.kind() == std::io::ErrorKind::PermissionDenied
            ),
            "{err:?}"
        );

        let bad_path = p.run_dir.join("bad-pipe-name");
        files::write_atomic(&bad_path, b"not-a-pipe", 0o600).unwrap();
        let bad_file = open_private_read(&bad_path).unwrap();
        assert!(read_pinned_pipe_name(&bad_file).is_err());
    }

    #[tokio::test]
    async fn cancelling_publish_during_pipe_rotation_rolls_back_lock_and_pipe_name() {
        use std::sync::mpsc::sync_channel;
        use std::time::Duration;
        use win_pipe::{BindError, BindStage};

        let d = crate::test_tempdir::tempdir().unwrap();
        let p = crate::config::Paths::new(d.path());
        let info = fleet_protocol::DaemonInfo {
            pid: std::process::id(),
            version: "test".into(),
            started_at: fleet_core::Timestamp::now(),
            build: None,
        };
        let lock = InstanceLock::acquire(&p).await.unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = sync_channel(1);
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();

        let p_task = p.clone();
        let task = tokio::spawn(async move {
            Server::publish_ipc_with_hooks(
                &p_task,
                &info,
                None,
                lock,
                |_| {
                    Err(BindError(
                        BindStage::AnchorCreate,
                        std::io::Error::from_raw_os_error(5),
                    ))
                },
                Some(Box::new(move || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })),
                Some(dropped_tx),
                None,
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(p.pipe_name.exists());
        task.abort();
        let _ = task.await;
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .unwrap()
            .unwrap();

        assert!(!p.pipe_name.exists(), "replacement run/pipe-name remained");
        assert_eq!(
            std::fs::read(p.run_dir.join("fleetd.lock")).unwrap().len(),
            0,
            "fleetd.lock holder record was not truncated"
        );
    }

    #[tokio::test]
    async fn cancelling_ready_pipe_rotation_offloads_rollback_from_async_worker() {
        use std::future::Future as _;
        use std::sync::mpsc::sync_channel;
        use std::task::{Context, Poll, Wake, Waker};
        use std::time::Duration;
        use win_pipe::{BindError, BindStage};

        struct NotifyWaker(tokio::sync::Notify);
        impl Wake for NotifyWaker {
            fn wake(self: Arc<Self>) {
                self.0.notify_one();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.notify_one();
            }
        }

        let d = crate::test_tempdir::tempdir().unwrap();
        let p = crate::config::Paths::new(d.path());
        let info = fleet_protocol::DaemonInfo {
            pid: std::process::id(),
            version: "test".into(),
            started_at: fleet_core::Timestamp::now(),
            build: None,
        };
        let lock = InstanceLock::acquire(&p).await.unwrap();
        let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = sync_channel(1);
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let mut fut = Box::pin(Server::publish_ipc_with_hooks(
            &p,
            &info,
            None,
            lock,
            |_| {
                Err(BindError(
                    BindStage::AnchorCreate,
                    std::io::Error::from_raw_os_error(5),
                ))
            },
            Some(Box::new(move || {
                reached_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })),
            Some(dropped_tx),
            None,
        ));

        let wake = Arc::new(NotifyWaker(tokio::sync::Notify::new()));
        let notified = wake.0.notified();
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));

        tokio::time::timeout(Duration::from_secs(5), reached_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(p.pipe_name.exists());
        release_tx.send(()).unwrap();

        // Wait until spawn_blocking stores the ready PendingPipeRotation into JoinHandle.
        tokio::time::timeout(Duration::from_secs(5), notified)
            .await
            .unwrap();
        assert!(p.pipe_name.exists());

        // Drop the future on this async worker before polling the ready JoinHandle.
        let cancel_tid = std::thread::current().id();
        drop(fut);

        let rollback_tid = tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(
            rollback_tid, cancel_tid,
            "PendingPipeRotation::drop ran rollback inline on the cancelling async worker"
        );
        assert!(!p.pipe_name.exists(), "replacement run/pipe-name remained");
        assert_eq!(
            std::fs::read(p.run_dir.join("fleetd.lock")).unwrap().len(),
            0,
            "fleetd.lock holder record was not truncated"
        );
    }

    #[test]
    fn dropping_pending_pipe_rotation_on_shutdown_runtime_runs_rollback_before_unlock() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let d = crate::test_tempdir::tempdir().unwrap();
        let p = crate::config::Paths::new(d.path());
        let lock = rt.block_on(InstanceLock::acquire(&p)).unwrap();
        let fresh = win_pipe::generate_pipe_path();
        let (dropped_tx, mut dropped_rx) = tokio::sync::oneshot::channel();
        let pending = rotate_pipe_name_blocking(
            lock,
            &p.run_dir,
            &p.pipe_name,
            &fresh,
            None,
            Some(dropped_tx),
        )
        .unwrap();
        assert!(p.pipe_name.exists());
        assert_ne!(
            std::fs::metadata(p.run_dir.join("fleetd.lock"))
                .unwrap()
                .len(),
            0
        );

        let handle = rt.handle().clone();
        rt.shutdown_background();
        let drop_tid = std::thread::current().id();
        {
            let _entered = handle.enter();
            drop(pending);
        }

        assert_eq!(dropped_rx.try_recv().unwrap(), drop_tid);
        assert!(!p.pipe_name.exists(), "replacement run/pipe-name remained");
        assert_eq!(
            std::fs::read(p.run_dir.join("fleetd.lock")).unwrap().len(),
            0,
            "fleetd.lock holder record was not truncated"
        );
    }

    #[tokio::test]
    async fn pending_pipe_rotation_holds_payload_lock_through_commit_and_rollback() {
        use fleet_core::win_ipc_acl as acl;
        use std::io::{Read as _, Seek as _, SeekFrom};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
            mpsc::sync_channel,
        };

        struct PollerGuard {
            stop: Arc<AtomicBool>,
            handle: Option<std::thread::JoinHandle<Option<Vec<u8>>>>,
        }
        impl PollerGuard {
            fn join(mut self) -> Option<Vec<u8>> {
                self.handle
                    .take()
                    .expect("poller handle present")
                    .join()
                    .unwrap()
            }
        }
        impl Drop for PollerGuard {
            fn drop(&mut self) {
                self.stop.store(true, Ordering::Release);
                if let Some(handle) = self.handle.take() {
                    let _ = handle.join();
                }
            }
        }

        let d1 = crate::test_tempdir::tempdir().unwrap();
        let p1 = crate::config::Paths::new(d1.path());
        let lock1 = InstanceLock::acquire(&p1).await.unwrap();
        let fresh1 = win_pipe::generate_pipe_path();
        let pending1 =
            rotate_pipe_name_blocking(lock1, &p1.run_dir, &p1.pipe_name, &fresh1, None, None)
                .unwrap();
        let lock_path1 = p1.run_dir.join("fleetd.lock");
        let probe1 = acl::open_private_read(&lock_path1).unwrap();
        assert!(
            !acl::try_lock_range(
                &probe1,
                acl::LOCK_HOLDER_OFFSET,
                acl::LOCK_HOLDER_LEN,
                false
            )
            .unwrap(),
            "payload lock must stay exclusive while PendingPipeRotation is live"
        );
        assert!(
            !acl::try_lock_range(
                &probe1,
                acl::INSTANCE_MARKER_OFFSET,
                acl::INSTANCE_MARKER_LEN,
                false,
            )
            .unwrap(),
            "instance marker must remain held while PendingPipeRotation is live"
        );

        let committed = pending1.commit().expect("commit returns rotated lock");
        assert!(
            acl::try_lock_range(
                &probe1,
                acl::LOCK_HOLDER_OFFSET,
                acl::LOCK_HOLDER_LEN,
                false
            )
            .unwrap(),
            "commit must release payload lock after bind succeeds"
        );
        let mut committed_bytes = Vec::new();
        (&probe1).seek(SeekFrom::Start(0)).unwrap();
        (&probe1).read_to_end(&mut committed_bytes).unwrap();
        let _ = acl::unlock_range(&probe1, acl::LOCK_HOLDER_OFFSET, acl::LOCK_HOLDER_LEN);
        let parsed = acl::LockHolder::parse(&committed_bytes)
            .expect("committed lock holder payload must parse");
        assert_eq!(parsed.pipe, fresh1.to_string_lossy());
        drop(probe1);
        drop(committed);

        let d2 = crate::test_tempdir::tempdir().unwrap();
        let p2 = crate::config::Paths::new(d2.path());
        let lock2 = InstanceLock::acquire(&p2).await.unwrap();
        let fresh2 = win_pipe::generate_pipe_path();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let pending2 = rotate_pipe_name_blocking(
            lock2,
            &p2.run_dir,
            &p2.pipe_name,
            &fresh2,
            None,
            Some(dropped_tx),
        )
        .unwrap();
        let lock_path2 = p2.run_dir.join("fleetd.lock");
        let (poller_active_tx, poller_active_rx) = sync_channel(1);
        let poller_stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&poller_stop);
        let probe_path = lock_path2.clone();
        let poller = std::thread::spawn(move || {
            let probe = acl::open_private_read(&probe_path).unwrap();
            let mut active_tx = Some(poller_active_tx);
            let worker_deadline = std::time::Instant::now() + Duration::from_secs(10);
            while !worker_stop.load(Ordering::Acquire)
                && std::time::Instant::now() < worker_deadline
            {
                if acl::try_lock_range(&probe, acl::LOCK_HOLDER_OFFSET, acl::LOCK_HOLDER_LEN, false)
                    .unwrap()
                {
                    let mut bytes = Vec::new();
                    (&probe).seek(SeekFrom::Start(0)).unwrap();
                    (&probe).read_to_end(&mut bytes).unwrap();
                    let _ =
                        acl::unlock_range(&probe, acl::LOCK_HOLDER_OFFSET, acl::LOCK_HOLDER_LEN);
                    return Some(bytes);
                }
                if let Some(tx) = active_tx.take() {
                    let _ = tx.send(());
                }
                std::thread::yield_now();
            }
            None
        });
        let poller_guard = PollerGuard {
            stop: poller_stop,
            handle: Some(poller),
        };

        poller_active_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("status poller observed exclusive payload lock");
        drop(pending2);
        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .unwrap()
            .unwrap();
        let observed = poller_guard
            .join()
            .expect("status poller acquired payload lock before deadline");
        assert!(
            observed.is_empty(),
            "rollback must truncate fleetd.lock before releasing payload lock, saw {} bytes",
            observed.len()
        );
        assert!(!p2.pipe_name.exists(), "replacement run/pipe-name remained");
        assert_eq!(std::fs::read(&lock_path2).unwrap().len(), 0);
    }

    #[tokio::test]
    async fn finalize_ipc_rollback_reopen_permissions_and_relative_errors() {
        use files::lock_holder_write_guard as wguard;
        use fleet_core::win_fs::open_dir_walk_no_follow as open_dir;
        use fleet_core::win_ipc_acl as acl;
        use std::io::{Error, ErrorKind};
        use win_pipe::{BindError, BindStage};

        let d = crate::test_tempdir::tempdir().unwrap();
        let p = crate::config::Paths::new(d.path());
        let h = d.path().to_string_lossy();
        let info = fleet_protocol::DaemonInfo {
            pid: 1,
            version: "t".into(),
            started_at: fleet_core::Timestamp::now(),
            build: None,
        };
        let deny = || BindError(BindStage::AnchorCreate, Error::from_raw_os_error(5));
        let lp = p.run_dir.join("fleetd.lock");
        let (ho, hl) = (acl::LOCK_HOLDER_OFFSET, acl::LOCK_HOLDER_LEN);
        let lock = InstanceLock::acquire(&p).await.unwrap();
        let rd = acl::open_private_read(&lp).unwrap();
        assert!(acl::try_lock_range(&rd, ho, hl, false).unwrap());
        let busy = wguard(&p.run_dir, &lock.file, Duration::ZERO)
            .err()
            .unwrap();
        let _ = acl::unlock_range(&rd, ho, hl);
        drop(rd);
        let rot = Server::publish_ipc_with(&p, &info, None, lock, |_| Err(deny())).await;
        for e in [&busy, &rot.unwrap_err()] {
            assert!(!e.to_string().contains(&*h) && !format!("{e:?}").contains(&*h));
        }
        let already = ServerError::AlreadyRunning { socket: lp.clone() }.to_string();
        assert!(already.contains("another fleetd is already running") && !already.contains(&*h));
        let (mut calls, lock) = (0usize, InstanceLock::acquire(&p).await.unwrap());
        let err = Server::publish_ipc_with(&p, &info, None, lock, |pipe| {
            calls += 1;
            if calls == 1 {
                return Err(deny());
            }
            std::fs::create_dir(&p.discovery).unwrap();
            win_pipe::WinPipeListener::bind(pipe)
        })
        .await;
        assert!(matches!(err, Err(ServerError::Io { .. })) && calls == 2 && !p.pipe_name.exists());
        assert_eq!(std::fs::read(&lp).unwrap(), b"");
        std::fs::remove_dir(&p.discovery).unwrap();
        std::fs::create_dir(&p.pipe_name).unwrap();
        let pe = InstanceLock::acquire(&p).await.unwrap_err();
        assert!(!pe.to_string().contains(&*h) && !format!("{pe:?}").contains(&*h));
        std::fs::remove_dir(&p.pipe_name).unwrap();
        let hh = open_dir(&p.home).unwrap();
        let rh = open_dir(&p.run_dir).unwrap();
        let lf = std::ffi::OsStr::new("run");
        pin_run_dir_under(&hh, lf, &rh, &p.run_dir).unwrap();
        crate::win_fs::test_apply_sddl(&p.run_dir, "D:(A;;FA;;;WD)", true);
        let perm_err = pin_run_dir_under(&hh, lf, &rh, &p.run_dir).unwrap_err();
        let pd = ErrorKind::PermissionDenied;
        assert!(matches!(perm_err, ServerError::Io { ref source, .. } if source.kind() == pd));
    }

    #[tokio::test]
    async fn sessions_at_start_failure_rolls_back_rotated_startup_and_restarts() {
        use fleet_core::win_ipc_acl as acl;
        use std::io::Error;
        use tokio::{sync::oneshot, time::timeout};
        use win_pipe::{BindError, BindStage, WinPipeListener};
        type Hook = Box<dyn FnOnce() -> std::io::Result<()> + Send>;
        let d = crate::test_tempdir::tempdir().unwrap();
        let (p, wait) = (crate::config::Paths::new(d.path()), Duration::from_secs(5));
        let async_tid = std::thread::current().id();
        let info = fleet_protocol::DaemonInfo {
            pid: 1,
            version: "t".into(),
            started_at: fleet_core::Timestamp::now(),
            build: None,
        };
        let deny = || BindError(BindStage::AnchorCreate, Error::from_raw_os_error(5));
        let clean = || {
            let no_start = !p.run_dir.join("starting.json").exists();
            assert!(
                !p.discovery.exists() && !p.pipe_name.exists() && !p.token.exists() && no_start
            );
            assert_eq!(std::fs::read(p.run_dir.join("fleetd.lock")).unwrap(), b"");
        };
        let rot = || {
            let mut c = 0usize;
            move |pipe| {
                c += 1;
                if c == 1 {
                    return Err(deny());
                }
                WinPipeListener::bind(pipe)
            }
        };
        let watch = |l: &InstanceLock| {
            let (tx, rx) = oneshot::channel();
            ROLLBACK_HOOKS.lock().push((*l.instance_id.as_bytes(), tx));
            rx
        };
        let lock = InstanceLock::acquire(&p).await.unwrap();
        let (disc, rb_rx) = (p.discovery.clone(), watch(&lock));
        let h: Hook = Box::new(move || {
            assert!(disc.exists());
            Err(Error::other("sessions failure"))
        });
        let err =
            Server::publish_ipc_with_hooks(&p, &info, None, lock, rot(), None, None, Some(h)).await;
        assert!(matches!(err, Err(ServerError::Io { .. })));
        let rb = rb_rx.await.unwrap();
        assert!(rb.0 != async_tid && rb.1);
        clean();
        let l2 = InstanceLock::acquire(&p).await.unwrap();
        let s2 = Server::publish_ipc(&p, &info, None, l2).await.unwrap();
        assert!(p.discovery.exists() && p.pipe_name.exists());
        drop(s2);
        // Cancel after finalize_ipc succeeds on the blocking worker still rolls back and restarts.
        let (ent_tx, ent_rx) = oneshot::channel();
        let (rel_tx, rel_rx) = std::sync::mpsc::sync_channel(1);
        let (p_t, info_t, disc2, bind2) = (p.clone(), info.clone(), p.discovery.clone(), rot());
        let lock3 = InstanceLock::acquire(&p).await.unwrap();
        let rb2_rx = watch(&lock3);
        let task = tokio::spawn(async move {
            let h: Hook = Box::new(move || {
                assert!(disc2.exists());
                ent_tx.send(()).unwrap();
                rel_rx.recv().unwrap();
                Ok(())
            });
            Server::publish_ipc_with_hooks(&p_t, &info_t, None, lock3, bind2, None, None, Some(h))
                .await
        });
        timeout(wait, ent_rx).await.unwrap().unwrap();
        task.abort();
        let _ = task.await;
        rel_tx.send(()).unwrap();
        assert_ne!(timeout(wait, rb2_rx).await.unwrap().unwrap().0, async_tid);
        clean();
        // Non-rotated bind failure offloads drop, removes token, truncates lock, keeps pipe-name.
        let rd_b = |f: &Path| std::fs::read(f).unwrap();
        let lp = p.run_dir.join("fleetd.lock");
        let lock4 = InstanceLock::acquire(&p).await.unwrap();
        let (kept, rb3_rx) = (rd_b(&p.pipe_name), watch(&lock4));
        let bad = |_| Err(BindError(BindStage::AnchorCreate, Error::other("bind")));
        let err = Server::publish_ipc_with(&p, &info, None, lock4, bad).await;
        assert!(matches!(err, Err(ServerError::Io { .. })) && rb3_rx.await.unwrap().0 != async_tid);
        assert!(!p.token.exists() && rd_b(&p.pipe_name) == kept && rd_b(&lp).is_empty());
        // Replaced token stays intact; holder lock timeout skips truncate and still cleans up.
        let (lock5, tok) = (InstanceLock::acquire(&p).await.unwrap(), p.token.clone());
        let rb4 = watch(&lock5);
        let h5: Hook = Box::new(move || {
            files::write_atomic(&tok, b"other", 0o600).unwrap();
            Err(Error::other("sessions"))
        });
        let (ho, hl) = (acl::LOCK_HOLDER_OFFSET, acl::LOCK_HOLDER_LEN);
        let b = WinPipeListener::bind;
        let e5 =
            Server::publish_ipc_with_hooks(&p, &info, None, lock5, b, None, None, Some(h5)).await;
        assert!(e5.is_err() && rb4.await.unwrap().1 && !p.discovery.exists());
        assert!(rd_b(&p.token) == b"other" && rd_b(&lp).is_empty());
        let lock6 = InstanceLock::acquire(&p).await.unwrap();
        let rd = acl::open_private_read(&lp).unwrap();
        assert!(acl::try_lock_range(&rd, ho, hl, false).unwrap());
        let e6 = Server::publish_ipc_with(&p, &info, None, lock6, bad).await;
        assert!(e6.is_err() && !p.token.exists() && !rd_b(&lp).is_empty());
        acl::unlock_range(&rd, ho, hl).unwrap();
        drop(rd);
        let l7 = InstanceLock::acquire(&p).await.unwrap();
        let rb5 = watch(&l7);
        std::fs::create_dir(&p.token).unwrap();
        let e7 = Server::publish_ipc(&p, &info, None, l7).await;
        assert!(e7.is_err() && rb5.await.unwrap().0 != async_tid);
        std::fs::remove_dir(&p.token).unwrap();
        let l5 = InstanceLock::acquire(&p).await.unwrap();
        let s5 = Server::publish_ipc(&p, &info, None, l5).await.unwrap();
        assert!(p.discovery.exists() && p.pipe_name.exists() && p.token.exists());
        drop(s5);
    }

    type FinHook = ([u8; 32], Arc<std::sync::atomic::AtomicBool>);
    static FIN_HOOKS: parking_lot::Mutex<Vec<FinHook>> = parking_lot::Mutex::new(Vec::new());
    pub(super) fn record_fin_entry(id: [u8; 32]) {
        let mut h = FIN_HOOKS.lock();
        if let Some(i) = h.iter().position(|(k, _)| *k == id) {
            h.swap_remove(i)
                .1
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    type RetainedSlot = Arc<parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>>;
    thread_local! {
        static RETAINED_OFFLOAD: std::cell::RefCell<Option<RetainedSlot>> =
            const { std::cell::RefCell::new(None) };
    }
    pub(super) fn maybe_retain_and_panic<R: 'static, F: FnOnce() -> R + Send + 'static>(
        task: F,
    ) -> F {
        if let Some(slot) = RETAINED_OFFLOAD.with(|r| r.borrow_mut().take()) {
            *slot.lock() = Some(Box::new(move || {
                let _ = task();
            }));
            panic!("no threads");
        }
        task
    }

    #[test]
    fn windows_start_shutdown_closes_pipe_before_lock() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::mpsc::sync_channel;
        use tokio::sync::oneshot::error::TryRecvError::Empty;
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let pa = crate::config::Paths::new(tmp.path());
        let wait = Duration::from_secs(5);
        let ts = fleet_core::Timestamp::now();
        let inf =
            serde_json::from_value(serde_json::json!({"pid":1,"version":"t","started_at":ts}))
                .unwrap();
        let mut bld = tokio::runtime::Builder::new_multi_thread();
        bld.worker_threads(1).max_blocking_threads(1).enable_all();
        let rt = bld.build().unwrap();
        let lock = rt.block_on(InstanceLock::acquire(&pa)).unwrap();
        let inst_id = *lock.instance_id.as_bytes();
        let (tx, mut rb_rx) = tokio::sync::oneshot::channel();
        ROLLBACK_HOOKS.lock().push((inst_id, tx));
        let ((otx, orx), (rtx, rrx)) = (sync_channel(1), sync_channel(1));
        let ((btx, brx), mut rrx) = (sync_channel(1), Some(rrx));
        let ((ytx, yrx), fin) = (sync_channel(1), Arc::new(AtomicBool::new(false)));
        FIN_HOOKS.lock().push((inst_id, Arc::clone(&fin)));
        let (p1, h_rt) = (pa.clone(), rt.handle().clone());
        rt.spawn(async move {
            let bnd = move |pipe| {
                let listener = win_pipe::WinPipeListener::bind(pipe)?;
                if let Some(rx) = rrx.take() {
                    let tx = otx.clone();
                    drop(h_rt.spawn_blocking(move || (tx.send(()), rx.recv())));
                    orx.recv_timeout(wait).unwrap();
                }
                let _ = btx.send(());
                Ok(listener)
            };
            let _ =
                Server::publish_ipc_with_hooks(&p1, &inf, None, lock, bnd, None, None, None).await;
        });
        brx.recv_timeout(wait).unwrap();
        rt.spawn(async move {
            let _ = ytx.send(());
        });
        yrx.recv_timeout(wait).unwrap();
        rt.shutdown_timeout(Duration::from_millis(250));
        let _ = rtx.send(());
        let dl = std::time::Instant::now() + wait;
        let closed = loop {
            match rb_rx.try_recv() {
                Ok((_, c)) => break c,
                Err(Empty) if std::time::Instant::now() < dl => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("rollback wait failed: {e:?}"),
            }
        };
        FIN_HOOKS.lock().retain(|(k, _)| *k != inst_id);
        assert_eq!(
            (fin.load(Ordering::SeqCst), closed, pa.discovery.exists()),
            (false, true, false)
        );
    }

    #[tokio::test]
    async fn windows_run_exits_and_offload_fallbacks_close_pipe_before_lock() {
        use tokio::net::windows::named_pipe::ClientOptions;
        use tokio::time::timeout;
        let wait = Duration::from_secs(5);
        let async_tid = std::thread::current().id();
        let mk = |d: PathBuf| async move {
            let p = crate::config::Paths::new(&d);
            let k = crate::test_support::open(
                p.clone(),
                crate::config::DaemonConfig::default(),
                crate::DriverRegistry::new(),
                fleet_proc::Supervisor::new(),
            )
            .await
            .unwrap();
            let lock = InstanceLock::acquire(&p).await.unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel();
            ROLLBACK_HOOKS
                .lock()
                .push((*lock.instance_id.as_bytes(), tx));
            let s = Server::bind_locked(k, ServerOptions::default(), lock)
                .await
                .unwrap();
            (s, rx)
        };
        // 1. Normal exit with connected client closes quickly before releasing lock.
        let d1 = crate::test_tempdir::tempdir().unwrap();
        let (s1, mut rx1) = mk(d1.path().to_path_buf()).await;
        let (p1, stop1) = (s1.socket_path().to_path_buf(), s1.stop_token());
        let run1 = tokio::spawn(s1.run_with_pre_shutdown(std::future::ready(())));
        let _cli1 = fleet_client::Client::connect(&fleet_client::Paths::new(d1.path()))
            .await
            .unwrap();
        let logs = crate::secrets::log_capture::logs();
        let p1_s = p1.to_string_lossy();
        let t0 = std::time::Instant::now();
        stop1.cancel();
        let hold = timeout(wait, run1).await.unwrap().unwrap().unwrap();
        let warned = logs
            .text()
            .lines()
            .any(|l| l.contains("live_at_deadline") && l.contains(p1_s.as_ref()));
        assert!(!warned && t0.elapsed() < Duration::from_secs(2) && rx1.try_recv().is_err());
        assert!(!win_pipe::probe_pipe_is_live(&p1).unwrap());
        drop(hold);
        assert!(timeout(wait, rx1).await.unwrap().unwrap().1);
        // 2. Cancel closes pipe off async worker before releasing lock (with early client).
        let d2 = crate::test_tempdir::tempdir().unwrap();
        let (s2, rx2) = mk(d2.path().to_path_buf()).await;
        let p2 = s2.socket_path().to_path_buf();
        let mut fut = Box::pin(s2.run_with_pre_shutdown(std::future::ready(())));
        tokio::select! {
            _ = &mut fut => panic!("run exited unexpectedly"),
            () = tokio::task::yield_now() => {}
        }
        let _cli = ClientOptions::new().open(&p2).unwrap();
        drop(fut);
        let (tid2, closed2) = timeout(wait, rx2).await.unwrap().unwrap();
        assert!(closed2 && tid2 != async_tid);
        // 3. Panic inside pre_shutdown closes pipe before releasing lock.
        let d3 = crate::test_tempdir::tempdir().unwrap();
        let (s3, rx3) = mk(d3.path().to_path_buf()).await;
        s3.stop_token().cancel();
        let jh = tokio::spawn(s3.run_with_pre_shutdown(async { panic!("boom") }));
        assert!(jh.await.unwrap_err().is_panic());
        assert!(timeout(wait, rx3).await.unwrap().unwrap().1);
        // 4. Offload poll flags: false on panic/no-runtime/queued-drop, true on live worker.
        let polls = Arc::new(parking_lot::Mutex::new(Vec::<bool>::new()));
        let (p_a, ret) = (Arc::clone(&polls), Arc::new(parking_lot::Mutex::new(None)));
        RETAINED_OFFLOAD.with(|r| *r.borrow_mut() = Some(Arc::clone(&ret)));
        offload_or_inline(None, move |poll| p_a.lock().push(poll));
        assert!(ret.lock().is_some() && *polls.lock() == [false]);
        drop(ret.lock().take());
        assert_eq!(*polls.lock(), [false]);
        let no_rt_polls = std::thread::spawn(move || {
            let got = Arc::new(parking_lot::Mutex::new(Vec::<bool>::new()));
            let g1 = Arc::clone(&got);
            offload_or_inline(None, move |poll| g1.lock().push(poll));
            let rt3 = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let h3 = rt3.handle().clone();
            rt3.shutdown_timeout(Duration::ZERO);
            let g2 = Arc::clone(&got);
            offload_or_inline(Some(h3), move |poll| g2.lock().push(poll));
            got.lock().clone()
        })
        .join()
        .unwrap();
        assert_eq!(no_rt_polls, [false, false]);
        let ok_rt = tokio::task::spawn_blocking(move || {
            let rt1 = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let rt2 = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let (id1, id2, h1) = (rt1.handle().id(), rt2.handle().id(), rt1.handle().clone());
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            rt2.block_on(async move {
                offload_or_inline(Some(h1), move |poll| {
                    let _ = tx.send((tokio::runtime::Handle::current().id(), poll));
                });
            });
            let (got, poll) = rx.recv_timeout(wait).unwrap();
            drop((rt2, rt1));
            got == id2 && got != id1 && poll
        })
        .await
        .unwrap();
        assert!(ok_rt);
        // 5. close_listener recovers FilesGuard and closes pipe inline on spawn panic.
        let d5 = crate::test_tempdir::tempdir().unwrap();
        let pa5 = crate::config::Paths::new(d5.path());
        let lock5 = InstanceLock::acquire(&pa5).await.unwrap();
        let pipe5 = win_pipe::generate_pipe_path();
        let lis5 = win_pipe::WinPipeListener::bind(pipe5.clone()).unwrap();
        let files5 = FilesGuard {
            socket: pipe5.clone(),
            discovery: pa5.discovery.clone(),
            mcp_token: pa5.mcp_token.clone(),
            discovery_id: None,
            lock: lock5,
        };
        let mut own5 = WinStartOwner::for_run(lis5, files5);
        let ret5 = Arc::new(parking_lot::Mutex::new(None));
        RETAINED_OFFLOAD.with(|r| *r.borrow_mut() = Some(Arc::clone(&ret5)));
        let got_files = own5.close_listener().await.unwrap();
        assert!(ret5.lock().is_some() && !win_pipe::probe_pipe_is_live(&pipe5).unwrap());
        drop(ret5.lock().take());
        drop(got_files);
        // 6. close_listener keeps FilesGuard/InstanceLock with caller if poll worker times out.
        let d6 = crate::test_tempdir::tempdir().unwrap();
        let pa6 = crate::config::Paths::new(d6.path());
        let lock6 = InstanceLock::acquire(&pa6).await.unwrap();
        let pipe6 = win_pipe::generate_pipe_path();
        let lis6 = win_pipe::WinPipeListener::bind(pipe6.clone()).unwrap();
        let files6 = FilesGuard {
            socket: pipe6.clone(),
            discovery: pa6.discovery.clone(),
            mcp_token: pa6.mcp_token.clone(),
            discovery_id: None,
            lock: lock6,
        };
        let mut own6 = WinStartOwner::for_run(lis6, files6);
        let ((taken_tx, taken_rx), (rel_tx, rel_rx)) = (
            std::sync::mpsc::sync_channel(1),
            std::sync::mpsc::sync_channel(1),
        );
        let got6 = own6
            .close_listener_with(
                Duration::from_millis(20),
                Duration::from_millis(20),
                move || {
                    let _ = taken_tx.send(());
                    let _ = rel_rx.recv_timeout(wait);
                },
            )
            .await
            .unwrap();
        assert!(taken_rx.recv_timeout(wait).is_ok());
        assert!(!win_pipe::probe_pipe_is_live(&pipe6).unwrap());
        assert!(InstanceLock::acquire(&pa6).await.is_err());
        let _ = rel_tx.send(());
        drop(got6);
        assert!(InstanceLock::acquire(&pa6).await.is_ok());
    }
}
