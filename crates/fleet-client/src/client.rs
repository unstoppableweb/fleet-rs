//! [`Client`]: a cheap, cloneable handle to one authenticated connection.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fleet_core::SessionId;
use fleet_core::build_id::BuildMatch;
use fleet_protocol::handshake::{RemoteProof, feature};
use fleet_protocol::response::SessionCreateReceipt;
use fleet_protocol::{
    Auth, ClientCodec, ClientMessage, Codec, CreateSession, Cursor, DaemonInfo, Epoch,
    GoodbyeReason, Hello, MAX_FRAME_LEN, Manifest, Proof, ProtocolRange, Request, RequestBody,
    RequestMeta, ResponseBody, ServerMessage, SessionProof, SubscriptionFilter, Welcome,
};
use futures::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncRead, AsyncWrite};
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{Framed, FramedRead};

use crate::conn::{Raw, Route, Shared, Slot, SubState, read_loop, write_loop};
use crate::error::{ClientError, DisconnectReason, Result};
use crate::options::{ConnectOptions, SpawnOptions};
use crate::paths::Paths;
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
}

impl Connector {
    /// A connector for the daemon owning `paths`.
    #[must_use]
    pub fn new(paths: Paths, options: ConnectOptions) -> Self {
        Self {
            inner: Arc::new(ConnectorInner { paths, options }),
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
    #[cfg_attr(
        not(any(unix, windows)),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "matches the async signature while transport is unimplemented"
        )
    )]
    pub async fn connect(&self) -> Result<Client> {
        let paths = &self.inner.paths;
        let Some(discovery) = paths.read_discovery()? else {
            return Err(ClientError::NotRunning(paths.socket.clone()));
        };
        let token = match paths.read_token() {
            Ok(Some(token)) => Some(token),
            Ok(None) if self.inner.options.session_credential.is_some() => None,
            Ok(None) => return Err(ClientError::NotRunning(paths.socket.clone())),
            Err(error)
                if self.inner.options.session_credential.is_some()
                    && matches!(
                        &error,
                        ClientError::Io { source, .. }
                            if source.kind() == std::io::ErrorKind::PermissionDenied
                    ) =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        #[cfg(unix)]
        {
            let stream = match UnixStream::connect(&discovery.socket).await {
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
            Client::start(
                stream,
                token.as_deref(),
                &self.inner.options,
                Some(self.clone()),
            )
            .await
        }
        #[cfg(windows)]
        {
            let stream =
                connect_named_pipe(&discovery.socket, self.inner.options.handshake_timeout).await?;
            Client::start(
                stream,
                token.as_deref(),
                &self.inner.options,
                Some(self.clone()),
            )
            .await
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = token;
            Err(ClientError::io(
                format!("connect {}", discovery.socket.display()),
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "daemon transport is not implemented on this platform",
                ),
            ))
        }
    }

    /// Connects, starting `fleetd` first when none is running. See
    /// [`SpawnOptions`] and the crate docs for the spawn protocol.
    pub async fn connect_or_spawn(&self, spawn: &SpawnOptions) -> Result<Client> {
        crate::spawn::connect_or_spawn(self, spawn).await
    }
}

/// Validates that the discovery file specifies a local Windows named-pipe path.
#[cfg(windows)]
pub(crate) fn validate_local_pipe_path(path: &std::path::Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt as _;
    const PREFIX: &[u8] = br"\\.\pipe\";
    let invalid = |m| std::io::Error::new(std::io::ErrorKind::InvalidInput, m);
    let units: Vec<u16> = path.as_os_str().encode_wide().collect();
    if units.contains(&0) {
        return Err(invalid("named pipe path contains embedded NUL"));
    }
    let ok = units.len() > PREFIX.len()
        && units[..PREFIX.len()]
            .iter()
            .zip(PREFIX)
            .all(|(&a, &e)| u8::try_from(a).is_ok_and(|b| b.to_ascii_lowercase() == e));
    ok.then_some(())
        .ok_or_else(|| invalid(r"expected local named pipe path under \\.\pipe\"))
}

#[cfg(windows)]
mod win_pipe_auth {
    #![expect(
        unsafe_code,
        reason = "isolated kernel32/advapi32 FFI to verify named-pipe server owner SID"
    )]

    use std::ffi::c_void;
    use std::io;
    use std::mem::size_of;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use std::ptr;

    #[repr(C)]
    struct TokenUser {
        sid: *mut c_void,
        _attributes: u32,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn GetLastError() -> u32;
        fn GetNamedPipeServerProcessId(pipe: *mut c_void, pid: *mut u32) -> i32;
        fn OpenProcess(access: u32, inherit: i32, pid: u32) -> *mut c_void;
    }

    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn OpenProcessToken(proc_h: *mut c_void, access: u32, tok: *mut *mut c_void) -> i32;
        fn GetTokenInformation(
            tok: *mut c_void,
            class: u32,
            info: *mut c_void,
            len: u32,
            ret: *mut u32,
        ) -> i32;
        fn EqualSid(a: *mut c_void, b: *mut c_void) -> i32;
    }

    fn process_user_sid(proc_h: *mut c_void) -> io::Result<Vec<usize>> {
        let mut raw_tok = ptr::null_mut();
        // SAFETY: `proc_h` is a valid process handle and `raw_tok` receives an owned token.
        if unsafe { OpenProcessToken(proc_h, 0x0008, &raw mut raw_tok) } == 0 || raw_tok.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
        let tok = unsafe { OwnedHandle::from_raw_handle(raw_tok) };
        let (h, mut need) = (tok.as_raw_handle(), 0u32);
        // SAFETY: Querying required `TokenUser` (class 1) byte length with a null buffer.
        if unsafe { GetTokenInformation(h, 1, ptr::null_mut(), 0, &raw mut need) } == 0 {
            // SAFETY: Reads thread-local error set by `GetTokenInformation`.
            let err = unsafe { GetLastError() };
            if err != 122 {
                return Err(io::Error::from_raw_os_error(
                    i32::try_from(err).unwrap_or(0),
                ));
            }
        }
        let n = usize::try_from(need).map_err(|_| io::Error::other("token size overflow"))?;
        let mut buf = vec![0usize; n.max(size_of::<TokenUser>()).div_ceil(size_of::<usize>())];
        let len = u32::try_from(buf.len() * size_of::<usize>())
            .map_err(|_| io::Error::other("token len overflow"))?;
        let mut got = 0u32;
        // SAFETY: `buf` is word-aligned for `TokenUser` and writable for `len` bytes.
        if unsafe { GetTokenInformation(h, 1, buf.as_mut_ptr().cast(), len, &raw mut got) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut ok = usize::try_from(got).unwrap_or(0) >= size_of::<TokenUser>();
        if ok {
            // SAFETY: `got >= size_of::<TokenUser>()` in word-aligned `buf`.
            ok = !unsafe { (*buf.as_ptr().cast::<TokenUser>()).sid }.is_null();
        }
        ok.then_some(buf)
            .ok_or_else(|| io::Error::other("invalid TOKEN_USER response"))
    }

    pub(super) fn verify_server_same_user(
        pipe: &tokio::net::windows::named_pipe::NamedPipeClient,
    ) -> io::Result<()> {
        let denied = |m: &'static str| io::Error::new(io::ErrorKind::PermissionDenied, m);
        let mut pid = 0u32;
        // SAFETY: `pipe` owns an open named-pipe client handle and `pid` is writable.
        if unsafe { GetNamedPipeServerProcessId(pipe.as_raw_handle(), &raw mut pid) } == 0
            || pid == 0
        {
            return Err(denied("could not determine named pipe server PID"));
        }
        // SAFETY: `OpenProcess` (`PROCESS_QUERY_LIMITED_INFORMATION` = 0x1000) returns null or an owned handle.
        let raw = unsafe { OpenProcess(0x1000, 0, pid) };
        if raw.is_null() {
            return Err(denied("named pipe server belongs to another user"));
        }
        // SAFETY: `OpenProcess` succeeded and returned an owned process handle.
        let proc_h = unsafe { OwnedHandle::from_raw_handle(raw) };
        let srv = process_user_sid(proc_h.as_raw_handle())
            .map_err(|_| denied("could not verify named pipe server owner"))?;
        // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process.
        let own = process_user_sid(unsafe { GetCurrentProcess() })
            .map_err(|_| denied("could not query current user SID"))?;
        // SAFETY: Both buffers hold validated `TokenUser` structs with non-null SIDs.
        let eq = unsafe {
            EqualSid(
                (*srv.as_ptr().cast::<TokenUser>()).sid,
                (*own.as_ptr().cast::<TokenUser>()).sid,
            )
        };
        (eq != 0)
            .then_some(())
            .ok_or_else(|| denied("named pipe server belongs to another user"))
    }
}

/// Connects to a local Windows named pipe. It retries for a bounded time on
/// `ERROR_PIPE_BUSY`, uses identification-level security quality of service,
/// and verifies that the server process belongs to the current user SID.
#[cfg(windows)]
async fn connect_named_pipe(
    path: &std::path::Path,
    timeout: Duration,
) -> Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;
    use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
    use windows_sys::Win32::Storage::FileSystem::{SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT};

    if let Err(error) = validate_local_pipe_path(path) {
        return Err(ClientError::io(
            format!("connect {}", path.display()),
            error,
        ));
    }
    let deadline = tokio::time::Instant::now() + timeout;
    let mut delay = Duration::from_millis(5);
    loop {
        let mut opts = ClientOptions::new();
        opts.security_qos_flags(SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION);
        match opts.open(path) {
            Ok(client) => {
                win_pipe_auth::verify_server_same_user(&client).map_err(|error| {
                    ClientError::io(format!("verify {}", path.display()), error)
                })?;
                return Ok(client);
            }
            Err(error) if error.raw_os_error().map(i32::cast_unsigned) == Some(ERROR_PIPE_BUSY) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(ClientError::io(
                        format!("connect {}", path.display()),
                        error,
                    ));
                }
                tokio::time::sleep_until((tokio::time::Instant::now() + delay).min(deadline)).await;
                delay = (delay * 2).min(Duration::from_millis(25));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(ClientError::NotRunning(path.to_owned()));
            }
            Err(error) => {
                return Err(ClientError::io(
                    format!("connect {}", path.display()),
                    error,
                ));
            }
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

    /// Performs the handshake over any byte stream and starts the I/O tasks.
    ///
    /// `token` is the daemon's token text as raw bytes (the HMAC key). This
    /// is what the connect functions use after dialing the socket; it is
    /// public for other transports and for tests with in-memory streams.
    pub async fn handshake_over<T>(io: T, token: &[u8], options: &ConnectOptions) -> Result<Self>
    where
        T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::start(io, Some(token), options, None).await
    }

    async fn start<T>(
        io: T,
        token: Option<&[u8]>,
        options: &ConnectOptions,
        connector: Option<Connector>,
    ) -> Result<Self>
    where
        T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let limit = options.handshake_timeout;
        let (framed, welcome) = tokio::time::timeout(limit, handshake(io, token, options))
            .await
            .map_err(|_| ClientError::Timeout {
                method: "handshake",
                after: limit,
            })??;

        // Nothing follows `Welcome` until we speak, so the read buffer is
        // normally empty; carry it over anyway.
        let mut parts = framed.into_parts();
        parts.codec.frames_mut().set_max_frame_len(MAX_FRAME_LEN);
        let (read_half, write_half) = tokio::io::split(parts.io);
        let mut frames = FramedRead::new(read_half, parts.codec);
        *frames.read_buffer_mut() = parts.read_buf;

        let (out, queue) = mpsc::channel(options.outbound_queue.max(1));
        let shared = Shared::new(options.codec, out.downgrade());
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
            }),
            timeout: options.request_timeout,
        })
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
                "the daemon does not support --allow-unrelated-history; install the new build and run `fleet daemon restart`",
            )));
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
                        "the daemon lacks send_turn.options for if_state/steer; rebuild and restart fleetd",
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
                        "the daemon cannot enforce if_busy for sends; rebuild and restart fleetd",
                    )
                    .with_unsupported_feature(
                        fleet_protocol::handshake::feature::QUEUED_TURN_REPLIES,
                    ),
                ));
            }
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

/// `Hello` -> `Challenge` -> `Auth` -> `Welcome`, with the 64 KiB pre-auth
/// frame cap. Any decode failure before `Welcome` is fatal.
async fn handshake<T>(
    io: T,
    token: Option<&[u8]>,
    options: &ConnectOptions,
) -> Result<(Framed<T, ClientCodec>, Welcome)>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let mut framed = Framed::new(io, ClientCodec::pre_auth(options.codec));
    let mut client = options.client.clone();
    if options.remote.is_some() {
        client.kind = fleet_protocol::ClientKind::Remote;
    }
    framed
        .send(ClientMessage::Hello(Hello {
            protocol: ProtocolRange::CURRENT,
            codec: options.codec,
            client,
            features: options.features.clone(),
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

    let session = options
        .session_credential
        .as_ref()
        .map(|credential| SessionProof {
            session: *credential.session(),
            proof: Proof::compute(credential.secret(), &challenge.nonce),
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
    let welcome = match next_server_message(&mut framed).await {
        Err(ClientError::Rejected(GoodbyeReason::Unauthorized))
            if token.is_none() && options.session_credential.is_some() =>
        {
            return Err(ClientError::SessionCredentialOnlyRejected(
                GoodbyeReason::Unauthorized,
            ));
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
    Ok((framed, welcome))
}

/// The next message of the handshake; a `Goodbye` becomes a rejection.
async fn next_server_message<T>(framed: &mut Framed<T, ClientCodec>) -> Result<ServerMessage>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    match framed.next().await {
        None => Err(ClientError::Disconnected(DisconnectReason::Eof)),
        Some(Err(e)) => Err(e.into()),
        Some(Ok(Err(failure))) => Err(ClientError::Protocol(format!(
            "undecodable message during the handshake: {failure}"
        ))),
        Some(Ok(Ok(ServerMessage::Goodbye { reason }))) => Err(ClientError::Rejected(reason)),
        Some(Ok(Ok(message))) => Ok(message),
    }
}

fn unexpected_handshake(wanted: &str, got: &ServerMessage) -> ClientError {
    let text = format!("{got:?}");
    let kind = text.split(['(', ' ', '{']).next().unwrap_or_default();
    ClientError::Protocol(format!(
        "expected {wanted} during the handshake, got {kind}"
    ))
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
