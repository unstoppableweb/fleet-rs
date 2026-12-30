//! `fleet serve mcp`: the fleet tools as an MCP server.

use std::fmt::Write as _;
#[cfg(unix)]
use std::fs::OpenOptions;
#[cfg(any(unix, windows))]
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::Path;
use std::process::ExitCode;

use anyhow::{Context as _, Result};
use fleet_client::SpawnOptions;
use fleet_mcp::{McpOptions, bind_http, serve_stdio};
use rand::RngExt as _;
use serde::Serialize;

use crate::cli::McpArgs;
use crate::ctx::Ctx;
use crate::out::{json, line, note};

pub(crate) async fn run(ctx: &Ctx, args: McpArgs) -> Result<ExitCode> {
    let spawn = ctx.spawn.clone();
    if args.http {
        http(ctx, &args, spawn).await
    } else {
        // stdout is the protocol channel: nothing here may print to it. The
        // daemon is started on the first tool call when startup is allowed.
        let mut options = McpOptions::stdio(ctx.paths.clone()).spawn(spawn);
        options.connect.build_id = crate::BUILD_ID.into();
        serve_stdio(options)
            .await
            .context("serving MCP over stdio")?;
        Ok(ExitCode::SUCCESS)
    }
}

#[derive(Serialize)]
struct Listening<'a> {
    url: &'a str,
    token_file: &'a Path,
}

async fn http(ctx: &Ctx, args: &McpArgs, spawn: SpawnOptions) -> Result<ExitCode> {
    let token_file = args
        .token_file
        .clone()
        .unwrap_or_else(|| default_token_file(ctx));
    let token = new_token();
    // Bind first: a failed start must not create a token file.
    let mut options = McpOptions::http(ctx.paths.clone()).spawn(spawn);
    options.connect.build_id = crate::BUILD_ID.into();
    let server = bind_http(args.addr, &token, options)
        .await
        .context("starting the HTTP MCP server")?;
    let shutdown = server.shutdown_token();

    #[cfg(windows)]
    let publish_lock = std::sync::Arc::new(std::sync::Mutex::new(PublishGate { cancelled: false }));
    // Register OS shutdown signals before staging so signal absorption stays
    // active across publish, serve, and token file cleanup.
    #[cfg(windows)]
    let (signals, commit_arbiter) =
        register_shutdown_signals(shutdown.clone(), publish_lock.clone())?;
    #[cfg(not(windows))]
    let signals = register_shutdown_signals(shutdown.clone())?;

    #[cfg(windows)]
    let mut token_guard = {
        let path_for_publish = token_file.clone();
        let token_for_publish = token.clone();
        let lock_for_publish = publish_lock.clone();
        let publish_res = tokio::task::spawn_blocking(move || {
            publish_token_if_active(
                &path_for_publish,
                &token_for_publish,
                &lock_for_publish,
                commit_arbiter,
            )
        })
        .await
        .context("joining MCP token publish task")?;
        let Some(token_guard) = publish_res? else {
            drop(signals);
            return Ok(ExitCode::SUCCESS);
        };
        token_guard
    };
    #[cfg(not(windows))]
    let Some(token_guard) = publish_token_if_active(&token_file, &token, &shutdown, || {})? else {
        drop(signals);
        return Ok(ExitCode::SUCCESS);
    };

    let run_res: Result<()> = async {
        #[cfg(windows)]
        let cancelled = shutdown.is_cancelled() || is_cancelled(&publish_lock);
        #[cfg(not(windows))]
        let cancelled = shutdown.is_cancelled();
        if cancelled {
            return Ok(());
        }
        let url = format!("http://{}/mcp", server.local_addr()?);
        if ctx.json {
            json(&Listening {
                url: &url,
                token_file: &token_file,
            })?;
        } else {
            line(&format!("fleet MCP listening on {url}"))?;
            line(&format!("bearer token file: {}", token_file.display()))?;
            note("press Ctrl-C to stop");
        }
        server.serve().await.context("serving MCP over HTTP")
    }
    .await;

    #[cfg(windows)]
    let cleanup_res = token_guard.cleanup_async().await;
    #[cfg(not(windows))]
    let cleanup_res: Result<()> = {
        drop(token_guard);
        Ok(())
    };
    drop(signals);

    combine_http_results(run_res, cleanup_res)
}

fn combine_http_results(run_res: Result<()>, cleanup_res: Result<()>) -> Result<ExitCode> {
    match (run_res, cleanup_res) {
        (Ok(()), Ok(())) => Ok(ExitCode::SUCCESS),
        (Err(run_err), Ok(())) => Err(run_err),
        (Ok(()), Err(cleanup_err)) => Err(cleanup_err),
        // Keep the cleanup error as the returned source chain so a closed
        // stdout pipe on startup cannot mask a failed token file removal.
        (Err(run_err), Err(cleanup_err)) => Err(cleanup_err.context(format!(
            "MCP token file cleanup failed after server error: {run_err:#}"
        ))),
    }
}

#[derive(Debug)]
struct ShutdownSignals {
    done: tokio_util::sync::CancellationToken,
}

impl Drop for ShutdownSignals {
    fn drop(&mut self) {
        self.done.cancel();
    }
}

#[cfg(windows)]
#[derive(Debug)]
struct PublishGate {
    cancelled: bool,
}

#[cfg(windows)]
fn is_cancelled(lock: &std::sync::Mutex<PublishGate>) -> bool {
    lock.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .cancelled
}

#[cfg(windows)]
fn mark_cancelled(
    lock: &std::sync::Mutex<PublishGate>,
    shutdown: &tokio_util::sync::CancellationToken,
) {
    let mut state = lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.cancelled = true;
    drop(state);
    shutdown.cancel();
}

#[cfg(windows)]
#[derive(Debug)]
struct CommitArbiter {
    tx: tokio::sync::oneshot::Sender<std::sync::mpsc::SyncSender<bool>>,
}

#[cfg(windows)]
impl CommitArbiter {
    fn request_commit(self) -> bool {
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        if self.tx.send(reply_tx).is_err() {
            return false;
        }
        reply_rx.recv().unwrap_or(false)
    }
}

#[cfg(windows)]
trait SignalStream {
    fn poll_recv_signal(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<()>>;

    fn recv_signal(&mut self) -> impl std::future::Future<Output = Option<()>> + Send
    where
        Self: Send,
    {
        std::future::poll_fn(|cx| self.poll_recv_signal(cx))
    }
}

#[cfg(windows)]
impl SignalStream for tokio::signal::windows::CtrlC {
    fn poll_recv_signal(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<()>> {
        self.poll_recv(cx)
    }
}

#[cfg(windows)]
impl SignalStream for tokio::signal::windows::CtrlBreak {
    fn poll_recv_signal(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<()>> {
        self.poll_recv(cx)
    }
}

#[cfg(windows)]
fn try_take_pending_signal<S: SignalStream>(stream: &mut Option<S>) -> bool {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let Some(signal) = stream.as_mut() else {
        return false;
    };
    match signal.poll_recv_signal(&mut cx) {
        std::task::Poll::Ready(Some(())) => true,
        std::task::Poll::Ready(None) => {
            *stream = None;
            false
        }
        std::task::Poll::Pending => false,
    }
}

#[cfg(windows)]
async fn recv_opt<S: SignalStream + Send>(stream: &mut Option<S>) -> Option<()> {
    match stream.as_mut() {
        Some(signal) => signal.recv_signal().await,
        None => std::future::pending().await,
    }
}

#[cfg(windows)]
async fn recv_commit_opt(
    rx: &mut Option<tokio::sync::oneshot::Receiver<std::sync::mpsc::SyncSender<bool>>>,
) -> Option<std::sync::mpsc::SyncSender<bool>> {
    match rx.as_mut() {
        Some(channel) => channel.await.ok(),
        None => std::future::pending().await,
    }
}

#[cfg(windows)]
async fn drive_windows_shutdown_signals<C: SignalStream + Send, B: SignalStream + Send>(
    ctrl_c: C,
    mut ctrl_break: Option<B>,
    mut commit_rx: Option<tokio::sync::oneshot::Receiver<std::sync::mpsc::SyncSender<bool>>>,
    done: tokio_util::sync::CancellationToken,
    shutdown: tokio_util::sync::CancellationToken,
    publish_lock: std::sync::Arc<std::sync::Mutex<PublishGate>>,
) {
    let mut ctrl_c = Some(ctrl_c);
    loop {
        tokio::select! {
            biased;
            () = done.cancelled(), if ctrl_c.is_some() || ctrl_break.is_some() => break,
            res = recv_opt(&mut ctrl_c), if ctrl_c.is_some() => match res {
                Some(()) => mark_cancelled(&publish_lock, &shutdown),
                None => ctrl_c = None,
            },
            res = recv_opt(&mut ctrl_break), if ctrl_break.is_some() => match res {
                Some(()) => mark_cancelled(&publish_lock, &shutdown),
                None => ctrl_break = None,
            },
            req = recv_commit_opt(&mut commit_rx), if commit_rx.is_some() && (ctrl_c.is_some() || ctrl_break.is_some()) => {
                commit_rx = None;
                if let Some(reply_tx) = req {
                    let mut state = publish_lock
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let signalled = try_take_pending_signal(&mut ctrl_c)
                        || try_take_pending_signal(&mut ctrl_break);
                    if signalled {
                        state.cancelled = true;
                    }
                    let allow_commit = !state.cancelled;
                    drop(state);
                    if signalled {
                        shutdown.cancel();
                    }
                    let _ = reply_tx.send(allow_commit);
                }
            }
            else => break,
        }
    }
}

#[cfg(windows)]
fn spawn_windows_shutdown_signals<C, B>(
    ctrl_c: C,
    ctrl_break: Option<B>,
    shutdown: tokio_util::sync::CancellationToken,
    publish_lock: std::sync::Arc<std::sync::Mutex<PublishGate>>,
) -> (ShutdownSignals, CommitArbiter, tokio::task::JoinHandle<()>)
where
    C: SignalStream + Send + 'static,
    B: SignalStream + Send + 'static,
{
    let done = tokio_util::sync::CancellationToken::new();
    let loop_done = done.clone();
    let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(drive_windows_shutdown_signals(
        ctrl_c,
        ctrl_break,
        Some(commit_rx),
        loop_done,
        shutdown,
        publish_lock,
    ));
    (
        ShutdownSignals { done },
        CommitArbiter { tx: commit_tx },
        handle,
    )
}

#[cfg(windows)]
fn register_shutdown_signals(
    shutdown: tokio_util::sync::CancellationToken,
    publish_lock: std::sync::Arc<std::sync::Mutex<PublishGate>>,
) -> Result<(ShutdownSignals, CommitArbiter)> {
    let ctrl_c = tokio::signal::windows::ctrl_c().context("registering Ctrl-C handler")?;
    let ctrl_break = tokio::signal::windows::ctrl_break().ok();
    let (signals, commit_arbiter, _task) =
        spawn_windows_shutdown_signals(ctrl_c, ctrl_break, shutdown, publish_lock);
    Ok((signals, commit_arbiter))
}

#[cfg(not(windows))]
fn register_shutdown_signals(
    shutdown: tokio_util::sync::CancellationToken,
) -> Result<ShutdownSignals> {
    let done = tokio_util::sync::CancellationToken::new();
    let loop_done = done.clone();
    #[cfg(unix)]
    {
        let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
            .context("registering SIGINT handler")?;
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                () = loop_done.cancelled() => return,
                _ = sigint.recv() => {}
                Some(()) = async {
                    match sigterm.as_mut() {
                        Some(term) => term.recv().await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
            shutdown.cancel();
        });
    }
    #[cfg(not(unix))]
    {
        tokio::spawn(async move {
            tokio::select! {
                biased;
                () = loop_done.cancelled() => return,
                _ = tokio::signal::ctrl_c() => {}
            }
            shutdown.cancel();
        });
    }
    Ok(ShutdownSignals { done })
}

#[cfg(not(windows))]
fn publish_token_if_active(
    path: &Path,
    token: &str,
    shutdown: &tokio_util::sync::CancellationToken,
    after_publish: impl FnOnce(),
) -> Result<Option<TokenFile>> {
    if shutdown.is_cancelled() {
        return Ok(None);
    }
    #[cfg(unix)]
    let Some(guard) = publish_token_unix_if_active(path, token, shutdown, || {})? else {
        return Ok(None);
    };
    #[cfg(not(unix))]
    let guard = {
        write_token(path, token)?;
        TokenFile {
            path: path.to_path_buf(),
        }
    };
    after_publish();
    if shutdown.is_cancelled() {
        drop(guard);
        return Ok(None);
    }
    Ok(Some(guard))
}

#[cfg(windows)]
fn publish_token_if_active(
    path: &Path,
    token: &str,
    publish_lock: &std::sync::Mutex<PublishGate>,
    commit_arbiter: CommitArbiter,
) -> Result<Option<TokenFile>> {
    publish_token_if_active_with_hooks(
        path,
        token,
        publish_lock,
        || {},
        |file, bytes| {
            file.write_all(bytes)?;
            file.sync_all()
        },
        move || commit_arbiter.request_commit(),
    )
}

/// The token file of this instance: named after the process, so two
/// `fleet serve mcp --http` servers (and the daemon's own `mcp.token`) never
/// overwrite each other's token.
fn default_token_file(ctx: &Ctx) -> std::path::PathBuf {
    ctx.paths
        .run_dir
        .join(format!("mcp-cli-{}.token", std::process::id()))
}

/// Removes the token file when cleaned up or dropped: the token is only valid
/// while this server runs.
#[derive(Debug)]
struct TokenFile {
    path: std::path::PathBuf,
    #[cfg(windows)]
    published_id: fleet_core::win_fs::StableFileId,
    #[cfg(windows)]
    cleaned: bool,
}

#[cfg(windows)]
impl TokenFile {
    async fn cleanup_async(&mut self) -> Result<()> {
        self.cleanup_async_with(CleanupRetryPolicy::PRODUCTION, |_| {})
            .await
    }

    async fn cleanup_async_with(
        &mut self,
        policy: CleanupRetryPolicy,
        on_retry: impl FnMut(usize) + Send + 'static,
    ) -> Result<()> {
        if self.cleaned {
            return Ok(());
        }
        self.cleaned = true;
        let path = self.path.clone();
        let published_id = self.published_id;
        tokio::task::spawn_blocking(move || {
            remove_published_token_file_with(&path, published_id, policy, on_retry)
        })
        .await
        .context("joining MCP token cleanup task")?
    }
}

impl Drop for TokenFile {
    fn drop(&mut self) {
        #[cfg(windows)]
        {
            if !self.cleaned {
                self.cleaned = true;
                let _ = remove_published_token_file_with(
                    &self.path,
                    self.published_id,
                    CleanupRetryPolicy::PRODUCTION,
                    |_| {},
                );
            }
        }
        #[cfg(not(windows))]
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(unix)]
fn publish_token_unix_if_active(
    path: &Path,
    token: &str,
    shutdown: &tokio_util::sync::CancellationToken,
    before_unlink: impl FnOnce(),
) -> Result<Option<TokenFile>> {
    if !write_token_if_active(path, token, shutdown, before_unlink)? {
        return Ok(None);
    }
    Ok(Some(TokenFile {
        path: path.to_path_buf(),
    }))
}

/// A fresh 256-bit token as 64 hex characters.
fn new_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill(&mut bytes);
    bytes.iter().fold(String::with_capacity(64), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// Unlinks an earlier token file only if shutdown has not been cancelled.
#[cfg(any(unix, test))]
fn remove_existing_if_active(
    path: &Path,
    shutdown: &tokio_util::sync::CancellationToken,
    before_unlink: impl FnOnce(),
) -> Result<bool> {
    before_unlink();
    if shutdown.is_cancelled() {
        return Ok(false);
    }
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e).with_context(|| format!("replace {}", path.display())),
    }
}

/// Writes the token to `path` with mode 0600 (replacing any earlier file).
#[cfg(unix)]
fn write_token_if_active(
    path: &Path,
    token: &str,
    shutdown: &tokio_util::sync::CancellationToken,
    before_unlink: impl FnOnce(),
) -> Result<bool> {
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .with_context(|| format!("create {}", dir.display()))?;
    }
    // Replace rather than truncate: an existing file may have looser bits.
    if !remove_existing_if_active(path, shutdown, before_unlink)? {
        return Ok(false);
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("create {}", path.display()))?;
    file.write_all(token.as_bytes())
        .with_context(|| format!("write {}", path.display()))?;
    Ok(true)
}

#[cfg(windows)]
const ERROR_SHARING_VIOLATION: i32 = 32;
#[cfg(windows)]
const ERROR_LOCK_VIOLATION: i32 = 33;
#[cfg(windows)]
const CLEANUP_RETRY_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);
#[cfg(windows)]
const CLEANUP_INITIAL_BACKOFF: std::time::Duration = std::time::Duration::from_millis(10);
#[cfg(windows)]
const CLEANUP_MAX_BACKOFF: std::time::Duration = std::time::Duration::from_millis(50);

#[cfg(windows)]
#[derive(Debug, Clone, Copy)]
struct CleanupRetryPolicy {
    budget: std::time::Duration,
    initial_backoff: std::time::Duration,
    max_backoff: std::time::Duration,
    max_attempts: Option<usize>,
}

#[cfg(windows)]
impl CleanupRetryPolicy {
    const PRODUCTION: Self = Self {
        budget: CLEANUP_RETRY_BUDGET,
        initial_backoff: CLEANUP_INITIAL_BACKOFF,
        max_backoff: CLEANUP_MAX_BACKOFF,
        max_attempts: None,
    };
}

#[cfg(windows)]
fn is_retryable_cleanup_error(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION)
    )
}

#[cfg(windows)]
fn reject_invalid_token_leaf(path: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt as _;

    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    let Some(&last) = wide.last() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "token file path is empty",
        ));
    };
    if last == u16::from(b'\\') || last == u16::from(b'/') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("token file path ends with a separator: {}", path.display()),
        ));
    }
    if last == u16::from(b'.') || last == u16::from(b' ') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "token file path ends with a dot or space: {}",
                path.display()
            ),
        ));
    }
    Ok(())
}

#[cfg(windows)]
fn remove_published_token_file_with(
    path: &Path,
    published_id: fleet_core::win_fs::StableFileId,
    policy: CleanupRetryPolicy,
    mut on_retry: impl FnMut(usize),
) -> Result<()> {
    use fleet_core::win_fs;

    let deadline = std::time::Instant::now() + policy.budget;
    let mut backoff = policy.initial_backoff;
    let mut attempts = 0usize;

    let wait_for_retry = |err: std::io::Error,
                          attempts: &mut usize,
                          backoff: &mut std::time::Duration,
                          on_retry: &mut dyn FnMut(usize)|
     -> Result<()> {
        *attempts += 1;
        if policy.max_attempts.is_some_and(|max| *attempts >= max) {
            return Err(err).with_context(|| format!("remove token file {}", path.display()));
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            return Err(err).with_context(|| format!("remove token file {}", path.display()));
        }
        on_retry(*attempts);
        let remaining = deadline.saturating_duration_since(now);
        let delay = (*backoff).min(remaining);
        if delay.is_zero() {
            std::thread::yield_now();
        } else {
            std::thread::sleep(delay);
        }
        *backoff = backoff.saturating_mul(2).min(policy.max_backoff);
        Ok(())
    };

    loop {
        let (parent, leaf) = match win_fs::open_parent_and_leaf_no_follow(path) {
            Ok(pair) => pair,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) if is_retryable_cleanup_error(&err) => {
                wait_for_retry(err, &mut attempts, &mut backoff, &mut on_retry)?;
                continue;
            }
            Err(err) => {
                return Err(err).with_context(|| format!("remove token file {}", path.display()));
            }
        };

        let file = match win_fs::open_child_no_follow(
            parent.dir(),
            &leaf,
            win_fs::DELETE | win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
            win_fs::SHARE_ALL,
            win_fs::ChildDisposition::OpenExisting,
            win_fs::ChildKind::File,
        ) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                drop(parent);
                return Ok(());
            }
            Err(err) if err.raw_os_error() == Some(ERROR_SHARING_VIOLATION) => {
                // Probe metadata-only so a foreign file held without FILE_SHARE_DELETE
                // stops retries immediately without waiting for the retry budget.
                match win_fs::open_child_no_follow(
                    parent.dir(),
                    &leaf,
                    win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
                    win_fs::SHARE_ALL,
                    win_fs::ChildDisposition::OpenExisting,
                    win_fs::ChildKind::File,
                ) {
                    Err(probe_err) if probe_err.kind() == std::io::ErrorKind::NotFound => {
                        drop(parent);
                        return Ok(());
                    }
                    Ok(meta) => {
                        let probe_id =
                            win_fs::file_identity(&meta).and_then(|info| info.stable_id());
                        drop(meta);
                        if let Ok(id) = probe_id
                            && id != published_id
                        {
                            drop(parent);
                            return Err(anyhow::anyhow!(
                                "token file {} was replaced by another file; leaving it untouched",
                                path.display()
                            ));
                        }
                    }
                    Err(_) => {}
                }
                drop(parent);
                wait_for_retry(err, &mut attempts, &mut backoff, &mut on_retry)?;
                continue;
            }
            Err(err) if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION) => {
                drop(parent);
                wait_for_retry(err, &mut attempts, &mut backoff, &mut on_retry)?;
                continue;
            }
            Err(err) => {
                drop(parent);
                return Err(err).with_context(|| format!("remove token file {}", path.display()));
            }
        };

        let current_id = match win_fs::file_identity(&file).and_then(|info| info.stable_id()) {
            Ok(id) => id,
            Err(err) => {
                drop((file, parent));
                return Err(err).with_context(|| format!("identify token file {}", path.display()));
            }
        };
        if current_id != published_id {
            drop((file, parent));
            return Err(anyhow::anyhow!(
                "token file {} was replaced by another file; leaving it untouched",
                path.display()
            ));
        }

        match win_fs::delete_handle(&file) {
            Ok(()) => {
                drop((file, parent));
                return Ok(());
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                drop((file, parent));
                return Ok(());
            }
            Err(err) if is_retryable_cleanup_error(&err) => {
                drop((file, parent));
                wait_for_retry(err, &mut attempts, &mut backoff, &mut on_retry)?;
            }
            Err(err) => {
                drop((file, parent));
                return Err(err).with_context(|| format!("remove token file {}", path.display()));
            }
        }
    }
}

#[cfg(windows)]
fn publish_token_if_active_with_hooks(
    path: &Path,
    token: &str,
    publish_lock: &std::sync::Mutex<PublishGate>,
    before_create_dir: impl FnOnce(),
    write_fn: impl FnOnce(&mut std::fs::File, &[u8]) -> std::io::Result<()>,
    before_commit: impl FnOnce() -> bool,
) -> Result<Option<TokenFile>> {
    use fleet_core::{win_fs, win_ipc_acl};

    if is_cancelled(publish_lock) {
        return Ok(None);
    }

    super::check_cli_path(path)?;
    reject_invalid_token_leaf(path)?;
    let abs = std::path::absolute(path).with_context(|| format!("resolve {}", path.display()))?;
    let dir = abs
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .with_context(|| format!("token file {} has no parent directory", path.display()))?;
    let leaf = abs
        .file_name()
        .filter(|n| !n.is_empty())
        .with_context(|| format!("token file {} has no file name", path.display()))?;

    // Keep an existing or concurrently created parent directory's DACL intact;
    // apply an owner-only DACL only to directories newly created by Fleet.
    let parent =
        match win_fs::retry_sharing_with(|| win_fs::open_dir_walk_pinned_no_follow(dir), |_| {}) {
            Ok(parent) => parent,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if is_cancelled(publish_lock) {
                    return Ok(None);
                }
                before_create_dir();
                win_ipc_acl::create_missing_private_dirs(dir)
                    .with_context(|| format!("create {}", dir.display()))?;
                win_fs::retry_sharing_with(|| win_fs::open_dir_walk_pinned_no_follow(dir), |_| {})
                    .with_context(|| format!("open {}", dir.display()))?
            }
            Err(err) => return Err(err).with_context(|| format!("open {}", dir.display())),
        };

    if is_cancelled(publish_lock) {
        drop(parent);
        return Ok(None);
    }

    let tmp_name = format!(
        ".mcp-token-{}-{:016x}.tmp",
        std::process::id(),
        rand::rng().random::<u64>()
    );
    let tmp_path = dir.join(&tmp_name);
    let mut file = win_ipc_acl::create_private_file_new(&tmp_path)
        .with_context(|| format!("create {}", tmp_path.display()))?;

    if let Err(err) = write_fn(&mut file, token.as_bytes()) {
        let err = win_fs::delete_handle_on_error(&file, err);
        drop((file, parent));
        return Err(err).with_context(|| format!("write {}", path.display()));
    }
    let published_id = match win_fs::file_identity(&file).and_then(|id| id.stable_id()) {
        Ok(id) => id,
        Err(err) => {
            let err = win_fs::delete_handle_on_error(&file, err);
            drop((file, parent));
            return Err(err).with_context(|| format!("identify {}", path.display()));
        }
    };

    // Ask the signal receiver to arbitrate Staged -> Committing so any queued
    // Ctrl-C or Ctrl-Break notification takes priority over publication.
    if !before_commit() {
        let delete_res = win_fs::delete_handle(&file);
        drop((file, parent));
        delete_res.with_context(|| format!("remove staged token file {}", tmp_path.display()))?;
        return Ok(None);
    }

    // Hold the publish mutex only across the cancellation check and atomic
    // no-replace rename so signals can cancel while write_all/sync_all execute.
    let commit_res = {
        let state = publish_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.cancelled {
            None
        } else {
            Some(win_fs::rename_handle_to(&file, parent.dir(), leaf, false))
        }
    };

    let Some(rename_res) = commit_res else {
        let delete_res = win_fs::delete_handle(&file);
        drop((file, parent));
        delete_res.with_context(|| format!("remove staged token file {}", tmp_path.display()))?;
        return Ok(None);
    };

    if let Err(err) = rename_res {
        let already_exists = err.kind() == std::io::ErrorKind::AlreadyExists;
        let err = win_fs::delete_handle_on_error(&file, err);
        drop((file, parent));
        return if already_exists {
            Err(err).with_context(|| {
                format!("refusing to replace existing token file {}", path.display())
            })
        } else {
            Err(err).with_context(|| format!("publish {}", path.display()))
        };
    }

    drop((file, parent));
    Ok(Some(TokenFile {
        path: abs,
        published_id,
        cleaned: false,
    }))
}

#[cfg(not(any(unix, windows)))]
fn write_token(_path: &Path, _token: &str) -> Result<()> {
    anyhow::bail!("private token files are not implemented on this platform")
}

#[cfg(test)]
mod tests {
    #[cfg(any(unix, windows))]
    use fleet_test_tempdir as tempfile;

    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    #[cfg(windows)]
    impl SignalStream for tokio::sync::mpsc::Receiver<()> {
        fn poll_recv_signal(
            &mut self,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<()>> {
            self.poll_recv(cx)
        }
    }

    #[cfg(unix)]
    fn write_token(path: &Path, token: &str) -> Result<()> {
        let active = tokio_util::sync::CancellationToken::new();
        let wrote = write_token_if_active(path, token, &active, || {})?;
        assert!(wrote, "uncancelled write_token must write token");
        Ok(())
    }

    #[cfg(windows)]
    fn active_publish_lock() -> std::sync::Mutex<PublishGate> {
        std::sync::Mutex::new(PublishGate { cancelled: false })
    }

    #[cfg(windows)]
    fn test_publish(path: &Path, token: &str) -> Result<TokenFile> {
        let lock = active_publish_lock();
        Ok(publish_token_if_active_with_hooks(
            path,
            token,
            &lock,
            || {},
            |file, bytes| {
                file.write_all(bytes)?;
                file.sync_all()
            },
            || true,
        )?
        .expect("active publish returns token guard"))
    }

    #[cfg(windows)]
    fn test_publish_with_write(
        path: &Path,
        token: &str,
        write_fn: impl FnOnce(&mut std::fs::File, &[u8]) -> std::io::Result<()>,
    ) -> Result<TokenFile> {
        let lock = active_publish_lock();
        Ok(
            publish_token_if_active_with_hooks(path, token, &lock, || {}, write_fn, || true)?
                .expect("active publish returns token guard"),
        )
    }

    #[cfg(windows)]
    fn stable_id_of(path: &Path) -> fleet_core::win_fs::StableFileId {
        let file = std::fs::File::open(path).unwrap();
        fleet_core::win_fs::file_identity(&file)
            .unwrap()
            .stable_id()
            .unwrap()
    }

    #[cfg(windows)]
    #[expect(
        unsafe_code,
        reason = "test helper calls DeviceIoControl to create an NTFS junction without admin rights"
    )]
    fn create_test_junction(junction: &Path, target: &Path) -> std::io::Result<()> {
        use std::ffi::c_void;
        use std::os::windows::fs::OpenOptionsExt as _;
        use std::os::windows::io::AsRawHandle as _;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn DeviceIoControl(
                device: *mut c_void,
                io_control_code: u32,
                in_buffer: *const c_void,
                in_buffer_size: u32,
                out_buffer: *mut c_void,
                out_buffer_size: u32,
                bytes_returned: *mut u32,
                overlapped: *mut c_void,
            ) -> i32;
        }

        std::fs::create_dir(junction)?;
        let fh = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(0x0220_0000)
            .open(junction)?;
        let canon = std::fs::canonicalize(target)?;
        let raw = canon.to_string_lossy();
        let trimmed = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        let sub: Vec<u16> = format!(r"\??\{trimmed}").encode_utf16().collect();
        let prt: Vec<u16> = trimmed.encode_utf16().collect();
        let sb = u16::try_from(sub.len() * 2).unwrap();
        let pb = u16::try_from(prt.len() * 2).unwrap();
        let mut hdr = vec![0x0003u16, 0xA000, 12 + sb + pb, 0, 0, sb, sb + 2, pb];
        hdr.extend(sub.into_iter().chain([0]).chain(prt).chain([0]));
        let buf: Vec<u8> = hdr.into_iter().flat_map(u16::to_le_bytes).collect();
        let mut returned = 0u32;
        // SAFETY: `fh` is an open empty directory handle and `buf` holds a valid
        // `IO_REPARSE_TAG_MOUNT_POINT` payload for `FSCTL_SET_REPARSE_POINT`.
        let ok = unsafe {
            DeviceIoControl(
                fh.as_raw_handle(),
                0x0009_00A4,
                buf.as_ptr().cast(),
                u32::try_from(buf.len()).unwrap(),
                std::ptr::null_mut(),
                0,
                &raw mut returned,
                std::ptr::null_mut(),
            )
        };
        if ok != 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    #[cfg(unix)]
    #[test]
    fn token_file_is_private_and_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("t.token");
        write_token(&path, "first-token-0123456789").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        write_token(&path, "second-token-0123456789").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "second-token-0123456789"
        );
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[cfg(windows)]
    #[test]
    fn windows_token_file_is_private_and_never_replaces_existing() {
        use std::io::Read as _;

        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");
        let path = run_dir.join("t.token");

        let guard = test_publish(&path, "first-token-0123456789").unwrap();
        let mut first = fleet_core::win_ipc_acl::open_private_read(&path).unwrap();
        let mut content = String::new();
        first.read_to_string(&mut content).unwrap();
        drop(first);
        assert_eq!(content, "first-token-0123456789");
        drop(guard);
        assert!(!path.exists());

        std::fs::write(&path, "prior-token").unwrap();
        let prior_id = stable_id_of(&path);

        let err = test_publish(&path, "second-token-0123456789").unwrap_err();
        let io_err = err
            .downcast_ref::<std::io::Error>()
            .expect("expected io::Error cause");
        assert_eq!(io_err.kind(), std::io::ErrorKind::AlreadyExists);
        assert!(!format!("{err:#}").contains("second-token-0123456789"));

        assert_eq!(stable_id_of(&path), prior_id);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "prior-token");

        let entries: Vec<_> = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("t.token")]);
    }

    #[cfg(windows)]
    #[test]
    fn windows_token_write_and_rename_errors_clean_up_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");
        let path = run_dir.join("t.token");

        let guard = test_publish(&path, "initial-token").unwrap();
        let err = test_publish_with_write(&path, "new-token", |_, _| {
            Err(std::io::Error::other("simulated write failure"))
        })
        .unwrap_err();
        assert!(format!("{err:#}").contains("simulated write failure"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "initial-token");
        let entries: Vec<_> = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("t.token")]);

        let target_dir = run_dir.join("dir-target");
        std::fs::create_dir(&target_dir).unwrap();
        assert!(test_publish(&target_dir, "blocked-token").is_err());
        let leftovers: Vec<_> = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(".mcp-token-"))
            .collect();
        assert!(leftovers.is_empty(), "temp files remained: {leftovers:?}");
        drop(guard);
    }

    #[cfg(windows)]
    #[test]
    fn windows_existing_parent_dir_dacl_is_not_rewritten() {
        use std::io::Read as _;

        struct TempDirGuard(std::path::PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let unique = format!(
            "fleet-mcp-dacl-{}-{:016x}",
            std::process::id(),
            rand::rng().random::<u64>()
        );
        let existing_dir = std::env::temp_dir().join(unique);
        std::fs::create_dir(&existing_dir).unwrap();
        let _cleanup = TempDirGuard(existing_dir.clone());

        let before = fleet_core::win_fs::open_dir_walk_no_follow(&existing_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&before, true).is_err(),
            "existing directory under temp must start with inherited non-owner-only DACL"
        );
        drop(before);

        let token_path = existing_dir.join("t.token");
        let guard = test_publish(&token_path, "existing-dir-token").unwrap();

        let mut reader = fleet_core::win_ipc_acl::open_private_read(&token_path).unwrap();
        let mut content = String::new();
        reader.read_to_string(&mut content).unwrap();
        drop(reader);
        assert_eq!(content, "existing-dir-token");

        let after_publish = fleet_core::win_fs::open_dir_walk_no_follow(&existing_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&after_publish, true).is_err(),
            "publishing into an existing directory must not replace its DACL"
        );
        drop(after_publish);

        let err = test_publish_with_write(&token_path, "failing-token", |_, _| {
            Err(std::io::Error::other("simulated error"))
        });
        assert!(err.is_err());
        let after_fail = fleet_core::win_fs::open_dir_walk_no_follow(&existing_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&after_fail, true).is_err(),
            "failed write must leave existing directory DACL untouched"
        );
        drop(after_fail);
        drop(guard);

        let new_sub = existing_dir.join("new-sub");
        let nested_token = new_sub.join("t.token");
        let nested_guard = test_publish(&nested_token, "nested-dir-token").unwrap();
        let sub_handle = fleet_core::win_fs::open_dir_walk_no_follow(&new_sub).unwrap();
        fleet_core::win_ipc_acl::verify_private_handle(&sub_handle, true)
            .expect("newly created directory must have an owner-only DACL");
        drop(sub_handle);

        let parent_after_nested =
            fleet_core::win_fs::open_dir_walk_no_follow(&existing_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&parent_after_nested, true).is_err(),
            "ancestor directory DACL must remain unchanged when creating a child dir"
        );
        drop(parent_after_nested);
        drop(nested_guard);
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_token_cleanup_verifies_handle_identity_and_rejects_reparse() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("shared.token");

        let mut guard1 = test_publish(&path, "token-1-value").unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, "foreign-token-2").unwrap();
        let foreign_id = stable_id_of(&path);

        let err = guard1.cleanup_async().await.unwrap_err();
        assert!(!format!("{err:#}").contains("token-1-value"));
        assert_eq!(stable_id_of(&path), foreign_id);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "foreign-token-2");
        drop(guard1);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "foreign-token-2");

        // Verify Drop safety net also leaves an externally replaced file intact.
        std::fs::remove_file(&path).unwrap();
        let guard_drop = test_publish(&path, "token-drop-value").unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, "foreign-token-3").unwrap();
        let foreign_id_3 = stable_id_of(&path);
        drop(guard_drop);
        assert_eq!(stable_id_of(&path), foreign_id_3);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "foreign-token-3");

        // Verify a junction swapped into the target path is left untouched and returns Err.
        std::fs::remove_file(&path).unwrap();
        let mut guard_junc = test_publish(&path, "token-junc-value").unwrap();
        std::fs::remove_file(&path).unwrap();
        let outside = dir.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let sentinel = outside.join("keep.txt");
        std::fs::write(&sentinel, "do-not-delete").unwrap();
        create_test_junction(&path, &outside).unwrap();

        let err = guard_junc.cleanup_async().await.unwrap_err();
        assert!(!format!("{err:#}").contains("token-junc-value"));
        assert!(path.symlink_metadata().unwrap().is_symlink() || path.exists());
        assert_eq!(std::fs::read_to_string(&sentinel).unwrap(), "do-not-delete");
        drop(guard_junc);
        std::fs::remove_dir(&path).unwrap();
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_cancel_before_or_during_sync_leaves_target_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");
        let path = run_dir.join("cancel.token");

        // Case 1: pre-cancelled before staging creates neither dir nor target.
        let pre = std::sync::Mutex::new(PublishGate { cancelled: true });
        let skipped = publish_token_if_active_with_hooks(
            &path,
            "skip-tok",
            &pre,
            || {},
            |file, bytes| {
                file.write_all(bytes)?;
                file.sync_all()
            },
            || true,
        )
        .unwrap();
        assert!(skipped.is_none());
        assert!(!run_dir.exists());
        assert!(!path.exists());

        // Case 2: cancelled during sync_all on an absent target removes .tmp without renaming.
        let during_absent = std::sync::Arc::new(active_publish_lock());
        let cancel_absent = during_absent.clone();
        let res = publish_token_if_active_with_hooks(
            &path,
            "during-absent-tok",
            &during_absent,
            || {},
            move |file, bytes| {
                file.write_all(bytes)?;
                file.sync_all()?;
                cancel_absent.lock().unwrap().cancelled = true;
                Ok(())
            },
            || true,
        )
        .unwrap();
        assert!(res.is_none());
        assert!(!path.exists());
        let leftovers: Vec<_> = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert!(leftovers.is_empty(), "temp files remained: {leftovers:?}");

        // Case 3: cancelled during sync_all leaves a pre-existing target untouched.
        std::fs::write(&path, "foreign-prior-token").unwrap();
        let prior_id = stable_id_of(&path);
        let during_other = std::sync::Arc::new(active_publish_lock());
        let cancel_other = during_other.clone();
        let res_other = publish_token_if_active_with_hooks(
            &path,
            "during-other-tok",
            &during_other,
            || {},
            move |file, bytes| {
                file.write_all(bytes)?;
                file.sync_all()?;
                cancel_other.lock().unwrap().cancelled = true;
                Ok(())
            },
            || true,
        )
        .unwrap();
        assert!(res_other.is_none());
        assert_eq!(stable_id_of(&path), prior_id);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "foreign-prior-token"
        );
        let entries: Vec<_> = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("cancel.token")]);

        // Case 4: active publish succeeds and cleanup_async removes it.
        std::fs::remove_file(&path).unwrap();
        let active = active_publish_lock();
        let mut guard = publish_token_if_active_with_hooks(
            &path,
            "active-tok",
            &active,
            || {},
            |file, bytes| {
                file.write_all(bytes)?;
                file.sync_all()
            },
            || true,
        )
        .unwrap()
        .expect("active startup publishes token");
        assert!(path.exists());
        guard.cleanup_async().await.unwrap();
        assert!(!path.exists());
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_persistent_ctrl_c_absorbs_repeated_signals_during_cleanup() {
        use std::os::windows::fs::OpenOptionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("signals.token");
        let mut guard = test_publish(&path, "signals-token-value").unwrap();

        let shutdown = tokio_util::sync::CancellationToken::new();
        let publish_lock = std::sync::Arc::new(active_publish_lock());
        let (ctrl_c_tx, ctrl_c_rx) = tokio::sync::mpsc::channel(1);
        let (ctrl_break_tx, ctrl_break_rx) = tokio::sync::mpsc::channel(1);

        let (signals, _commit_arbiter, signal_task) = spawn_windows_shutdown_signals(
            ctrl_c_rx,
            Some(ctrl_break_rx),
            shutdown.clone(),
            publish_lock.clone(),
        );

        // Signal 1 cancels both the publish lock and shutdown token while keeping the loop alive.
        ctrl_c_tx.send(()).await.unwrap();
        shutdown.cancelled().await;
        drop(ctrl_c_tx.reserve().await.unwrap());
        assert!(is_cancelled(&publish_lock));
        assert!(shutdown.is_cancelled());
        assert!(!signal_task.is_finished());

        // Hold the token file without FILE_SHARE_DELETE so cleanup enters spawn_blocking retry.
        let holder = std::sync::Arc::new(std::sync::Mutex::new(Some(
            std::fs::OpenOptions::new()
                .read(true)
                .share_mode(fleet_core::win_fs::SHARE_READ)
                .open(&path)
                .unwrap(),
        )));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let entered_cell = std::sync::Mutex::new(Some(entered_tx));
        let holder_for_retry = holder.clone();
        let policy = CleanupRetryPolicy {
            budget: std::time::Duration::from_secs(5),
            initial_backoff: std::time::Duration::ZERO,
            max_backoff: std::time::Duration::ZERO,
            max_attempts: Some(3),
        };

        let cleanup_task = tokio::spawn(async move {
            guard
                .cleanup_async_with(policy, move |_attempt| {
                    if let Some(tx) = entered_cell.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let _ = release_rx.recv();
                    holder_for_retry.lock().unwrap().take();
                })
                .await
        });

        // Wait until cleanup is actively blocked inside spawn_blocking.
        entered_rx.await.unwrap();

        // Signals 2, 3, and Ctrl-Break are all absorbed on the current_thread runtime while
        // spawn_blocking runs cleanup retry.
        ctrl_c_tx.send(()).await.unwrap();
        drop(ctrl_c_tx.reserve().await.unwrap());
        assert!(!signal_task.is_finished());

        ctrl_c_tx.send(()).await.unwrap();
        drop(ctrl_c_tx.reserve().await.unwrap());
        assert!(!signal_task.is_finished());

        ctrl_break_tx.send(()).await.unwrap();
        drop(ctrl_break_tx.reserve().await.unwrap());
        assert!(!signal_task.is_finished());

        // Unblock cleanup retry; it releases the reader handle and deletes the token file.
        release_tx.send(()).unwrap();
        cleanup_task.await.unwrap().unwrap();
        assert!(!path.exists());

        // Dropping ShutdownSignals exits the persistent loop cleanly.
        drop(signals);
        signal_task.await.unwrap();
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_cleanup_sharing_violation_and_immediate_foreign_probe() {
        use std::os::windows::fs::OpenOptionsExt as _;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");

        // (a) PublishedOurs held without FILE_SHARE_DELETE: budget expiry returns Err with zero
        // token bytes and leaves the file untouched.
        let expire_path = run_dir.join("expire.token");
        let mut guard_expire = test_publish(&expire_path, "ours-token-value-expire-999").unwrap();
        let reader_expire = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(fleet_core::win_fs::SHARE_READ)
            .open(&expire_path)
            .unwrap();
        let expire_policy = CleanupRetryPolicy {
            budget: std::time::Duration::ZERO,
            initial_backoff: std::time::Duration::ZERO,
            max_backoff: std::time::Duration::ZERO,
            max_attempts: Some(1),
        };
        let err = guard_expire
            .cleanup_async_with(expire_policy, |_| {})
            .await
            .unwrap_err();
        assert!(!format!("{err:#}").contains("ours-token-value-expire-999"));
        assert!(expire_path.exists());
        drop(reader_expire);
        drop(guard_expire);

        // Releasing the blocking handle before deadline lets retry succeed and remove the file.
        let retry_path = run_dir.join("retry.token");
        let mut guard_retry = test_publish(&retry_path, "ours-token-value-retry-999").unwrap();
        let reader_retry = std::sync::Arc::new(std::sync::Mutex::new(Some(
            std::fs::OpenOptions::new()
                .read(true)
                .share_mode(fleet_core::win_fs::SHARE_READ)
                .open(&retry_path)
                .unwrap(),
        )));
        let reader_for_retry = reader_retry.clone();
        let retry_count = std::sync::Arc::new(AtomicUsize::new(0));
        let retry_count_cb = retry_count.clone();
        let retry_policy = CleanupRetryPolicy {
            budget: std::time::Duration::from_secs(5),
            initial_backoff: std::time::Duration::ZERO,
            max_backoff: std::time::Duration::ZERO,
            max_attempts: Some(3),
        };
        guard_retry
            .cleanup_async_with(retry_policy, move |attempt| {
                retry_count_cb.fetch_add(1, Ordering::SeqCst);
                if attempt == 1 {
                    reader_for_retry.lock().unwrap().take();
                }
            })
            .await
            .unwrap();
        assert_eq!(retry_count.load(Ordering::SeqCst), 1);
        assert!(!retry_path.exists());

        // (b) PublishedOther held without FILE_SHARE_DELETE: metadata probe detects foreign
        // file identity on attempt 1, stops immediately with 0 retries and 0 sleeps, leaves
        // the foreign file untouched, and returns Err with zero token bytes.
        let foreign_path = run_dir.join("foreign.token");
        let mut guard_foreign = test_publish(&foreign_path, "ours-replaced-token-777").unwrap();
        std::fs::remove_file(&foreign_path).unwrap();
        std::fs::write(&foreign_path, "other-owner-token-888").unwrap();
        let foreign_id = stable_id_of(&foreign_path);
        let foreign_reader = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(fleet_core::win_fs::SHARE_READ)
            .open(&foreign_path)
            .unwrap();
        let foreign_retries = std::sync::Arc::new(AtomicUsize::new(0));
        let foreign_retries_cb = foreign_retries.clone();
        let long_policy = CleanupRetryPolicy {
            budget: std::time::Duration::from_secs(10),
            initial_backoff: std::time::Duration::from_secs(10),
            max_backoff: std::time::Duration::from_secs(10),
            max_attempts: Some(3),
        };
        let err = guard_foreign
            .cleanup_async_with(long_policy, move |_| {
                foreign_retries_cb.fetch_add(1, Ordering::SeqCst);
            })
            .await
            .unwrap_err();
        assert_eq!(
            foreign_retries.load(Ordering::SeqCst),
            0,
            "foreign file must abort retry immediately on attempt 1"
        );
        let msg = format!("{err:#}");
        assert!(!msg.contains("ours-replaced-token-777"));
        assert!(!msg.contains("other-owner-token-888"));
        drop(foreign_reader);
        assert_eq!(stable_id_of(&foreign_path), foreign_id);
        assert_eq!(
            std::fs::read_to_string(&foreign_path).unwrap(),
            "other-owner-token-888"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_trailing_separator_token_file_is_rejected_without_creating_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let missing_dir = dir.path().join("never-created");
        let canon_root = std::fs::canonicalize(dir.path()).unwrap();

        let mut trailing_bs = missing_dir.join("tok").into_os_string();
        trailing_bs.push("\\");
        let mut trailing_fs = missing_dir.join("tok").into_os_string();
        trailing_fs.push("/");
        let mut verbatim_bs = canon_root
            .join("never-created")
            .join("tok")
            .into_os_string();
        verbatim_bs.push("\\");

        for raw in [trailing_bs, trailing_fs, verbatim_bs] {
            let candidate = std::path::PathBuf::from(raw);
            let err = test_publish(&candidate, "rejected-token").unwrap_err();
            let io_err = err
                .downcast_ref::<std::io::Error>()
                .expect("expected io::Error cause");
            assert_eq!(io_err.kind(), std::io::ErrorKind::InvalidInput);
            assert!(
                !missing_dir.exists(),
                "directory must not be created for rejected path {}",
                candidate.display()
            );
        }
    }

    #[test]
    fn tokens_are_long_and_distinct() {
        let (a, b) = (new_token(), new_token());
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
    }

    #[cfg(unix)]
    #[test]
    fn startup_cancellation_skips_or_cleans_up_token_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("cancel.token");

        let pre_cancelled = tokio_util::sync::CancellationToken::new();
        pre_cancelled.cancel();
        let skipped = publish_token_if_active(&path, "skip-tok", &pre_cancelled, || {}).unwrap();
        assert!(skipped.is_none());
        assert!(!path.exists());

        let during = tokio_util::sync::CancellationToken::new();
        let cancel_on_publish = during.clone();
        let cleaned = publish_token_if_active(&path, "during-tok", &during, move || {
            cancel_on_publish.cancel();
        })
        .unwrap();
        assert!(cleaned.is_none());
        assert!(!path.exists());

        let active = tokio_util::sync::CancellationToken::new();
        let guard = publish_token_if_active(&path, "active-tok", &active, || {})
            .unwrap()
            .expect("active startup publishes token");
        assert!(path.exists());
        drop(guard);
        assert!(!path.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_create_race_does_not_rewrite_concurrent_parent_dir_dacl() {
        struct TempDirGuard(std::path::PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let unique = format!(
            "fleet-mcp-race-{}-{:016x}",
            std::process::id(),
            rand::rng().random::<u64>()
        );
        let root = std::env::temp_dir().join(unique);
        std::fs::create_dir(&root).unwrap();
        let _cleanup = TempDirGuard(root.clone());

        let raced_dir = root.join("raced-sub");
        let token_path = raced_dir.join("t.token");
        let raced_for_hook = raced_dir.clone();
        let lock = active_publish_lock();
        let guard = publish_token_if_active_with_hooks(
            &token_path,
            "race-token",
            &lock,
            move || {
                std::fs::create_dir(&raced_for_hook).unwrap();
            },
            |file, bytes| {
                file.write_all(bytes)?;
                file.sync_all()
            },
            || true,
        )
        .unwrap()
        .expect("active publish returns token guard");

        let dir_handle = fleet_core::win_fs::open_dir_walk_no_follow(&raced_dir).unwrap();
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&dir_handle, true).is_err(),
            "concurrently created directory DACL must not be rewritten"
        );
        drop(dir_handle);
        drop(guard);
        assert!(!token_path.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_trailing_dot_and_space_token_leaf_are_rejected_without_touching_existing() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("tok");
        std::fs::write(&existing, "keep-me").unwrap();

        for suffix in [".", " ", ". "] {
            let mut raw = existing.clone().into_os_string();
            raw.push(suffix);
            let candidate = std::path::PathBuf::from(raw);
            let err = test_publish(&candidate, "overwrite-attempt").unwrap_err();
            let io_err = err
                .downcast_ref::<std::io::Error>()
                .expect("expected io::Error cause");
            assert_eq!(io_err.kind(), std::io::ErrorKind::InvalidInput);
            assert!(!err.to_string().contains("tok"), "{err}");
            assert_eq!(std::fs::read_to_string(&existing).unwrap(), "keep-me");
        }
    }

    #[test]
    fn closed_pipe_with_cleanup_failure_exits_nonzero() {
        let pipe_err: Result<()> = Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into());
        let cleanup_err: Result<()> = Err(anyhow::anyhow!(
            "remove token file: sharing violation held past budget"
        ));
        let combined = combine_http_results(pipe_err, cleanup_err).unwrap_err();
        let (code, text) = crate::report(&combined, false, false);
        assert_eq!(code, 1, "cleanup failure must always exit non-zero");
        let text = text.expect("cleanup failure must emit diagnostic text");
        assert!(text.contains("cleanup failed"), "{text}");

        // When cleanup succeeds, a closed stdout pipe still maps to exit 0.
        let pipe_only = combine_http_results(
            Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into()),
            Ok(()),
        )
        .unwrap_err();
        assert_eq!(crate::report(&pipe_only, false, false), (0, None));
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_closed_pipe_with_locked_token_cleanup_exits_nonzero() {
        use std::os::windows::fs::OpenOptionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("locked-pipe.token");
        let mut guard = test_publish(&path, "locked-pipe-token-value-42").unwrap();
        let holder = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(fleet_core::win_fs::SHARE_READ)
            .open(&path)
            .unwrap();
        let policy = CleanupRetryPolicy {
            budget: std::time::Duration::ZERO,
            initial_backoff: std::time::Duration::ZERO,
            max_backoff: std::time::Duration::ZERO,
            max_attempts: Some(1),
        };
        let cleanup_res = guard.cleanup_async_with(policy, |_| {}).await;
        let combined = combine_http_results(
            Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into()),
            cleanup_res,
        )
        .unwrap_err();
        let (code, text) = crate::report(&combined, false, false);
        assert_eq!(code, 1);
        let text = text.expect("failed cleanup must produce diagnostic line");
        assert!(!text.contains("locked-pipe-token-value-42"), "{text}");
        drop(holder);
        drop(guard);
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_queued_signal_wins_over_staged_token_commit() {
        let dir = tempfile::tempdir().unwrap();
        let run_dir = dir.path().join("run");

        // Case 1: queued Ctrl-C and commit request ready before first poll.
        {
            let shutdown = tokio_util::sync::CancellationToken::new();
            let publish_lock = std::sync::Arc::new(active_publish_lock());
            let (ctrl_c_tx, ctrl_c_rx) = tokio::sync::mpsc::channel(1);
            let (_ctrl_break_tx, ctrl_break_rx) = tokio::sync::mpsc::channel(1);
            let (signals, commit_arbiter, signal_task) = spawn_windows_shutdown_signals(
                ctrl_c_rx,
                Some(ctrl_break_rx),
                shutdown.clone(),
                publish_lock.clone(),
            );
            ctrl_c_tx.try_send(()).unwrap();
            let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
            commit_arbiter.tx.send(reply_tx).unwrap();
            tokio::task::yield_now().await;
            assert!(
                !reply_rx.recv().unwrap(),
                "queued Ctrl-C must take priority over commit"
            );
            assert!(is_cancelled(&publish_lock));
            assert!(shutdown.is_cancelled());
            drop(signals);
            signal_task.await.unwrap();
        }

        // Case 2: end-to-end staged publish with Ctrl-C queued before commit arbitration.
        for use_ctrl_break in [false, true] {
            let token_name = if use_ctrl_break {
                "queued-break.token"
            } else {
                "queued-ctrlc.token"
            };
            let path = run_dir.join(token_name);
            let shutdown = tokio_util::sync::CancellationToken::new();
            let publish_lock = std::sync::Arc::new(active_publish_lock());
            let (ctrl_c_tx, ctrl_c_rx) = tokio::sync::mpsc::channel(1);
            let (ctrl_break_tx, ctrl_break_rx) = tokio::sync::mpsc::channel(1);
            let (signals, commit_arbiter, signal_task) = spawn_windows_shutdown_signals(
                ctrl_c_rx,
                Some(ctrl_break_rx),
                shutdown.clone(),
                publish_lock.clone(),
            );
            let (staged_tx, staged_rx) = std::sync::mpsc::channel();
            let path_for_worker = path.clone();
            let lock_for_worker = publish_lock.clone();
            let pub_task = tokio::task::spawn_blocking(move || {
                publish_token_if_active_with_hooks(
                    &path_for_worker,
                    "queued-signal-token",
                    &lock_for_worker,
                    || {},
                    move |file, bytes| {
                        file.write_all(bytes)?;
                        file.sync_all()?;
                        if use_ctrl_break {
                            ctrl_break_tx.try_send(()).unwrap();
                        } else {
                            ctrl_c_tx.try_send(()).unwrap();
                        }
                        staged_tx.send(()).unwrap();
                        Ok(())
                    },
                    move || commit_arbiter.request_commit(),
                )
            });

            // Block the current_thread executor until the worker has synced and
            // queued the signal, so Tokio has not polled the receiver yet.
            staged_rx.recv().unwrap();
            assert!(!is_cancelled(&publish_lock));

            let published = pub_task.await.unwrap().unwrap();
            assert!(published.is_none());
            assert!(!path.exists());
            let leftovers: Vec<_> = std::fs::read_dir(&run_dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .filter(|name| name.starts_with(".mcp-token-"))
                .collect();
            assert!(leftovers.is_empty(), "temp files remained: {leftovers:?}");
            assert!(is_cancelled(&publish_lock));
            assert!(shutdown.is_cancelled());
            drop(signals);
            signal_task.await.unwrap();
        }
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn pre_unlink_cancellation_aborts_without_removing_target() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("existing.token");
        std::fs::write(&path, "prior-token").unwrap();

        let shutdown = tokio_util::sync::CancellationToken::new();
        let cancel_before_unlink = shutdown.clone();
        let proceeded = remove_existing_if_active(&path, &shutdown, move || {
            cancel_before_unlink.cancel();
        })
        .unwrap();
        assert!(!proceeded);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "prior-token");

        let active = tokio_util::sync::CancellationToken::new();
        assert!(remove_existing_if_active(&path, &active, || {}).unwrap());
        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn unix_write_token_pre_unlink_cancellation_leaves_existing_file_intact() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("existing.token");
        write_token(&path, "prior-unix-token").unwrap();

        let shutdown = tokio_util::sync::CancellationToken::new();
        let cancel_before_unlink = shutdown.clone();
        let wrote = write_token_if_active(&path, "new-unix-token", &shutdown, move || {
            cancel_before_unlink.cancel();
        })
        .unwrap();
        assert!(!wrote);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "prior-unix-token");
    }
}
