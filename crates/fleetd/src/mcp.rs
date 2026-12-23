//! The daemon's HTTP MCP listeners (both loopback-only, both optional).
//!
//! - **Per-session tool route** (`/s/mcp`, always on when
//!   `[daemon] delegation = true`): serves each session's fleet-tool host to
//!   harnesses that cannot take tools in-band. Authenticated by per-session
//!   bearer tokens the broker issues and revokes; see
//!   `fleet_daemon::broker::ToolRoutes`.
//! - **External MCP endpoint** (`/mcp`, `[daemon.mcp_http] enabled = true`):
//!   the fleet management tool surface for any MCP host, authenticated with a
//!   token generated per run into `run/mcp.token` (mode 0600). The token is
//!   written only after the listener is bound; if the endpoint cannot start
//!   (address in use, token unwritable) the daemon logs it, reports it in
//!   `daemon_status`, and runs without it. A non-loopback address in the
//!   config is still fatal.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context as _;
use fleet_daemon::Kernel;
use fleet_daemon::server::{InstanceLock, new_token};
use fleet_mcp::{McpOptions, SESSION_ROUTE_PATH, bind_http, bind_session_route};
use fleet_protocol::McpHttpInfo;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// How long a stopping listener may take to drain before it is aborted.
const STOP_GRACE: Duration = Duration::from_secs(2);

/// The running listeners.
#[derive(Default)]
pub(crate) struct Listeners {
    running: Vec<(CancellationToken, JoinHandle<()>)>,
}

impl Listeners {
    /// Stops every listener (gracefully, then forcibly).
    pub(crate) async fn stop(self) {
        for (shutdown, _) in &self.running {
            shutdown.cancel();
        }
        for (_, task) in self.running {
            let abort = task.abort_handle();
            if tokio::time::timeout(STOP_GRACE, task).await.is_err() {
                abort.abort();
            }
        }
    }
}

fn spawn_serving(listeners: &mut Listeners, server: fleet_mcp::HttpServer, what: &'static str) {
    let shutdown = server.shutdown_token();
    let task = tokio::spawn(async move {
        if let Err(error) = server.serve().await {
            tracing::error!(%error, listener = what, "HTTP MCP listener failed");
        }
    });
    listeners.running.push((shutdown, task));
}

/// Binds the external MCP endpoint, then publishes its token: the file only
/// ever names a token that a listening server accepts, and a bind failure
/// leaves no token behind.
async fn start_external(
    kernel: &Kernel,
    lock: &InstanceLock,
) -> anyhow::Result<(fleet_mcp::HttpServer, String)> {
    let paths = &kernel.deps.paths;
    let token = new_token();
    let mut options = McpOptions::http(fleet_client::Paths::new(&paths.home)).without_spawn();
    options.connect.build_id = kernel.deps.config.build_id.as_str().into();
    let server = bind_http(kernel.deps.config.mcp_http.addr, &token, options)
        .await
        .context("bind the HTTP MCP endpoint")?;
    let addr = server.local_addr().context("HTTP MCP address")?;
    lock.write_mcp_token(&paths.mcp_token, token.as_bytes())
        .context("write the HTTP MCP token")?;
    kernel.sessions.exclude_mcp_token(&token);
    Ok((server, format!("http://{addr}/mcp")))
}

/// Binds and starts the listeners the configuration asks for, and publishes
/// where they are (`Kernel::set_mcp_http`, the broker's token route). Call
/// before the client-facing server binds, so the discovery file includes the
/// endpoint.
pub(crate) async fn start(kernel: &Kernel, lock: &InstanceLock) -> anyhow::Result<Listeners> {
    let config = &kernel.deps.config;
    let mut listeners = Listeners::default();

    if config.delegation {
        let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
        let server = bind_session_route(loopback, kernel.broker.routes())
            .await
            .context("bind the per-session tool route")?;
        let addr = server.local_addr().context("per-session route address")?;
        kernel
            .broker
            .routes()
            .set_endpoint(format!("http://{addr}{SESSION_ROUTE_PATH}"));
        tracing::info!(%addr, "per-session tool route listening");
        spawn_serving(&mut listeners, server, "session tools");
    }

    if config.mcp_http.enabled {
        match start_external(kernel, lock).await {
            Ok((server, url)) => {
                tracing::info!(%url, token_file = %kernel.deps.paths.mcp_token.display(), "HTTP MCP endpoint listening");
                kernel.set_mcp_http(McpHttpInfo { url, error: None });
                spawn_serving(&mut listeners, server, "mcp");
            }
            // A non-loopback `addr` is a configuration error, and a daemon
            // that ignored it would run with a different exposure than the
            // file says: fail fast like any invalid config.
            Err(error)
                if matches!(
                    error.downcast_ref::<fleet_mcp::Error>(),
                    Some(fleet_mcp::Error::NotLoopback(_))
                ) =>
            {
                return Err(error);
            }
            Err(error) => {
                // The endpoint is an optional convenience (the port is taken,
                // the token file is unwritable): it must not take the daemon,
                // and every running agent, down. Say so in the log and in
                // `fleet status`, remove any stale token, and carry on.
                let _ = std::fs::remove_file(&kernel.deps.paths.mcp_token);
                let reason = format!("{error:#}");
                tracing::error!(error = %reason, "the HTTP MCP endpoint could not start; continuing without it");
                kernel.set_mcp_http(McpHttpInfo {
                    url: String::new(),
                    error: Some(reason),
                });
            }
        }
    }
    Ok(listeners)
}
