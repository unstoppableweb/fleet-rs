//! The listener, accept loop, and lifecycle.

use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use data_encoding::BASE64URL_NOPAD;
use fleet_harness::endpoint::ResolvedEndpoint;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rand::RngExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::GatewayConfig;
use crate::error::{GatewayError, Result};
use crate::proxy;
use crate::route::{RouteHandle, RouteInner, RouteSpec};
use crate::state::Shared;
use crate::stats::{GatewayStats, Stats};
use crate::tls;

/// A loopback HTTP broker serving every session's model traffic from one
/// listener.
///
/// Dropping the gateway stops accepting and aborts connections immediately;
/// use [`shutdown`](Self::shutdown) to let in-flight requests finish.
pub struct Gateway {
    shared: Arc<Shared>,
    local_addr: SocketAddr,
    soft_stop: CancellationToken,
    hard_stop: CancellationToken,
    tasks: TaskTracker,
}

impl Gateway {
    /// `127.0.0.1:0`: loopback, ephemeral port.
    pub const DEFAULT_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    /// Binds `addr` and starts serving on the current tokio runtime.
    ///
    /// # Errors
    /// [`GatewayError::NonLoopbackBind`] for a non-loopback `addr` unless
    /// `config.allow_non_loopback`; bind and TLS-setup failures otherwise.
    pub async fn bind(addr: SocketAddr, config: GatewayConfig) -> Result<Self> {
        if !addr.ip().is_loopback() && !config.allow_non_loopback {
            return Err(GatewayError::NonLoopbackBind(addr));
        }
        let tls = tls::client_config(&config).await?;
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|source| GatewayError::Bind { addr, source })?;
        let local_addr = listener
            .local_addr()
            .map_err(|source| GatewayError::Bind { addr, source })?;
        let route_host = if local_addr.ip().is_unspecified() {
            Ipv4Addr::LOCALHOST.into()
        } else {
            local_addr.ip()
        };
        let gateway_authority = SocketAddr::new(route_host, local_addr.port()).to_string();
        let gateway_localhost_authority = format!("localhost:{}", local_addr.port());

        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_nodelay(true);
        http.set_connect_timeout(Some(config.connect_timeout));
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(crate::loopback::PinnedHttp::new(http));
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(config.upstream_pool_idle_timeout)
            .pool_max_idle_per_host(config.upstream_pool_max_idle_per_host)
            .build(connector);

        let max_connections = config.max_connections.max(1);
        // One request reserves at most `u32::MAX` permits (tokio's limit).
        let buffer_budget = config.max_buffered_bytes.min(u32::MAX as usize);
        let shared = Arc::new(Shared {
            routes: DashMap::new(),
            stats: Arc::new(Stats::default()),
            client,
            config,
            gateway_authority,
            gateway_localhost_authority,
            connections_accepted: AtomicU64::new(0),
            connections_active: AtomicU64::new(0),
            unmatched: AtomicU64::new(0),
            buffer_budget: Arc::new(Semaphore::new(buffer_budget)),
            unbuffered: AtomicU64::new(0),
        });
        let soft_stop = CancellationToken::new();
        let hard_stop = CancellationToken::new();
        let tasks = TaskTracker::new();
        tasks.spawn(accept_loop(
            listener,
            Arc::clone(&shared),
            Arc::new(Semaphore::new(max_connections)),
            soft_stop.clone(),
            hard_stop.clone(),
            tasks.clone(),
        ));
        tracing::info!(%local_addr, max_connections, "gateway.started");
        Ok(Self {
            shared,
            local_addr,
            soft_stop,
            hard_stop,
            tasks,
        })
    }

    /// Binds [`DEFAULT_ADDR`](Self::DEFAULT_ADDR).
    ///
    /// # Errors
    /// As [`bind`](Self::bind).
    pub async fn bind_loopback(config: GatewayConfig) -> Result<Self> {
        Self::bind(Self::DEFAULT_ADDR, config).await
    }

    /// The address the listener is bound to.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Registers a route and returns its owning handle.
    ///
    /// # Errors
    /// Invalid upstream URL or header in `spec`; a plain-`http` non-loopback
    /// upstream unless `config.allow_insecure_upstream`.
    pub fn register(&self, spec: RouteSpec) -> Result<RouteHandle> {
        let session = spec.session;
        let inner = Arc::new(RouteInner::build(
            spec,
            self.shared.config.allow_insecure_upstream,
        )?);
        loop {
            let mut raw = [0u8; 32];
            rand::rng().fill(&mut raw);
            let token: Box<str> = BASE64URL_NOPAD.encode(&raw).into();
            // A collision is astronomically unlikely, but the entry API makes
            // it impossible to overwrite a live route.
            if let Entry::Vacant(slot) = self.shared.routes.entry(token.clone()) {
                slot.insert(Arc::clone(&inner));
                let base_url = format!("http://{}/r/{token}", self.shared.gateway_authority);
                tracing::debug!(%session, "gateway.route.registered");
                return Ok(RouteHandle::new(
                    inner,
                    Arc::clone(&self.shared),
                    token,
                    base_url,
                ));
            }
        }
    }

    /// Statistics across all routes.
    #[must_use]
    pub fn stats(&self) -> GatewayStats {
        GatewayStats {
            totals: self.shared.stats.snapshot(),
            routes: self.shared.routes.len(),
            connections_accepted: self.shared.connections_accepted.load(Relaxed),
            connections_active: self.shared.connections_active.load(Relaxed),
            unmatched_requests: self.shared.unmatched.load(Relaxed),
            buffered_bytes: (self.shared.config.max_buffered_bytes.min(u32::MAX as usize)
                - self.shared.buffer_budget.available_permits()) as u64,
            unbuffered_requests: self.shared.unbuffered.load(Relaxed),
        }
    }

    /// Rewrites `base` to point at `route`; see
    /// [`RouteHandle::resolved_endpoint`].
    #[must_use]
    pub fn resolved_endpoint(
        &self,
        route: &RouteHandle,
        base: &ResolvedEndpoint,
    ) -> ResolvedEndpoint {
        route.resolved_endpoint(base)
    }

    /// Stops accepting, lets in-flight requests finish for up to
    /// `config.shutdown_grace`, then drops whatever is left.
    pub async fn shutdown(self) {
        self.soft_stop.cancel();
        self.tasks.close();
        let grace = self.shared.config.shutdown_grace;
        if tokio::time::timeout(grace, self.tasks.wait())
            .await
            .is_err()
        {
            tracing::warn!("gateway.shutdown.grace_expired");
            self.hard_stop.cancel();
            self.tasks.wait().await;
        }
        tracing::info!("gateway.stopped");
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.soft_stop.cancel();
        self.hard_stop.cancel();
    }
}

impl std::fmt::Debug for Gateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gateway")
            .field("local_addr", &self.local_addr)
            .field("routes", &self.shared.routes.len())
            .finish_non_exhaustive()
    }
}

/// Decrements the active-connection gauge on drop.
struct ActiveConnection(Arc<Shared>);

impl Drop for ActiveConnection {
    fn drop(&mut self) {
        self.0.connections_active.fetch_sub(1, Relaxed);
    }
}

async fn accept_loop(
    listener: TcpListener,
    shared: Arc<Shared>,
    permits: Arc<Semaphore>,
    soft_stop: CancellationToken,
    hard_stop: CancellationToken,
    tasks: TaskTracker,
) {
    loop {
        // Take a permit before accepting so excess connections wait in the
        // kernel backlog instead of consuming a task and buffers each.
        let permit = tokio::select! {
            () = soft_stop.cancelled() => break,
            permit = Arc::clone(&permits).acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_closed) => break,
            },
        };
        let accepted = tokio::select! {
            () = soft_stop.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let stream = match accepted {
            Ok((stream, _peer)) => stream,
            Err(error) => {
                // EMFILE and friends: back off instead of spinning.
                tracing::warn!(%error, "gateway.accept.failed");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            }
        };
        shared.connections_accepted.fetch_add(1, Relaxed);
        shared.connections_active.fetch_add(1, Relaxed);
        let active = ActiveConnection(Arc::clone(&shared));
        tasks.spawn(serve_connection(
            stream,
            Arc::clone(&shared),
            soft_stop.clone(),
            hard_stop.clone(),
            (permit, active),
        ));
    }
}

async fn serve_connection(
    stream: TcpStream,
    shared: Arc<Shared>,
    soft_stop: CancellationToken,
    hard_stop: CancellationToken,
    _held: (tokio::sync::OwnedSemaphorePermit, ActiveConnection),
) {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(%error, "gateway.conn.nodelay_failed");
    }
    let header_timeout = shared.config.header_read_timeout;
    let service = service_fn(move |req| {
        let shared = Arc::clone(&shared);
        async move { Ok::<_, Infallible>(proxy::handle(shared, req).await) }
    });
    let conn = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(header_timeout)
        .keep_alive(true)
        .serve_connection(TokioIo::new(stream), service);
    tokio::pin!(conn);

    let result = tokio::select! {
        result = conn.as_mut() => result,
        () = hard_stop.cancelled() => return,
        () = soft_stop.cancelled() => {
            // Finish the in-flight exchange, then close.
            conn.as_mut().graceful_shutdown();
            tokio::select! {
                result = conn.as_mut() => result,
                () = hard_stop.cancelled() => return,
            }
        }
    };
    if let Err(error) = result {
        // Client resets and aborted streams are routine.
        tracing::debug!(%error, "gateway.conn.closed_with_error");
    }
}
