//! The per-session HTTP MCP route: serves an arbitrary [`ToolHost`], chosen
//! per request by bearer token.
//!
//! This is how harnesses that cannot take fleet tools in-band (ACP agents,
//! resumed or forked Codex threads) reach them: the daemon issues each
//! session its own token and a [`ToolHostResolver`] that maps token to the
//! host bound to that session, so **identity is the token** — never a tool
//! argument. Every request (not just the MCP `initialize`) is resolved, so a
//! revoked token stops working at once even on an established MCP session.
//!
//! The same loopback `Host`/`Origin` checks as [`crate::http`] apply; a
//! missing, unknown or revoked token is a bare `401`.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::middleware::{self, Next};
use axum::response::Response;
use fleet_harness::{ToolCallCtx, ToolDef, ToolHost, ToolHostResolver};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    JsonObject, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, RoleServer, ServerHandler};
use tokio_util::sync::CancellationToken;

use crate::error::Result;
use crate::http::{HttpServer, MAX_BODY, bearer, bind_loopback, refuse_non_loopback, unauthorized};

/// URL path of the per-session route.
pub const SESSION_ROUTE_PATH: &str = "/s/mcp";

/// The host a request's token resolved to, attached by the middleware.
#[derive(Clone)]
struct Resolved(Arc<dyn ToolHost>);

/// Serves the host the middleware resolved for the current request.
#[derive(Debug, Clone, Copy)]
struct SessionTools;

impl SessionTools {
    fn host(context: &RequestContext<RoleServer>) -> Result<Arc<dyn ToolHost>, ErrorData> {
        context
            .extensions
            .get::<http::request::Parts>()
            .and_then(|parts| parts.extensions.get::<Resolved>())
            .map(|resolved| Arc::clone(&resolved.0))
            .ok_or_else(|| ErrorData::internal_error("no session identity on the request", None))
    }
}

fn tool_of(def: ToolDef) -> Tool {
    let schema: JsonObject = match def.input_schema {
        serde_json::Value::Object(map) => map,
        _ => JsonObject::new(),
    };
    Tool::new(def.name.to_string(), def.description, schema)
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the trait methods are async; listing tools has nothing to await"
)]
impl ServerHandler for SessionTools {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("fleet", env!("CARGO_PKG_VERSION")))
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let host = Self::host(&context)?;
        Ok(ListToolsResult::with_all_items(
            host.tools().into_iter().map(tool_of).collect(),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let host = Self::host(&context)?;
        let args = serde_json::Value::Object(request.arguments.unwrap_or_default());
        let out = host.call(call_ctx(&context), &request.name, args).await;
        let content = vec![ContentBlock::text(out.text)];
        Ok(if out.is_error {
            CallToolResult::error(content)
        } else {
            CallToolResult::success(content)
        }
        .into())
    }
}

/// What this route knows about a call: the MCP request id is the harness's
/// own call id for it. The turn and transcript item are not carried by the
/// protocol, so they stay unset (the host links calls to a session by the
/// token, not by them).
fn call_ctx(context: &RequestContext<RoleServer>) -> ToolCallCtx {
    ToolCallCtx {
        native_call_id: Some(context.id.to_string().into()),
        ..ToolCallCtx::default()
    }
}

struct Auth {
    resolver: Arc<dyn ToolHostResolver>,
}

/// The per-session route as an axum router, serving [`SESSION_ROUTE_PATH`].
///
/// The caller owns the listener and **must bind it to a loopback address**
/// ([`bind_session_route`] does); the router checks `Host`/`Origin` and the
/// bearer token on every request, including unknown paths.
pub fn session_route_router(
    resolver: Arc<dyn ToolHostResolver>,
    shutdown: &CancellationToken,
) -> Router {
    let config = StreamableHttpServerConfig::default()
        .with_allowed_hosts(["localhost", "127.0.0.1", "::1"])
        .with_allowed_origins(["http://localhost:*", "http://127.0.0.1:*", "http://[::1]:*"])
        .with_max_request_body_bytes(MAX_BODY)
        .with_cancellation_token(shutdown.child_token());
    let service = StreamableHttpService::new(
        || Ok(SessionTools),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    Router::new()
        .nest_service(SESSION_ROUTE_PATH, service)
        .layer(middleware::from_fn_with_state(
            Arc::new(Auth { resolver }),
            authenticate,
        ))
}

async fn authenticate(State(auth): State<Arc<Auth>>, mut request: Request, next: Next) -> Response {
    if let Some(refusal) = refuse_non_loopback(request.headers()) {
        return refusal;
    }
    let Some(host) = bearer(request.headers())
        .filter(|token| !token.is_empty())
        .and_then(|token| auth.resolver.resolve(token))
    else {
        return unauthorized();
    };
    request.extensions_mut().insert(Resolved(host));
    next.run(request).await
}

/// Binds `addr` (loopback only) and prepares the per-session route.
///
/// # Errors
///
/// [`Error::NotLoopback`](crate::Error::NotLoopback) for a non-loopback
/// address, [`Error::Io`](crate::Error::Io) when the bind fails.
pub async fn bind_session_route(
    addr: SocketAddr,
    resolver: Arc<dyn ToolHostResolver>,
) -> Result<HttpServer> {
    let listener = bind_loopback(addr).await?;
    let shutdown = CancellationToken::new();
    let router = session_route_router(resolver, &shutdown);
    Ok(HttpServer {
        listener,
        router,
        shutdown,
    })
}
