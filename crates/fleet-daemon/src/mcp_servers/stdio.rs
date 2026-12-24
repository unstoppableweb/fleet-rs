use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::event::EventKind;
use fleet_harness::managed_mcp::{
    MANAGED_STDIO_UNAVAILABLE, MAX_MANAGED_MCP_LINE, ManagedMcp, ManagedMcpRequest,
};
use fleet_harness::{EventSink, McpServerSpec, McpTransport};
use fleet_proc::{EnvPolicy, ShutdownLadder, SpawnSpec, StdioMode, Supervisor};
use futures::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle, JoinSet};
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec};
use tokio_util::sync::CancellationToken;

use super::{ServiceError, ServiceResult};

#[cfg(test)]
#[path = "stdio_tests.rs"]
mod tests;

const LIMIT: usize = 16;
const DEADLINE: Duration = Duration::from_secs(60);

#[cfg(all(test, unix))]
tokio::task_local! {
    pub(crate) static STDIN_POLL: std::cell::RefCell<futures::future::BoxFuture<'static, ()>>;
    pub(crate) static START_ATTEMPT: Box<dyn Fn() -> std::io::Result<()> + Send + Sync>;
}

#[cfg(all(test, unix))]
fn poll_stdin(cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
    STDIN_POLL
        .try_with(|probe| probe.borrow_mut().as_mut().poll(cx))
        .unwrap_or(std::task::Poll::Ready(()))
}

pub(crate) struct StdioCall {
    pub(crate) transport: McpTransport,
    pub(crate) line: String,
    pub(crate) deadline: Instant,
    pub(crate) cancel: CancellationToken,
    pub(crate) shutdown: CancellationToken,
    pub(crate) server_stop: CancellationToken,
}

pub(crate) enum Dispatch<'a> {
    Guarded(
        &'a mut crate::kernel::LocalReadGuard,
        &'a crate::sessions::SessionManager,
        &'a crate::ctx::RequestCtx,
    ),
    #[cfg(test)]
    Fixture,
}

impl Dispatch<'_> {
    async fn spawn(
        &mut self,
        supervisor: &Supervisor,
        spec: SpawnSpec,
    ) -> ServiceResult<fleet_proc::Child> {
        match self {
            Self::Guarded(guard, sessions, ctx) => {
                guard.spawn(sessions, ctx, supervisor, &spec).await
            }
            #[cfg(test)]
            Self::Fixture => supervisor.spawn(spec).map_err(|_| call_failed()),
        }
    }

    async fn send(self, stdin: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> ServiceResult<()> {
        let write = |cx: &mut std::task::Context<'_>| {
            #[cfg(all(test, unix))]
            std::task::ready!(poll_stdin(cx));
            std::pin::Pin::new(&mut *stdin).poll_write(cx, bytes)
        };
        let written = match self {
            Self::Guarded(guard, sessions, ctx) => {
                guard
                    .guarded(sessions, &ctx.caller, ctx.tool_credential_generation, write)
                    .await?
            }
            #[cfg(test)]
            Self::Fixture => std::future::poll_fn(write).await,
        };
        let count = written.map_err(|_| call_failed())?;
        if count == 0 {
            return Err(call_failed());
        }
        stdin
            .write_all(&bytes[count..])
            .await
            .map_err(|_| call_failed())?;
        stdin.flush().await.map_err(|_| call_failed())
    }
}

/// Fleet applies exclusions before it assigns resolved values only to the supervised
/// child's environment. It discards stderr. Call parameters omit `Debug`. Transport
/// errors use fixed messages and never echo stdout, stderr or environment values.
/// As with `admit_stdio`, valid `tools/call` results from the user-configured server
/// pass through unchanged. The server can include sensitive data in those results.
///
/// The caller deadline (at most 60 seconds) bounds the exchange. The shutdown ladder
/// can add about seven seconds. `Timeout` does not mean the tool did not run.
pub(crate) async fn call_stdio(
    supervisor: &Supervisor,
    cwd: &Path,
    excluded: &[String],
    call: StdioCall,
    mut dispatch: Dispatch<'_>,
) -> ServiceResult<Value> {
    let deadline = call.deadline.min(Instant::now() + DEADLINE);
    let check = || {
        check_call(
            &call.shutdown,
            &call.server_stop,
            &call.cancel,
            Instant::now() >= deadline,
        )
    };
    check()?;
    let spec = launch(call.transport, cwd, excluded)
        .filter(|spec| Path::new(spec.program()).is_absolute())
        .ok_or_else(call_failed)?;
    let mut child = dispatch.spawn(supervisor, spec).await?;
    let mut pipe = pipes(&mut child);
    let result = tokio::select! {
        biased;
        () = call.shutdown.cancelled() => Err(call_failed()),
        () = call.server_stop.cancelled() => Err(call_failed()),
        () = call.cancel.cancelled() => Err(call_failed()),
        () = sleep_until(deadline) => Err(call_failed()),
        result = async {
            let pipe = pipe.as_mut().ok_or_else(call_failed)?;
            exchange(pipe, dispatch, call.line).await
        } => result,
    };
    let ladder = ShutdownLadder::default();
    if let Some(mut stdout) = pipe.map(|pipe| pipe.0)
        && result.is_ok()
        && check().is_ok()
    {
        let drain = async {
            let _ = tokio::io::copy(&mut stdout, &mut tokio::io::sink()).await;
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            () = call.shutdown.cancelled() => {},
            () = call.server_stop.cancelled() => {},
            () = call.cancel.cancelled() => {},
            () = sleep_until(deadline) => {},
            _ = timeout(ladder.grace_stdin, child.wait()) => {},
            () = drain => {},
        }
    }
    let reaped = child.shutdown(ladder).await;
    finish_call(check(), reaped, result)
}

pub(crate) fn check_call(
    shutdown: &CancellationToken,
    server_stop: &CancellationToken,
    cancel: &CancellationToken,
    expired: bool,
) -> ServiceResult<()> {
    let cancelled = cancel.is_cancelled();
    if server_stop.is_cancelled() || shutdown.is_cancelled() {
        Err(ServiceError::unavailable("daemon is shutting down"))
    } else if cancelled {
        Err(ServiceError::unavailable("managed MCP call cancelled"))
    } else if expired {
        Err(ServiceError::new(
            fleet_protocol::ErrorCode::Timeout,
            "managed MCP call deadline exceeded",
        ))
    } else {
        Ok(())
    }
}

fn finish_call(
    stop: ServiceResult<()>,
    reaped: fleet_proc::Result<fleet_proc::ShutdownOutcome>,
    result: ServiceResult<Value>,
) -> ServiceResult<Value> {
    stop?;
    reaped.map_err(|_| call_failed())?;
    result
}

fn call_failed() -> ServiceError {
    ServiceError::unavailable(MANAGED_STDIO_UNAVAILABLE)
}

const CALL_ID: u64 = 1;

pub(crate) fn call_line(tool: &str, arguments: serde_json::Map<String, Value>) -> String {
    let mut call =
        json!({"jsonrpc":"2.0","id":CALL_ID,"method":"tools/call","params":{"name":tool}});
    call["params"]["arguments"] = Value::Object(arguments);
    call.to_string()
}

async fn exchange(
    pipe: &mut (impl AsyncRead + Unpin, impl AsyncWrite + Unpin),
    dispatch: Dispatch<'_>,
    line: String,
) -> ServiceResult<Value> {
    const VERSION: &str = "2025-11-25";
    let mut stdout = FramedRead::new(
        &mut pipe.0,
        LinesCodec::new_with_max_length(MAX_MANAGED_MCP_LINE),
    );
    let mut inbox = CallInbox::default();
    let stdin = &mut pipe.1;
    let initialize = json!({"jsonrpc":"2.0","id":0,"method":"initialize","params":{
        "protocolVersion":VERSION, "capabilities":{},
        "clientInfo":{"name":"fleetd","version":env!("CARGO_PKG_VERSION")}
    }});
    let init = inbox
        .request(&mut stdout, stdin, None, Some(0), initialize.to_string())
        .await?;
    inbox.batches = match init["protocolVersion"].as_str() {
        Some("2025-03-26") => true,
        Some(VERSION | "2025-06-18") => false,
        _ => {
            return Err(ServiceError::unavailable(
                "unsupported managed MCP protocol version",
            ));
        }
    };
    if !init["capabilities"]["tools"].is_object()
        || !init["serverInfo"]["name"].is_string()
        || !init["serverInfo"]["version"].is_string()
    {
        return Err(call_failed());
    }
    let initialized = json!({"jsonrpc":"2.0","method":"notifications/initialized"});
    inbox
        .request(&mut stdout, stdin, None, None, initialized.to_string())
        .await?;
    let result = inbox
        .request(&mut stdout, stdin, Some(dispatch), Some(CALL_ID), line)
        .await?;
    let content = result["content"].as_array().ok_or_else(call_failed)?;
    if !content.iter().all(valid_block)
        || result.get("isError").is_some_and(|flag| !flag.is_boolean())
        || result
            .get("structuredContent")
            .is_some_and(|data| !data.is_object())
    {
        return Err(call_failed());
    }
    Ok(result)
}

fn valid_block(block: &Value) -> bool {
    match block["type"].as_str() {
        Some("text") => block["text"].is_string(),
        Some("image" | "audio") => block["data"].is_string() && block["mimeType"].is_string(),
        Some("resource_link") => block["uri"].is_string() && block["name"].is_string(),
        Some("resource") => {
            let resource = &block["resource"];
            resource["uri"].is_string()
                && (resource["text"].is_string() || resource["blob"].is_string())
        }
        _ => false,
    }
}

fn launch(transport: McpTransport, cwd: &Path, excluded: &[String]) -> Option<SpawnSpec> {
    let McpTransport::Stdio { command, args, env } = transport else {
        return None;
    };
    let policy = excluded
        .iter()
        .fold(EnvPolicy::safe_defaults(), EnvPolicy::remove);
    let policy = env
        .into_iter()
        .fold(policy, |policy, (key, value)| policy.set(key, value));
    Some(
        SpawnSpec::new(command)
            .args(args)
            .cwd(cwd)
            .env(policy)
            .label("mcp-stdio")
            .stderr(StdioMode::Null),
    )
}

fn pipes(
    child: &mut fleet_proc::Child,
) -> Option<(tokio::process::ChildStdout, tokio::process::ChildStdin)> {
    Some((child.take_stdout()?, child.take_stdin()?))
}

struct Pending {
    id: Value,
    reply: oneshot::Sender<Value>,
    watch: AbortHandle,
}

fn unavailable(id: &Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32603,"message":MANAGED_STDIO_UNAVAILABLE}})
}

fn cancel_call(pending: &mut HashMap<u64, Pending>, wire: u64) -> Option<String> {
    let active = pending.remove(&wire)?;
    active.watch.abort();
    let _ = active.reply.send(unavailable(&active.id));
    Some(
        json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":wire}})
            .to_string(),
    )
}

#[derive(Debug)]
pub(crate) struct StdioAdmission {
    pub(crate) cancel: CancellationToken,
    reaps: Vec<JoinHandle<bool>>,
    confirmed: bool,
}

impl StdioAdmission {
    #[cfg(test)]
    pub(crate) fn with_test_reap(cancel: CancellationToken, reap: JoinHandle<bool>) -> Self {
        Self {
            cancel,
            reaps: vec![reap],
            confirmed: true,
        }
    }

    pub(crate) async fn reap(&mut self) -> bool {
        self.cancel.cancel();
        while let Some(reap) = self.reaps.last_mut() {
            self.confirmed &= reap.await.unwrap_or(false);
            self.reaps.pop();
        }
        self.confirmed
    }
}

impl Drop for StdioAdmission {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

pub(crate) fn admit_stdio(
    supervisor: &Supervisor,
    cwd: &Path,
    specs: Vec<McpServerSpec>,
    excluded: &[String],
    sink: &EventSink,
    notices: &mut Vec<fleet_core::event::Notice>,
) -> (Option<Arc<ManagedMcp>>, Option<StdioAdmission>) {
    let cancel = CancellationToken::new();
    let mut reaps = Vec::new();
    let (notifications, reverse) = mpsc::channel(LIMIT);
    let mut servers = Vec::new();
    for spec in specs {
        let Some(launch) = launch(spec.transport, cwd, excluded) else {
            continue;
        };
        let Ok(mut child) = supervisor.spawn(launch) else {
            notices.push(super::managed_skipped_notice(
                MANAGED_STDIO_UNAVAILABLE.into(),
            ));
            continue;
        };
        let Some(mut pipe) = pipes(&mut child) else {
            notices.push(super::managed_skipped_notice(
                MANAGED_STDIO_UNAVAILABLE.into(),
            ));
            reaps.push(tokio::spawn(async move {
                child.shutdown(ShutdownLadder::default()).await.is_ok()
            }));
            continue;
        };
        let (requests, receiver) = mpsc::channel(LIMIT + 1);
        servers.push((spec.name.clone(), requests));
        let name = spec.name;
        let reverse = notifications.clone();
        let cancel = cancel.clone();
        let sink = sink.clone();
        reaps.push(tokio::spawn(async move {
            let failed = tokio::select! {
                biased;
                () = cancel.cancelled() => false,
                () = run_stdio(&mut pipe, receiver, |message| {
                    let _ = reverse.try_send((name.clone(), message));
                }) => true,
            };
            drop(pipe);
            let announce = async {
                if failed {
                    let notice = super::managed_skipped_notice(MANAGED_STDIO_UNAVAILABLE.into());
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => {},
                        _ = sink.emit(EventKind::Notice { notice }) => {},
                    }
                }
            };
            let (reaped, ()) = tokio::join!(child.shutdown(ShutdownLadder::default()), announce);
            reaped.is_ok()
        }));
    }
    let handle = (!servers.is_empty()).then(|| {
        Arc::new(ManagedMcp {
            servers,
            notifications: parking_lot::Mutex::new(Some(reverse)),
            cancel: cancel.clone(),
        })
    });
    let admission = (!reaps.is_empty()).then_some(StdioAdmission {
        cancel,
        reaps,
        confirmed: true,
    });
    (handle, admission)
}

fn server_reply(method: &str, id: &Value) -> Value {
    if method == "ping" {
        json!({"jsonrpc":"2.0","id":id,"result":{}})
    } else {
        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}})
    }
}

#[derive(Default)]
struct CallInbox {
    batches: bool,
    replies_closed: bool,
    replies: VecDeque<String>,
    result: Option<Value>,
}

impl CallInbox {
    async fn receive(
        &mut self,
        stdout: &mut FramedRead<impl AsyncRead + Unpin, LinesCodec>,
        expected: Option<u64>,
    ) -> ServiceResult<Option<Value>> {
        let Some(Ok(line)) = stdout.next().await else {
            return Err(call_failed());
        };
        let mut frame: Value = serde_json::from_str(&line).map_err(|_| call_failed())?;
        let batch = frame.is_array();
        let messages = match &mut frame {
            Value::Array(items) if self.batches && !items.is_empty() => items.as_mut_slice(),
            message @ Value::Object(_) => std::slice::from_mut(message),
            _ => return Err(call_failed()),
        };
        let mut replies = Vec::new();
        for message in messages {
            if message["jsonrpc"] != "2.0" {
                return Err(call_failed());
            }
            if let Some(method) = message.get("method") {
                let method = method.as_str().ok_or_else(call_failed)?;
                if message.get("result").is_some() || message.get("error").is_some() {
                    return Err(call_failed());
                }
                if !self.replies_closed
                    && let Some(id) = message.get("id")
                {
                    replies.push(server_reply(method, id));
                }
            } else {
                if expected.is_none()
                    || message["id"].as_u64() != expected
                    || self.result.is_some()
                    || message.get("error").is_some()
                    || !message["result"].is_object()
                {
                    return Err(call_failed());
                }
                self.result = Some(message["result"].take());
            }
        }
        if expected == Some(CALL_ID) && self.result.is_some() {
            return Ok(self.result.take());
        }
        if !replies.is_empty() {
            let line = if batch {
                Value::Array(replies).to_string()
            } else {
                replies[0].to_string()
            };
            if self.replies.len() == LIMIT || line.len() > MAX_MANAGED_MCP_LINE {
                return Err(call_failed());
            }
            self.replies.push_back(line);
        }
        Ok(None)
    }

    async fn request(
        &mut self,
        stdout: &mut FramedRead<impl AsyncRead + Unpin, LinesCodec>,
        stdin: &mut (impl AsyncWrite + Unpin),
        mut dispatch: Option<Dispatch<'_>>,
        id: Option<u64>,
        line: String,
    ) -> ServiceResult<Value> {
        let mut expected = None;
        self.replies.push_back(line);
        loop {
            while let Some(mut line) = self.replies.pop_front() {
                if line.len() > MAX_MANAGED_MCP_LINE {
                    return Err(call_failed());
                }
                line.push('\n');
                let mut write = std::pin::pin!(async {
                    if let Some(dispatch) = dispatch.take() {
                        return dispatch.send(stdin, line.as_bytes()).await;
                    }
                    stdin
                        .write_all(line.as_bytes())
                        .await
                        .map_err(|_| call_failed())?;
                    stdin.flush().await.map_err(|_| call_failed())
                });
                loop {
                    tokio::select! {
                        biased;
                        result = &mut write => {
                            if result.is_err() && expected == Some(CALL_ID) {
                                self.replies.clear();
                                self.replies_closed = true;
                            } else {
                                result?;
                            }
                            break;
                        }
                        received = self.receive(stdout, expected) => {
                            if let Some(result) = received? {
                                return Ok(result);
                            }
                        }
                    }
                }
                expected = id;
            }
            if id.is_none() || self.result.is_some() {
                return Ok(self.result.take().unwrap_or_default());
            }
            if let Some(result) = self.receive(stdout, expected).await? {
                return Ok(result);
            }
        }
    }
}

async fn run_stdio(
    pipe: &mut (impl AsyncRead + Unpin, impl AsyncWrite + Unpin),
    mut requests: mpsc::Receiver<ManagedMcpRequest>,
    mut notify: impl FnMut(Value),
) {
    let mut stdout = FramedRead::new(
        &mut pipe.0,
        LinesCodec::new_with_max_length(MAX_MANAGED_MCP_LINE),
    );
    let mut stdin = FramedWrite::new(&mut pipe.1, LinesCodec::new());
    let mut pending = HashMap::new();
    let mut watches = JoinSet::new();
    let mut sequence = 0u64;
    let notification_ack = json!({"jsonrpc":"2.0","result":{}});
    loop {
        let (line, ack) = tokio::select! {
            joined = watches.join_next(), if !watches.is_empty() => {
                let Some(Ok(wire)) = joined else { continue };
                let Some(line) = cancel_call(&mut pending, wire) else { continue };
                (line, None)
            }
            incoming = stdout.next() => {
                let Some(Ok(line)) = incoming else { break };
                let Ok(mut message): Result<Value, _> = serde_json::from_str(&line) else { break };
                if message["jsonrpc"] != "2.0" { break }
                let method = message.get("method").and_then(Value::as_str);
                let outgoing = match (method, message.get("id")) {
                    (None, Some(id)) => {
                        if let Some(active) = id.as_u64().and_then(|wire| pending.remove(&wire)) {
                            active.watch.abort();
                            message["id"] = active.id;
                            let _ = active.reply.send(message);
                        }
                        continue;
                    }
                    (Some(_), None) => { notify(message); continue; }
                    (Some(method), Some(id)) => server_reply(method, id),
                    (None, None) => break,
                };
                (outgoing.to_string(), None)
            }
            request = requests.recv() => {
                let Some(ManagedMcpRequest { mut message, reply, cancel }) = request else { break };
                if cancel.is_cancelled() { continue }
                let id = message.get("id").cloned();
                if message["jsonrpc"] != "2.0" || !message["method"].is_string()
                    || id.as_ref().is_some_and(|id| !(id.is_string() || id.is_i64() || id.is_u64()))
                {
                    let _ = reply.send(unavailable(&Value::Null));
                    continue;
                }
                if id.is_none() && message["method"] == "notifications/cancelled" {
                    let wire = pending.iter().find_map(|(&wire, active)|
                        (message["params"].get("requestId") == Some(&active.id)).then_some(wire));
                    let Some(line) = wire.and_then(|wire| cancel_call(&mut pending, wire)) else {
                        let _ = reply.send(notification_ack.clone());
                        continue;
                    };
                    (line, Some(reply))
                } else {
                    let wire = sequence;
                    if id.is_some() { message["id"] = json!(wire); }
                    let line = message.to_string();
                    if line.len() > MAX_MANAGED_MCP_LINE || id.as_ref().is_some_and(|id|
                        pending.len() == LIMIT || watches.len() >= 2 * LIMIT || pending.values().any(|active| active.id == *id))
                    {
                        let _ = reply.send(unavailable(id.as_ref().unwrap_or(&Value::Null)));
                        continue;
                    }
                    let ack = if let Some(id) = id {
                        sequence += 1;
                        let watch = watches.spawn(async move {
                            let _ = timeout(DEADLINE, cancel.cancelled()).await;
                            wire
                        });
                        pending.insert(wire, Pending { id, reply, watch });
                        None
                    } else {
                        Some(reply)
                    };
                    (line, ack)
                }
            }
        };
        if line.len() > MAX_MANAGED_MCP_LINE
            || !matches!(timeout(DEADLINE, stdin.send(line)).await, Ok(Ok(())))
        {
            break;
        }
        if let Some(reply) = ack {
            let _ = reply.send(notification_ack.clone());
        }
    }
}
