use std::collections::HashMap;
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
use tokio::io::join;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle, JoinSet};
use tokio::time::timeout;
use tokio_util::codec::{Framed, LinesCodec};
use tokio_util::sync::CancellationToken;

const LIMIT: usize = 16;
const DEADLINE: Duration = Duration::from_secs(60);

struct Pending {
    id: Value,
    reply: oneshot::Sender<Value>,
    cancel: CancellationToken,
    watch: AbortHandle,
}

#[derive(Debug)]
pub(crate) struct StdioAdmission {
    pub(crate) cancel: CancellationToken,
    reaps: Vec<JoinHandle<bool>>,
    confirmed: bool,
}

impl StdioAdmission {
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
        let McpTransport::Stdio { command, args, env } = spec.transport else {
            continue;
        };
        let policy = excluded
            .iter()
            .fold(EnvPolicy::safe_defaults(), EnvPolicy::remove);
        let policy = env
            .into_iter()
            .fold(policy, |policy, (key, value)| policy.set(key, value));
        let launch = SpawnSpec::new(command)
            .args(args)
            .cwd(cwd)
            .env(policy)
            .label("mcp-stdio")
            .stderr(StdioMode::Null);
        let Ok(mut child) = supervisor.spawn(launch) else {
            notices.push(super::managed_skipped_notice(
                MANAGED_STDIO_UNAVAILABLE.into(),
            ));
            continue;
        };
        let (Some(stdout), Some(stdin)) = (child.take_stdout(), child.take_stdin()) else {
            notices.push(super::managed_skipped_notice(
                MANAGED_STDIO_UNAVAILABLE.into(),
            ));
            reaps.push(tokio::spawn(async move {
                child.shutdown(ShutdownLadder::default()).await.is_ok()
            }));
            continue;
        };
        let mut pipe = Framed::new(
            join(stdout, stdin),
            LinesCodec::new_with_max_length(MAX_MANAGED_MCP_LINE),
        );
        let (requests, receiver) = mpsc::channel(LIMIT);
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

async fn run_stdio<P: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    pipe: &mut Framed<P, LinesCodec>,
    mut requests: mpsc::Receiver<ManagedMcpRequest>,
    mut notify: impl FnMut(Value),
) {
    let mut pending: HashMap<String, Pending> = HashMap::new();
    let mut watches = JoinSet::<(String, bool)>::new();
    loop {
        let (outgoing, ack) = tokio::select! {
            Some(Ok((task, (key, cancelled)))) = watches.join_next_with_id(), if !watches.is_empty() => {
                let Some(active) = pending.get(&key) else { continue };
                if active.watch.id() != task { continue }
                if !cancelled { return }
                (json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":active.id}}), None)
            }
            incoming = pipe.next() => {
                let Some(Ok(line)) = incoming else { return };
                let Ok(message): Result<Value, _> = serde_json::from_str(&line) else { return };
                if message["jsonrpc"] != "2.0" { return }
                let method = message.get("method").and_then(Value::as_str);
                let outgoing = match (method, message.get("id")) {
                    (None, Some(id)) => {
                        if let Some(active) = pending.remove(&id.to_string()) {
                            active.watch.abort();
                            let _ = active.reply.send(message);
                        }
                        continue;
                    }
                    (Some(_), None) => { notify(message); continue; }
                    (Some("ping"), Some(id)) => json!({"jsonrpc":"2.0","id":id,"result":{}}),
                    (Some(_), Some(id)) => json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}}),
                    (None, None) => return,
                };
                (outgoing, None)
            }
            request = requests.recv() => {
                let Some(ManagedMcpRequest { message: outgoing, reply, cancel }) = request else { return };
                if cancel.is_cancelled() || outgoing["jsonrpc"] != "2.0" || !outgoing["method"].is_string() { continue }
                if outgoing["method"] == "notifications/cancelled" {
                    if let Some(active) = pending.get(&outgoing["params"]["requestId"].to_string()) {
                        active.cancel.cancel();
                    }
                    let _ = reply.send(Value::Null);
                    continue;
                }
                let ack = if let Some(id) = outgoing.get("id") {
                    if !(id.is_string() || id.is_i64() || id.is_u64()) { continue }
                    let key = id.to_string();
                    if pending.contains_key(&key) { continue }
                    if pending.len() == LIMIT || watches.len() >= 2 * LIMIT { return }
                    let token = cancel.clone();
                    let watched = key.clone();
                    let watch = watches.spawn(async move {
                        (watched, timeout(DEADLINE, token.cancelled()).await.is_ok())
                    });
                    pending.insert(key, Pending { id: id.clone(), reply, cancel, watch });
                    None
                } else {
                    Some(reply)
                };
                (outgoing, ack)
            }
        };
        let line = outgoing.to_string();
        if line.len() > MAX_MANAGED_MCP_LINE
            || !matches!(timeout(DEADLINE, pipe.send(line)).await, Ok(Ok(())))
        {
            return;
        }
        if let Some(reply) = ack {
            let _ = reply.send(Value::Null);
        }
    }
}
