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

#[cfg(test)]
#[path = "stdio_tests.rs"]
mod tests;

const LIMIT: usize = 16;
const DEADLINE: Duration = Duration::from_secs(60);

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

async fn run_stdio<P: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    pipe: &mut Framed<P, LinesCodec>,
    mut requests: mpsc::Receiver<ManagedMcpRequest>,
    mut notify: impl FnMut(Value),
) {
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
            incoming = pipe.next() => {
                let Some(Ok(line)) = incoming else { return };
                let Ok(mut message): Result<Value, _> = serde_json::from_str(&line) else { return };
                if message["jsonrpc"] != "2.0" { return }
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
                    (Some("ping"), Some(id)) => json!({"jsonrpc":"2.0","id":id,"result":{}}),
                    (Some(_), Some(id)) => json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}}),
                    (None, None) => return,
                };
                (outgoing.to_string(), None)
            }
            request = requests.recv() => {
                let Some(ManagedMcpRequest { mut message, reply, cancel }) = request else { return };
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
            || !matches!(timeout(DEADLINE, pipe.send(line)).await, Ok(Ok(())))
        {
            return;
        }
        if let Some(reply) = ack {
            let _ = reply.send(notification_ack.clone());
        }
    }
}
