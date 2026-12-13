use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_core::event::EventKind;
use fleet_harness::managed_mcp::{
    MANAGED_STDIO_UNAVAILABLE, MAX_MANAGED_MCP_LINE, ManagedMcp, ManagedMcpRequest,
};
use fleet_harness::{EventSink, HarnessError, McpServerSpec, McpTransport};
use fleet_proc::{
    Child, EnvPolicy, OrphanRecord, ShutdownLadder, SpawnSpec, StdioMode, Supervisor,
};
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
    cancel: CancellationToken,
    servers: Vec<StdioChild>,
}

#[derive(Debug)]
struct StdioChild {
    name: compact_str::CompactString,
    cancel: CancellationToken,
    reap: Option<JoinHandle<bool>>,
    identity: Option<OrphanRecord>,
    holds_credentials: bool,
    confirmed: bool,
}

pub(crate) fn previous_stdio_exited(path: &Path) -> bool {
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) => return error.kind() == std::io::ErrorKind::NotFound,
    };
    entries.into_iter().all(|entry| {
        let Ok(entry) = entry else { return false };
        let file = entry.path();
        file.extension().is_none_or(|extension| extension != "json")
            || std::fs::read(file).is_ok_and(|bytes| {
                bytes == b"null"
                    || serde_json::from_slice::<OrphanRecord>(&bytes)
                        .is_ok_and(|record| record.exit_confirmed())
            })
    })
}

fn write_evidence(path: &Path, bytes: &[u8]) -> Result<(), HarnessError> {
    crate::server::write_atomic(path, bytes, 0o600)
        .map_err(|_| HarnessError::Unavailable(MANAGED_STDIO_UNAVAILABLE.into()))
}

async fn reap_child(
    child: Child,
    evidence: Option<PathBuf>,
    identity: Option<OrphanRecord>,
) -> bool {
    let stopped = child.shutdown(ShutdownLadder::default()).await.is_ok();
    let confirmed = identity
        .as_ref()
        .map_or(stopped, OrphanRecord::exit_confirmed);
    if confirmed && let Some(path) = evidence {
        let _ = write_evidence(&path, b"null");
    }
    confirmed
}

impl StdioAdmission {
    #[cfg(test)]
    pub(crate) fn with_test_reap(cancel: CancellationToken, reap: JoinHandle<bool>) -> Self {
        Self {
            cancel: cancel.clone(),
            servers: vec![StdioChild {
                name: "test".into(),
                cancel,
                reap: Some(reap),
                identity: None,
                holds_credentials: true,
                confirmed: true,
            }],
        }
    }

    pub(crate) fn revoke_all(&self) {
        self.cancel.cancel();
    }

    pub(crate) fn revoked(&self) -> bool {
        self.servers
            .iter()
            .any(|server| server.cancel.is_cancelled())
    }

    pub(crate) async fn reap(&mut self) -> bool {
        self.revoke_all();
        self.reap_removed(&[], true).await
    }

    pub(crate) fn has_untracked_exit(&self) -> bool {
        self.servers
            .iter()
            .any(|server| !server.confirmed && server.identity.is_none())
    }

    pub(crate) async fn reap_removed(
        &mut self,
        removed: &[compact_str::CompactString],
        require_all: bool,
    ) -> bool {
        for server in &self.servers {
            if removed.contains(&server.name) {
                server.cancel.cancel();
            }
        }
        let mut confirmed = true;
        for server in &mut self.servers {
            if server.cancel.is_cancelled() {
                if let Some(reap) = &mut server.reap {
                    server.confirmed = reap.await.unwrap_or(false);
                    server.reap = None;
                } else if !server.confirmed {
                    server.confirmed = server
                        .identity
                        .as_ref()
                        .is_some_and(OrphanRecord::exit_confirmed);
                }
                confirmed &= server.confirmed || !(require_all || server.holds_credentials);
            }
        }
        confirmed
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
    evidence_dir: &Path,
) -> Result<(Option<Arc<ManagedMcp>>, Option<StdioAdmission>), HarnessError> {
    let cancel = CancellationToken::new();
    let mut admitted = StdioAdmission {
        cancel: cancel.clone(),
        servers: Vec::new(),
    };
    let (notifications, reverse) = mpsc::channel(LIMIT);
    let mut servers = Vec::new();
    for spec in specs {
        let McpTransport::Stdio { command, args, env } = spec.transport else {
            continue;
        };
        let policy = excluded
            .iter()
            .fold(EnvPolicy::safe_defaults(), EnvPolicy::remove);
        let holds_credentials = !env.is_empty();
        let evidence = holds_credentials.then(|| evidence_dir.join(format!("{}.json", spec.name)));
        if let Some(path) = &evidence {
            std::fs::create_dir_all(evidence_dir)
                .map_err(|_| HarnessError::Unavailable(MANAGED_STDIO_UNAVAILABLE.into()))?;
            write_evidence(path, b"pending")?;
        }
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
            if let Some(path) = evidence {
                write_evidence(&path, b"null")?;
            }
            notices.push(super::managed_skipped_notice(
                MANAGED_STDIO_UNAVAILABLE.into(),
            ));
            continue;
        };
        let identity = evidence
            .as_ref()
            .map(|_| OrphanRecord::for_pid(child.pid(), child.pgid(), "managed-stdio"));
        if let (Some(path), Some(identity)) = (&evidence, &identity)
            && let Err(error) = write_evidence(
                path,
                &serde_json::to_vec(identity).unwrap_or_else(|_| b"pending".to_vec()),
            )
        {
            tokio::spawn(reap_child(
                child,
                Some(path.clone()),
                Some(identity.clone()),
            ));
            return Err(error);
        }
        let mut admission = StdioChild {
            name: spec.name.clone(),
            cancel: cancel.child_token(),
            reap: None,
            identity: identity.clone(),
            holds_credentials,
            confirmed: true,
        };
        let (Some(stdout), Some(stdin)) = (child.take_stdout(), child.take_stdin()) else {
            notices.push(super::managed_skipped_notice(
                MANAGED_STDIO_UNAVAILABLE.into(),
            ));
            admission.reap = Some(tokio::spawn(reap_child(child, evidence, identity)));
            admission.cancel.cancel();
            admitted.servers.push(admission);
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
        let cancel = admission.cancel.clone();
        let sink = sink.clone();
        admission.reap = Some(tokio::spawn(async move {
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
            let (reaped, ()) = tokio::join!(reap_child(child, evidence, identity), announce);
            reaped
        }));
        admitted.servers.push(admission);
    }
    let handle = (!servers.is_empty()).then(|| {
        Arc::new(ManagedMcp {
            servers,
            notifications: parking_lot::Mutex::new(Some(reverse)),
            cancel: cancel.clone(),
        })
    });
    Ok((handle, (!admitted.servers.is_empty()).then_some(admitted)))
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
