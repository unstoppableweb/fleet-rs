use std::collections::HashSet;
use std::path::PathBuf;

use fleet_core::mcp_servers::{McpServerSource, McpServerStatus};
use fleet_protocol::{CallSessionMcpTool, ErrorCode};
use tokio::sync::Notify;

use super::{
    CompactString, McpServerConfig, McpServerName, McpServerService, McpServerTransport, Mutex,
    SecretSlot, SelectionScope, ServiceError, ServiceResult, SessionId, SpecTransport,
};

#[derive(Default)]
pub(crate) struct ActiveCalls {
    sessions: Mutex<HashSet<SessionId>>,
    empty: Notify,
}

struct Permit<'a>(&'a ActiveCalls, SessionId);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut active = self.0.sessions.lock();
        active.remove(&self.1);
        if active.is_empty() {
            self.0.empty.notify_waiters();
        }
    }
}

impl ActiveCalls {
    pub(crate) fn admit(&self, session: SessionId) -> ServiceResult<impl Drop + '_> {
        let mut active = self.sessions.lock();
        if active.len() >= 16 || !active.insert(session) {
            return Err(ServiceError::new(
                ErrorCode::ResourceExhausted,
                "managed MCP call limit reached",
            ));
        }
        Ok(Permit(self, session))
    }

    pub(crate) async fn drain(&self) {
        loop {
            let empty = self.empty.notified();
            if self.sessions.lock().is_empty() {
                return;
            }
            empty.await;
        }
    }
}

pub(super) fn selected_names(
    conn: &fleet_store::Connection,
    session: SessionId,
) -> fleet_store::Result<Vec<CompactString>> {
    let mut selected = fleet_store::plugins::selection(conn, SelectionScope::Session(session))?
        .unwrap_or_default()
        .selection;
    selected
        .validate()
        .map_err(|_| fleet_store::StoreError::Corrupt("invalid session selection".into()))?;
    selected.normalize();
    Ok(selected.mcp_servers)
}

pub(super) fn env_names(config: &McpServerConfig) -> impl Iterator<Item = String> {
    config
        .slots()
        .into_iter()
        .filter_map(|(_, slot)| match slot {
            SecretSlot::Ref(reference) => reference.0.strip_prefix("env:").map(str::to_owned),
            _ => None,
        })
}

impl McpServerService {
    pub(crate) async fn prepare_call(
        &self,
        session: SessionId,
        opened: &[(CompactString, u64)],
        grants: &[crate::policy::McpCliReadGrant],
        call: &CallSessionMcpTool,
    ) -> ServiceResult<(PathBuf, Vec<String>, SpecTransport)> {
        let refused =
            || ServiceError::new(ErrorCode::Unauthorized, "managed MCP tool not permitted");
        let unavailable = || ServiceError::unavailable("managed MCP server unavailable");
        let revision = opened
            .iter()
            .find(|(name, _)| name.as_str() == call.server.as_str())
            .map(|(_, revision)| *revision)
            .ok_or_else(refused)?;
        if !grants.iter().any(|grant| {
            grant.server == call.server
                && grant.revision.get() == revision
                && grant.tool == call.tool
        }) {
            return Err(refused());
        }
        let name = call.server.clone();
        let lock = self.lock(&name);
        let _held = lock.mutex.lock().await;
        let (cwd, excluded, entry) = self
            .db
            .read(move |conn| {
                let selected = selected_names(conn, session)?;
                if !selected
                    .iter()
                    .any(|server| server.as_str() == name.as_str())
                {
                    return Ok(None);
                }
                let Some(row) = fleet_store::sessions::get(conn, session)? else {
                    return Ok(None);
                };
                let mut excluded = Vec::new();
                let mut target = None;
                for server in selected {
                    let server = server.parse::<McpServerName>().map_err(|_| {
                        fleet_store::StoreError::Corrupt("invalid managed MCP name".into())
                    })?;
                    let Some(entry) = fleet_store::mcp_servers::get(conn, &server)? else {
                        return Ok(None);
                    };
                    excluded.extend(env_names(&entry.config));
                    if server == name {
                        target = Some(entry);
                    }
                }
                Ok(target.map(|entry| (row.cwd, excluded, entry)))
            })
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(refused)?;
        if entry.revision != revision || entry.config.source != McpServerSource::User {
            return Err(refused());
        }
        let McpServerTransport::Stdio { command, .. } = &entry.config.transport else {
            return Err(ServiceError::unsupported(
                "managed MCP calls require a stdio server",
            ));
        };
        if !std::path::Path::new(command).is_absolute() {
            return Err(refused());
        }
        if entry.status != McpServerStatus::Ready {
            return Err(unavailable());
        }
        tracing::info!(
            target: "fleet::audit",
            method = "call_session_mcp_tool", session = %session, server = %call.server,
            tool = %call.tool,
            "allowed: managed MCP tool call"
        );
        let spec = self
            .spec_for(&entry, None, &mut Vec::new())
            .await
            .map_err(|_| unavailable())?;
        Ok((cwd, excluded, spec.transport))
    }
}

#[tokio::test]
async fn call_capacity_drains_after_the_last_release() {
    let calls = ActiveCalls::default();
    let permits: Vec<_> = (0..16)
        .map(|_| calls.admit(SessionId::new()).unwrap())
        .collect();
    assert!(calls.admit(SessionId::new()).is_err());
    let mut drain = std::pin::pin!(calls.drain());
    assert!(futures::poll!(&mut drain).is_pending());
    drop(permits);
    assert!(futures::poll!(drain).is_ready());
    assert!(calls.admit(SessionId::new()).is_ok());
}
