//! The per-session [`ToolHost`]: validates the call and dispatches it.

use std::borrow::Cow;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use fleet_core::SessionId;
use fleet_core::model::Session;
use fleet_harness::{ToolCallCtx, ToolDef, ToolHost, ToolOutput};
use fleet_protocol::ErrorCode;
use serde_json::Value;

use super::Inner;
use super::args::{
    FocusedResponseArgs, GetBaseArgs, MAX_FOCUSED_RESPONSE_BYTES, SetBaseArgs, parse,
};
use super::catalog;
use super::error::ToolError;
use crate::ctx::RequestCtx;
use crate::error::{ServiceError, ServiceResult};

/// Serves the fleet tools for exactly one session. Identity is the instance:
/// there is no argument a model could set to act as someone else.
struct FleetToolHost {
    broker: Weak<Inner>,
    session: SessionId,
}

pub(super) fn make(broker: Weak<Inner>, session: SessionId) -> Arc<dyn ToolHost> {
    Arc::new(FleetToolHost { broker, session })
}

#[async_trait]
impl ToolHost for FleetToolHost {
    fn tools(&self) -> Vec<ToolDef> {
        catalog::defs().to_vec()
    }

    async fn call(&self, ctx: ToolCallCtx, name: &str, args: Value) -> ToolOutput {
        let Some(inner) = self.broker.upgrade() else {
            return ToolError::shutting_down().into_output();
        };
        tool_output(inner.call_tool(self.session, ctx, name, args, None).await)
    }
}

fn tool_output(result: Result<Value, ToolError>) -> ToolOutput {
    match result {
        Ok(value) => ToolOutput::ok(value.to_string()),
        Err(error) => error.into_output(),
    }
}

#[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
mod native {
    use fleet_core::plugins::{ExtensionConsent, ExtensionOperation};
    use fleet_protocol::request::{ExtensionAction, RunExtension};
    use fleet_protocol::response::ExtensionOutcome;
    use sha2::{Digest, Sha256};
    use std::task::Poll;

    use super::{
        Arc, RequestCtx, SessionId, ToolCallCtx, ToolDef, ToolError, ToolHost, ToolOutput, Value,
        Weak, async_trait,
    };

    struct Host {
        base: Arc<dyn ToolHost>,
        kernel: Weak<crate::Kernel>,
        proof: Arc<(SessionId, u64)>,
        can_list: Box<dyn Fn() -> bool + Send + Sync>,
        tools: Vec<ToolDef>,
    }

    impl crate::Deps {
        pub(crate) fn tool_fingerprint(
            approval: &fleet_core::plugins::ExtensionConsent,
        ) -> Option<[u8; 32]> {
            if !crate::Kernel::pinned(approval) || !approval.allows(ExtensionOperation::Tool) {
                return None;
            }
            let key = (&approval.digest, &approval.grants, approval.mode.as_str());
            Some(Sha256::digest(serde_json::to_vec(&key).ok()?).into())
        }

        pub(crate) fn extension_key(approvals: &[ExtensionConsent]) -> Option<[u8; 32]> {
            let keys: Vec<_> = approvals.iter().filter_map(Self::tool_fingerprint).collect();
            (!keys.is_empty()).then(|| Sha256::digest(keys.as_flattened()).into())
        }

        pub(crate) async fn extension_host(
            &self,
            session: SessionId,
            generation: u64,
            base: &Arc<dyn ToolHost>,
            can_list: impl Fn() -> bool + Send + Sync + 'static,
        ) -> Option<(Arc<dyn ToolHost>, [u8; 32])> {
            let selection = self
                .plugins
                .session_selection(session)
                .await
                .ok()??
                .selection;
            let mut tools = Vec::new();
            let mut approved = Vec::new();
            for approval in &selection.extensions {
                if selection.is_enabled(&approval.id)
                    && Self::tool_fingerprint(approval).is_some()
                    && let Some(defs) = self.verified_tools(approval).await
                {
                    tools.extend(defs);
                    approved.push(approval.clone());
                }
            }
            let fingerprint = Self::extension_key(&approved)?;
            let host = Arc::new(Host {
                base: Arc::clone(base),
                kernel: self.extension_kernel.get()?.clone(),
                proof: Arc::new((session, generation)),
                can_list: Box::new(can_list),
                tools,
            });
            Some((host, fingerprint))
        }

        async fn verified_tools(&self, approval: &ExtensionConsent) -> Option<Vec<ToolDef>> {
            let extension = approval.id.clone();
            let entry = self.plugins.get(&extension).await.ok()?;
            if !approval.matches(&entry) {
                return None;
            }
            let plugin = crate::plugins::plugin_ref(&entry).ok()?;
            let grants = approval.grants.clone();
            let store = self.plugins.store().clone();
            let tools = tokio::task::spawn_blocking(move || {
                store.extension_tools(&plugin, &extension, &grants)
            })
            .await
            .ok()??
            .into_iter()
            .map(|tool| ToolDef {
                name: format!("ext_{}__{}", approval.id, tool.name).into(),
                description: tool.description,
                input_schema: Value::Object(tool.input_schema),
            })
            .collect();
            Some(tools)
        }
    }

    #[async_trait]
    impl ToolHost for Host {
        fn tools(&self) -> Vec<ToolDef> {
            let mut tools = self.base.tools();
            if (self.can_list)() {
                tools.extend_from_slice(&self.tools);
            }
            tools
        }

        async fn call(&self, call: ToolCallCtx, name: &str, args: Value) -> ToolOutput {
            let bare = name.strip_prefix("mcp__fleet__").unwrap_or(name);
            let parts = bare.strip_prefix("ext_").and_then(|id| id.split_once("__"));
            let Some((extension, tool)) = parts else {
                return self.base.call(call, name, args).await;
            };
            let Value::Object(arguments) = args else {
                return ToolOutput::error(ExtensionOutcome::USAGE);
            };
            let Some(kernel) = self.kernel.upgrade() else {
                return ToolError::shutting_down().into_output();
            };
            let ctx = RequestCtx {
                native_extension: Some(Arc::clone(&self.proof)),
                ..RequestCtx::internal()
            };
            let request = RunExtension {
                session: None,
                action: ExtensionAction::Call {
                    extension: extension.into(),
                    tool: tool.into(),
                    arguments,
                },
            };
            let (answer, audit) = kernel
                .run_extension(&ctx, request, Some(tokio::time::Instant::now()))
                .await;
            let answer = match audit
                .release(&kernel, &ctx, &answer, &kernel.deps.shutdown, |_| {
                    Poll::Ready(())
                })
                .await
            {
                Ok(()) => {
                    audit.delivered(&answer);
                    answer
                }
                Err(error) => error,
            };
            match answer {
                ExtensionOutcome::Result { text, is_error, .. } => ToolOutput { text, is_error },
                error => ToolOutput::error(
                    error
                        .error_note()
                        .map_or("Do not repeat the call.", |(_, text)| text),
                ),
            }
        }
    }
}

impl super::Broker {
    pub(crate) async fn run_read_tool(
        &self,
        ctx: &RequestCtx,
        name: &str,
        args: Value,
    ) -> crate::error::ServiceResult<ToolOutput> {
        use catalog::{DELEGATE_OUTPUT, DELEGATES, GET_BASE_BRANCH, SESSION_USAGE, SESSIONS};
        #[cfg(test)]
        if let Some(&caller) = ctx.caller.session() {
            self.inner.gates.run_tool_dispatch.pause(caller).await;
        }
        let sessions = &self.inner.sessions;
        let generation = ctx.tool_credential_generation;
        let caller = sessions.tool_caller(&ctx.caller, generation).await?;
        let name = catalog::normalize_name(name);
        if !matches!(
            name,
            SESSIONS | DELEGATES | DELEGATE_OUTPUT | SESSION_USAGE | GET_BASE_BRANCH
        ) {
            return Ok(
                ToolError::invalid("this tool is not available through run tool yet").into_output(),
            );
        }
        let result = self
            .inner
            .call_tool(caller.id, ToolCallCtx::default(), name, args, Some(&caller))
            .await;
        #[cfg(test)]
        self.inner.gates.run_tool_response.pause(caller.id).await;
        sessions.tool_caller(&ctx.caller, generation).await?;
        Ok(tool_output(result))
    }
}

impl Inner {
    /// Runs one tool call of `caller`.
    pub(super) async fn call_tool(
        self: &Arc<Self>,
        caller: SessionId,
        cx: ToolCallCtx,
        name: &str,
        raw: Value,
        admitted: Option<&Session>,
    ) -> Result<Value, ToolError> {
        #[cfg(test)]
        self.gates
            .run_tool_entries
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.closing() {
            return Err(ToolError::shutting_down());
        }
        let name = catalog::normalize_name(name);
        // Every call re-validates the caller: a tool call can outlive its
        // session (a stop racing a running turn), and must then do nothing.
        match name {
            catalog::DELEGATE => self.tool_delegate(caller, cx, parse(raw)?).await,
            catalog::DELEGATE_OUTPUT => self.tool_output(caller, parse(raw)?, admitted).await,
            catalog::DELEGATES => self.tool_delegates(caller, parse(raw)?, admitted).await,
            catalog::DELEGATE_MESSAGE => self.tool_message(caller, parse(raw)?).await,
            catalog::DELEGATE_STOP => self.tool_stop(caller, parse(raw)?).await,
            catalog::SEND_MESSAGE => self.tool_send(caller, parse(raw)?).await,
            catalog::SESSION_USAGE => self.tool_session_usage(caller, parse(raw)?, admitted).await,
            catalog::SESSIONS => self.tool_sessions(caller, parse(raw)?, admitted).await,
            catalog::GET_BASE_BRANCH => self.tool_get_base(caller, parse(raw)?, admitted).await,
            catalog::SET_BASE_BRANCH => self.tool_set_base(caller, parse(raw)?).await,
            catalog::SEND_FOCUSED_RESPONSE => self.tool_focused_response(caller, parse(raw)?).await,
            other => Err(ToolError::invalid(format!(
                "unknown tool `{other}`; the fleet tools are: {}",
                catalog::defs()
                    .iter()
                    .map(|d| d.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))),
        }
    }

    /// Writes the caller's focused response into its own session (the
    /// session this host serves, never one named in the arguments).
    async fn tool_focused_response(
        &self,
        caller: SessionId,
        args: FocusedResponseArgs,
    ) -> Result<Value, ToolError> {
        let text = args.text.trim();
        if text.is_empty() {
            return Err(ToolError::invalid("`text` is empty"));
        }
        if text.len() > MAX_FOCUSED_RESPONSE_BYTES {
            return Err(ToolError::invalid(format!(
                "`text` is {} bytes; the limit is {MAX_FOCUSED_RESPONSE_BYTES}",
                text.len()
            )));
        }
        let item = self
            .sessions
            .write_focused_response(caller, text)
            .await
            .map_err(ToolError::from)?;
        Ok(serde_json::json!({"ok": true, "item": item}))
    }

    async fn tool_get_base(
        &self,
        caller: SessionId,
        _args: GetBaseArgs,
        admitted: Option<&Session>,
    ) -> Result<Value, ToolError> {
        let session = self.read_caller(caller, admitted).await?;
        let id = session
            .worktree_id
            .ok_or_else(|| ToolError::invalid("your session has no worktree"))?;
        let base = self.worktrees.read_base(id).await?;
        serde_json::to_value(base).map_err(|e| ToolError::new("runtime_error", e.to_string()))
    }

    async fn tool_set_base(
        &self,
        caller: SessionId,
        args: SetBaseArgs,
    ) -> Result<Value, ToolError> {
        let session = self.caller(caller).await?;
        let id = session
            .worktree_id
            .ok_or_else(|| ToolError::invalid("your session has no worktree"))?;
        let base = self.worktrees.set_base(id, args.branch()?).await?;
        serde_json::to_value(base).map_err(|e| ToolError::new("runtime_error", e.to_string()))
    }

    pub(super) async fn read_caller<'open>(
        &self,
        id: SessionId,
        admitted: Option<&'open Session>,
    ) -> Result<Cow<'open, Session>, ToolError> {
        match admitted {
            Some(session) => Ok(Cow::Borrowed(session)),
            None => self.caller(id).await.map(Cow::Owned),
        }
    }

    /// The last check of a caller, right before its message goes or is queued.
    pub(super) fn check_caller_live(&self, id: SessionId) -> ServiceResult<()> {
        if self.sessions.is_live(id) {
            return Ok(());
        }
        let ended = "your session is not running; nothing was sent";
        Err(ServiceError::new(ErrorCode::Unauthorized, ended).not_sent())
    }

    /// The caller's session row, if it is a live session that may act: a
    /// tool call comes from a running turn, so `Parked`, `Stopped` and
    /// `Failed` sessions (and hidden ones) are refused.
    pub(super) async fn caller(&self, id: SessionId) -> Result<Session, ToolError> {
        let session = self
            .sessions
            .get_optional(id)
            .await
            .map_err(|_| ToolError::read_unavailable("your session state"))?
            .ok_or_else(|| ToolError::unavailable("your session no longer exists"))?;
        if !session.state.is_live() {
            return Err(ToolError::unavailable(
                "your session is not running; fleet tools can only be used by a live session",
            ));
        }
        Ok(session)
    }
}
