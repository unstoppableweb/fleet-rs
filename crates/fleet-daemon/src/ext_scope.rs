use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use fleet_core::plugins::{ExtensionConsent, ExtensionOperation, PluginSelection};
use fleet_plugins::PluginRef;
use fleet_protocol::ErrorCode;
use parking_lot::Mutex;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::credentials::ToolRetry;
use crate::ctx::RequestCtx;
use crate::{Kernel, ServiceError, ServiceResult};

struct Admission {
    session: u64,
    activation: u64,
    scope: Arc<Scope>,
    component: Bytes,
    tool: String,
    arguments: String,
}

pub(crate) struct Scope {
    activation: u64,
    approval: ExtensionConsent,
    retired: CancellationToken,
}

impl Scope {
    fn matches(&self, next: &ExtensionConsent) -> bool {
        !next.stale
            && next.stamp.pending_from.is_none()
            && next.is_supported()
            && self.approval.digest == next.digest
            && self.approval.grants == next.grants
            && self.approval.mode.as_str() == next.mode.as_str()
    }
}

#[derive(Default)]
pub(crate) struct Scopes(Mutex<Vec<Arc<Scope>>>);

impl Scopes {
    pub(crate) fn bind(
        &self,
        approval: &ExtensionConsent,
        activation: Option<u64>,
    ) -> Option<Arc<Scope>> {
        let mut scopes = self.0.lock();
        if let Some(scope) = scopes.iter().find(|scope| scope.approval.id == approval.id) {
            return scope.matches(approval).then(|| Arc::clone(scope));
        }
        let scope = Arc::new(Scope {
            activation: activation?,
            approval: approval.clone(),
            retired: CancellationToken::new(),
        });
        scopes.push(Arc::clone(&scope));
        Some(scope)
    }

    pub(crate) fn retain(&self, selection: &PluginSelection) {
        self.0.lock().retain(|scope| {
            let id = &scope.approval.id;
            let keep = selection.is_enabled(id)
                && selection
                    .consent(id)
                    .is_some_and(|next| scope.matches(next));
            if !keep {
                scope.retired.cancel();
            }
            keep
        });
    }

    pub(crate) fn close(&self) {
        for scope in self.0.lock().drain(..) {
            scope.retired.cancel();
        }
    }
}

impl Drop for Scopes {
    fn drop(&mut self) {
        self.close();
    }
}

fn refused() -> ServiceError {
    ServiceError::new(ErrorCode::Unauthorized, "extension tool call refused")
}

impl Kernel {
    async fn approved_extension(
        &self,
        ctx: &RequestCtx,
        extension: &str,
        mut epoch: u64,
        activation: Option<u64>,
    ) -> ServiceResult<(PluginRef, Arc<Scope>)> {
        let mut refreshes = 0;
        loop {
            let result = self
                .extension_at_epoch(ctx, extension, epoch, activation)
                .await;
            #[cfg(test)]
            if result.is_err()
                && let Some(&id) = ctx.caller.session()
            {
                tests::AFTER_REFUSAL.pause(id).await;
            }
            if let Some(approved) = result? {
                return Ok(approved);
            }
            if self.reach.authority_settled(epoch)
                || refreshes >= crate::credentials::AUTHORITY_RECHECKS
            {
                return Err(refused());
            }
            epoch = Self::full_access_authority(&self.reach, &ctx.caller)
                .await
                .map_err(|_| refused())?;
            refreshes += 1;
        }
    }

    async fn extension_at_epoch(
        &self,
        ctx: &RequestCtx,
        extension: &str,
        epoch: u64,
        activation: Option<u64>,
    ) -> ServiceResult<Option<(PluginRef, Arc<Scope>)>> {
        let id = *ctx.caller.session().ok_or_else(refused)?;
        let plugins = &self.deps.plugins;
        let _guard = plugins.selection_lock().lock_owned().await;
        let record = plugins.session_selection(id).await?.ok_or_else(refused)?;
        let entry = plugins.get(extension).await?;
        let approval = record
            .selection
            .active_extension(&entry)
            .filter(|approval| {
                approval.id == extension && approval.allows(ExtensionOperation::Tool)
            })
            .ok_or_else(refused)?;
        let mut retry = ToolRetry::default();
        let caller = std::future::poll_fn(|cx| {
            retry.poll(cx, refused, |retry, _| {
                let Some(recheck) = ctx.list_peer.and_then(|peer| peer.sample(&ctx.caller)) else {
                    return Ok(None);
                };
                self.sessions
                    .with_full_access_caller(
                        retry,
                        &ctx.caller,
                        ctx.tool_credential_generation,
                        epoch,
                        false,
                        |_, _, grant| (recheck(), grant),
                    )
                    .map(Some)
            })
        })
        .await?;
        let Some((verified, granted)) = caller else {
            return Ok(None);
        };
        if !verified {
            return Err(refused());
        }
        #[cfg(test)]
        let granted = granted && !tests::GRANT_REMOVED.is_on(id);
        if !granted {
            return Err(ServiceError::new(
                ErrorCode::Unauthorized,
                "extension tools require a Fleet tool grant for this session",
            ));
        }
        let plugin = crate::plugins::plugin_ref(&entry)?;
        let generation = ctx.tool_credential_generation.ok_or_else(refused)?;
        let scope = self
            .sessions
            .extension_scope(id, generation, approval, activation)
            .ok_or_else(refused)?;
        Ok(Some((plugin, scope)))
    }

    async fn admit_extension(
        &self,
        ctx: &RequestCtx,
        extension: &str,
        tool: &str,
        arguments: &Value,
    ) -> ServiceResult<Admission> {
        static NEXT_ACTIVATION: AtomicU64 = AtomicU64::new(1);
        let session = ctx.tool_credential_generation.ok_or_else(refused)?;
        if !arguments.is_object() {
            return Err(refused());
        }
        let epoch = self.deps.credentials.authority_generation();
        let activation = NEXT_ACTIVATION
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .map_err(|_| refused())?;
        let approved = self
            .approved_extension(ctx, extension, epoch, Some(activation))
            .await?;
        let store = self.deps.plugins.store().clone();
        let name = extension.to_owned();
        let requested = tool.to_owned();
        let (component, tool, approved) = tokio::task::spawn_blocking(move || {
            let (plugin, scope) = &approved;
            let component =
                store.extension_tool(plugin, &name, &scope.approval.grants, &requested)?;
            Some((component, requested, approved))
        })
        .await
        .map_err(|_| ServiceError::unavailable("extension read failed"))?
        .ok_or_else(refused)?;
        #[cfg(test)]
        if let Some(&id) = ctx.caller.session() {
            tests::BEFORE_RECHECK.pause(id).await;
        }
        let (plugin, scope) = self.approved_extension(ctx, extension, epoch, None).await?;
        if plugin != approved.0 || !Arc::ptr_eq(&scope, &approved.1) {
            return Err(refused());
        }
        Ok(Admission {
            session,
            activation,
            scope,
            component,
            tool,
            arguments: arguments.to_string(),
        })
    }
}

#[cfg(test)]
#[path = "ext_scope_tests.rs"]
mod tests;
