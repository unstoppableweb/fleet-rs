//! Choosing and preparing a session's endpoint (the session side of
//! [`crate::endpoints`]).
//!
//! The route is decided **once per open**: [`prepare`] picks the profile
//! (explicit, else the harness's default from `config.toml`, else none) and
//! proves its credential resolves, before the session waits for admission;
//! `open.rs` then activates it (registering the gateway route) right before
//! the harness is spawned and ties the route's life to the harness. The
//! chosen profile id is recorded on the session row, so a resumed session is
//! routed through the same profile again (a fresh route, current profile
//! values).

use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::model::{HarnessKind, HarnessRef, Session, SessionState};
use fleet_core::{EndpointId, SessionId};
use fleet_harness::HarnessDriver;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::EventBody;
use fleet_store::WriteCmd;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::SessionManager;
use super::actor::{Command, EndpointCmd};
use super::env::Env;
use super::index::{Live, Slot};
use crate::endpoints::{Prepared, is_antigravity};
use crate::error::{ServiceError, ServiceResult};

pub(super) const NO_SELECT: &str = "This route does not offer the requested select choice.";
const ROUTE_OPEN_PERMITS: u32 = 65_536;
pub(super) const REQUIRED_PROXY_UNSUPPORTED: &str = "not supported for this agent yet";

pub(crate) const INHERITED_NATIVE_ENDPOINT: &str =
    "remove `endpoint`: this Antigravity delegate inherits native sign-in";

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DelegateRouteChoice {
    pub(crate) endpoint_requested: bool,
    pub(crate) proxy_model_inherited: bool,
    pub(crate) proxy_effort_inherited: bool,
}

impl DelegateRouteChoice {
    pub(crate) fn drop_proxy_settings(
        self,
        model: &mut Option<CompactString>,
        effort: &mut Option<CompactString>,
    ) {
        if self.proxy_model_inherited {
            *model = None;
        }
        if self.proxy_effort_inherited {
            *effort = None;
        }
    }
}

#[cfg(feature = "test-support")]
pub(super) static LINEAGE_ROUTE_WAIT_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

#[cfg(feature = "test-support")]
pub(super) static ENDPOINT_CHOICE_WRITE_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

impl SessionManager {
    pub(crate) async fn native_sign_in_in_lineage(&self, session: &Session) -> ServiceResult<bool> {
        self.env.native_sign_in_in_lineage(session).await
    }
}

impl Env {
    pub(super) async fn native_sign_in_in_lineage(&self, session: &Session) -> ServiceResult<bool> {
        if keeps_native(session) {
            return Ok(true);
        }
        self.native_sign_in_in_ancestors(session.parent, session.depth)
            .await
    }

    pub(super) async fn native_sign_in_in_ancestors(
        &self,
        mut ancestor: Option<SessionId>,
        depth: u16,
    ) -> ServiceResult<bool> {
        let invalid_ancestry = || {
            ServiceError::conflict("cannot determine Antigravity routing: invalid session ancestry")
        };
        for _ in 0..depth {
            let row = self
                .get_session(ancestor.ok_or_else(invalid_ancestry)?)
                .await?;
            if keeps_native(&row) {
                return Ok(true);
            }
            ancestor = row.parent;
        }
        if ancestor.is_some() {
            return Err(invalid_ancestry());
        }
        Ok(false)
    }

    pub(super) async fn validate_reopen_endpoint(&self, session: &Session) -> ServiceResult<()> {
        if session.endpoint.is_some()
            && is_antigravity_delegate(session)
            && self.native_sign_in_in_lineage(session).await?
        {
            return Err(conflicting_reopen());
        }
        Ok(())
    }

    /// Routed opens share a permit through `driver.open`. A choice commit
    /// takes every permit for this tree, including through live-row publication.
    async fn lineage_route_permit(
        &self,
        root: SessionId,
        count: u32,
    ) -> ServiceResult<OwnedSemaphorePermit> {
        let permits = {
            let mut trees = self.lineage_route_permits.lock();
            if trees.len() >= 64 {
                trees.retain(|_, permits| Arc::strong_count(permits) > 1);
            }
            Arc::clone(
                trees
                    .entry(root)
                    .or_insert_with(|| Arc::new(Semaphore::new(ROUTE_OPEN_PERMITS as usize))),
            )
        };
        let acquisition = permits.acquire_many_owned(count);
        #[cfg(feature = "test-support")]
        tokio::pin!(acquisition);
        #[cfg(feature = "test-support")]
        tokio::select! {
            biased;
            result = &mut acquisition => return result.map_err(|_| route_ordering_unavailable()),
            () = std::future::ready(()) => LINEAGE_ROUTE_WAIT_PAUSE.pause(root).await,
        }
        acquisition.await.map_err(|_| route_ordering_unavailable())
    }

    pub(super) async fn reserve_tree_route(
        &self,
        root: SessionId,
    ) -> ServiceResult<OwnedSemaphorePermit> {
        self.lineage_route_permit(root, 1).await
    }

    pub(super) async fn commit_endpoint_choice(
        &self,
        row: &Session,
        live: Option<&Live>,
        write: WriteCmd,
    ) -> ServiceResult<()> {
        let _choice = self
            .lineage_route_permit(row.root, ROUTE_OPEN_PERMITS)
            .await?;
        #[cfg(feature = "test-support")]
        ENDPOINT_CHOICE_WRITE_PAUSE.pause(row.id).await;
        self.store().write(write).await?;
        if let Some(live) = live {
            let mut current = live.row.lock();
            current.endpoint = row.endpoint;
            current.native_sign_in = row.native_sign_in;
        }
        Ok(())
    }

    /// Endpoint changes are serialized with sends, starts and every row edit.
    pub(super) async fn update_endpoint(
        self: &Arc<Self>,
        id: SessionId,
        endpoint: Option<EndpointId>,
        origin: crate::ctx::OpenOrigin,
    ) -> ServiceResult<Session> {
        self.check_open()?;
        match self.index.get(id) {
            Some(Slot::Live(live)) => live
                .call(|reply| {
                    Command::Endpoint(Box::new(EndpointCmd {
                        endpoint,
                        origin,
                        reply,
                        failure: None,
                    }))
                })
                .await
                .map_err(|e| e.into_service(id)),
            Some(Slot::Opening(_)) => Err(ServiceError::conflict(format!(
                "session {id} is starting or being edited; retry"
            ))),
            None => {
                let _claim = self.claim(id).map_err(|_| {
                    ServiceError::conflict("session is starting or being edited; retry")
                })?;
                let mut row = self.load(id).await?;
                authorize_endpoint_change(
                    self,
                    &row,
                    endpoint,
                    origin == crate::ctx::OpenOrigin::Person,
                )?;
                self.require_managed_stdio_exit(id)?;
                if row.endpoint == endpoint {
                    // The same route: only the choice may be new.
                    let choice = Some(endpoint.is_none());
                    if row.native_sign_in != choice {
                        row.native_sign_in = choice;
                        self.commit_endpoint_choice(
                            &row,
                            None,
                            WriteCmd::UpsertSession(row.clone()),
                        )
                        .await?;
                        self.bus().publish(EventBody::SessionUpserted(row.clone()));
                    }
                    return Ok(row);
                }
                if !matches!(row.state, SessionState::Parked | SessionState::Stopped) {
                    return Err(ServiceError::conflict(
                        "only idle, parked or stopped sessions can change authentication",
                    ));
                }
                if row.pending_plan.is_some() || !row.background.is_empty() {
                    return Err(ServiceError::conflict(
                        "session has pending approvals or background work",
                    ));
                }
                if let Some(why) = self.resume_blocker(&row) {
                    return Err(ServiceError::unsupported(why));
                }
                self.validate_endpoint(&row, endpoint).await?;
                row.endpoint = endpoint;
                row.native_sign_in = Some(endpoint.is_none());
                self.commit_endpoint_choice(&row, None, WriteCmd::UpsertSession(row.clone()))
                    .await?;
                self.bus().publish(EventBody::SessionUpserted(row.clone()));
                Ok(row)
            }
        }
    }

    /// Resolve credentials before disrupting a live conversation. No default
    /// selection and no fallback: `None` always means native authentication.
    pub(super) async fn validate_endpoint(
        &self,
        row: &Session,
        endpoint: Option<EndpointId>,
    ) -> ServiceResult<()> {
        let driver = self.driver_for(row.harness.kind)?;
        let mut harness = row.harness.clone();
        resolve_agent(&mut harness, &*driver);
        if row.endpoint.is_some() != endpoint.is_some() && is_antigravity(&harness) {
            return Err(ServiceError::unsupported(
                "native and routed Antigravity conversations use separate homes; create a new session",
            ));
        }
        if endpoint.is_some()
            && !driver
                .capabilities(harness.agent.as_deref())
                .endpoint_routing
        {
            return Err(ServiceError::unsupported(
                "this harness cannot route an endpoint",
            ));
        }
        if let Some(choice) = &row.select
            && !choice
                .offered_by(&driver.select_options_for_route(harness.agent.as_deref(), endpoint))
        {
            return Err(ServiceError::invalid(NO_SELECT));
        }
        prepare(self, endpoint, true, &harness, row.model.as_deref()).await?;
        Ok(())
    }
}

fn route_ordering_unavailable() -> ServiceError {
    ServiceError::unavailable("session route ordering is unavailable")
}

pub(super) fn authorize_endpoint_change(
    env: &Env,
    row: &Session,
    endpoint: Option<EndpointId>,
    can_choose_endpoint: bool,
) -> ServiceResult<()> {
    if !can_choose_endpoint
        && endpoint.is_some()
        && (row.endpoint != endpoint || row.native_sign_in == Some(true))
    {
        return Err(ServiceError::new(
            ErrorCode::Unauthorized,
            "only the person can select a different endpoint or clear native sign-in",
        ));
    }
    if env
        .drivers
        .get(row.harness.kind)
        .and_then(|driver| driver.required_account_proxy(row.harness.agent.as_deref()))
        .is_some()
    {
        return Err(ServiceError::unsupported(REQUIRED_PROXY_UNSUPPORTED));
    }
    Ok(())
}

fn keeps_native(row: &Session) -> bool {
    row.native_sign_in.unwrap_or(row.endpoint.is_none())
}

pub(super) fn is_antigravity_delegate(session: &Session) -> bool {
    session.parent.is_some() && is_antigravity(&session.harness)
}

pub(super) fn conflicting_reopen() -> ServiceError {
    ServiceError::unsupported(
        "an ancestor requires native sign-in; create a new delegate instead of reopening this proxy conversation",
    )
}

pub(super) fn resolve_agent(harness: &mut HarnessRef, driver: &dyn HarnessDriver) {
    if harness.kind == HarnessKind::Acp && harness.agent.is_none() {
        harness.agent = driver.default_agent().map(Into::into);
    }
}

/// The profile a session uses, prepared; `None` = the harness's own
/// authentication.
///
/// `requested` wins; otherwise the default for the harness family applies
/// unless `opt_out`.
///
/// # Errors
///
/// `NotFound` for an unknown profile, `InvalidRequest` when its wire API does
/// not suit the harness or its credential cannot be read.
pub(super) async fn prepare(
    env: &Env,
    requested: Option<EndpointId>,
    opt_out: bool,
    harness: &HarnessRef,
    model: Option<&str>,
) -> ServiceResult<Option<Prepared>> {
    let endpoints = &env.deps.endpoints;
    let driver = env.driver_for(harness.kind)?;
    let required = driver.required_account_proxy(harness.agent.as_deref());
    let id = match (requested, opt_out, required) {
        (None, false, Some((_, Some(name)))) => endpoints
            .find_by_name(name)
            .await?
            .map(|info| info.profile.id),
        (None, false, None) => endpoints.default_for(harness).await?,
        _ => requested,
    };
    match id {
        Some(id) => endpoints
            .prepare(id, harness, model, required.map(|(api, _)| api))
            .await
            .map(Some),
        None if required.is_some() => Err(ServiceError::invalid(
            "this agent requires an account-proxy endpoint",
        )),
        None => Ok(None),
    }
}
