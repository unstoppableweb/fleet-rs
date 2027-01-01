//! `create_session`: validation, idempotency, admission, then the open task.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::capabilities::HarnessSelection;
use fleet_core::event::{ContentBlock, Provenance, TurnInput};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Session, SessionState,
};
use fleet_core::session_credential::clean_blocks;
use fleet_core::{OperationId, ProjectId, SessionId, Timestamp, TurnId, WorktreeId};
use fleet_harness::{HarnessDriver, LaunchCancellation, ResumeMode};
use fleet_protocol::ProtoError;
use fleet_protocol::request::CreateSession;
use fleet_protocol::response::SessionCreateReceipt;
use fleet_store::{Operation, OperationState, StoreError, WriteCmd, operations};
use sha2::{Digest as _, Sha256};
use tokio::time::Instant;

use super::actor::FirstTurn;
use super::admission::Wait;
use super::endpoint;
use super::env::{Env, Hold};
use super::fork::{ForkAttempt, ForkRequest};
use super::open::{ForkHistory, OnFailure, OpenParams, OpenRequest, spawn_open_guarded};
use crate::ctx::{Caller, Evidence, OpenOrigin, RequestCtx};
use crate::error::{ServiceError, ServiceResult, UnsentCause};
use crate::reach::{CallerAuthority, Reach, SendGuard};

/// Longest title derived from a prompt, in characters.
const TITLE_CHARS: usize = 60;
/// How long admission may wait when the request has no deadline.
const DEFAULT_ADMISSION_WAIT: Duration = Duration::from_secs(30);
/// Upper bound on a client-supplied deadline.
const MAX_ADMISSION_WAIT: Duration = Duration::from_secs(600);
/// Poll interval while another request with the same idempotency key runs.
const IDEMPOTENT_POLL: Duration = Duration::from_millis(25);

#[cfg(test)]
tokio::task_local! {
    static CREATE_RETRY_WAITING: Arc<tokio::sync::Notify>;
}

fn create_binding(caller: &Caller, method: &str, request: &CreateSession) -> Option<String> {
    let principal = match caller {
        Caller::Internal => serde_json::json!(["internal"]),
        Caller::Person => serde_json::json!(["person"]),
        Caller::Session(caller) if matches!(caller.evidence, Evidence::Tree | Evidence::Both) => {
            let process = caller.harness?;
            serde_json::json!([
                "session-tree",
                caller.session?,
                process.pid,
                process.start_time
            ])
        }
        Caller::Remote(caller) => serde_json::json!(["remote", caller.controller]),
        Caller::Session(_) | Caller::Unverified { .. } => return None,
    };
    let bytes = serde_json::to_vec(&("fleet.create.v2", principal, method, request)).ok()?;
    Some(data_encoding::HEXLOWER.encode(&Sha256::digest(bytes)))
}

fn check_create_binding(op: &Operation, binding: &str) -> ServiceResult<()> {
    let stored = op
        .data
        .get("create_binding")
        .and_then(serde_json::Value::as_str);
    if stored == Some(binding) {
        return Ok(());
    }
    if stored.is_none() && matches!(op.state, OperationState::Accepted | OperationState::Running) {
        return Err(indeterminate_create());
    }
    Err(ServiceError::conflict(
        "the create_session idempotency key does not match this caller and request",
    ))
}

/// Where a child hangs in the delegation tree.
struct Lineage {
    parent: SessionId,
    root: SessionId,
    depth: u16,
    /// Project for a child without a worktree.
    project: Option<ProjectId>,
    /// The checkout a cwd child must be admitted under.
    expect_checkout: Option<super::ExpectedCheckout>,
    route_choice: endpoint::DelegateRouteChoice,
    launch_cancel: Option<LaunchCancellation>,
    admission: Option<Box<fleet_store::broker_delivery::LaunchAdmission>>,
}

pub(crate) struct ChildLaunch {
    pub(crate) guard: Option<SendGuard>,
    pub(crate) launch_guard: Option<SendGuard>,
    pub(crate) route_choice: endpoint::DelegateRouteChoice,
    pub(crate) cancel: Option<LaunchCancellation>,
    pub(crate) admission: Option<Box<fleet_store::broker_delivery::LaunchAdmission>>,
}

pub(super) enum ChoiceSource {
    Requested,
    /// The stored choices of a session that is forked.
    Stored {
        source: SessionId,
        root: SessionId,
        deadline: Instant,
    },
}

#[derive(Default)]
struct CreateOptions<'a> {
    fork: Option<ForkRequest>,
    guard: Option<SendGuard>,
    launch_guard: Option<SendGuard>,
    may_have_dispatched: Option<&'a mut bool>,
}

#[derive(Clone, Copy)]
pub(super) enum CreateAuthority<'a> {
    Fixed(&'a CallerAuthority),
    Current(&'a Arc<Reach>),
}

struct CreatedSession {
    receipt: SessionCreateReceipt,
    delivery_unknown: bool,
}

/// Smallest margin kept between the admission budget and the response
/// deadline.
const MIN_RESPONSE_MARGIN: Duration = Duration::from_millis(200);

/// How long admission may wait under a response deadline of `deadline`:
/// strictly less, so the client is never told `Timeout` while the session it
/// asked for is still queued and about to be created (which a retry would
/// then duplicate). Opening the harness still runs after admission, so a
/// `Timeout` can only mean "may have been applied": use an idempotency key.
fn admission_budget(deadline: Duration) -> Duration {
    let margin = (deadline / 5).max(MIN_RESPONSE_MARGIN);
    deadline.saturating_sub(margin).max(deadline / 2)
}

/// The admission deadline of a request (see [`admission_budget`]).
pub(super) fn deadline_of(ctx: &RequestCtx) -> Instant {
    let wait = ctx
        .meta
        .deadline_ms
        .map_or(DEFAULT_ADMISSION_WAIT, |ms| {
            admission_budget(Duration::from_millis(ms))
        })
        .min(MAX_ADMISSION_WAIT);
    Instant::now() + wait
}

/// How a start for `ctx` waits for room: in the delegates' queue when the
/// broker asked for it ([`RequestCtx::queue`]), else until the request's
/// admission deadline.
pub(super) fn wait_of(ctx: &RequestCtx) -> Wait {
    match &ctx.queue {
        Some(queue) => Wait::Queued(queue.clone()),
        None => ctx
            .meta
            .deadline_ms
            .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)))
            .map_or_else(
                || Wait::Until(deadline_of(ctx)),
                |response| Wait::Request {
                    admission: deadline_of(ctx),
                    response,
                },
            ),
    }
}

/// Display name of a harness selection.
pub(super) fn harness_name(harness: &HarnessRef) -> CompactString {
    if let Some(agent) = &harness.agent {
        return agent.clone();
    }
    match harness.kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "acp",
        HarnessKind::Fake => "fake",
    }
    .into()
}

/// First ~60 characters of the first non-empty line of the prompt, else the
/// harness name.
fn default_title(harness: &HarnessRef, prompt: Option<&TurnInput>) -> CompactString {
    let content = prompt.map_or(&[] as &[ContentBlock], |input| &input.content);
    let from_prompt = clean_blocks(content)
        .iter()
        .find_map(|block| match block {
            ContentBlock::Text { text } => text.lines().map(str::trim).find(|l| !l.is_empty()),
            _ => None,
        })
        .map(|line| line.chars().take(TITLE_CHARS).collect());
    from_prompt.unwrap_or_else(|| harness_name(harness))
}

impl Env {
    pub(super) fn driver_for(&self, kind: HarnessKind) -> ServiceResult<Arc<dyn HarnessDriver>> {
        self.drivers.get(kind).cloned().ok_or_else(|| {
            ServiceError::unsupported(format!("no driver registered for harness {kind:?}"))
        })
    }

    pub(super) async fn create_session(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        req: (CreateSession, ChoiceSource),
    ) -> ServiceResult<Session> {
        Box::pin(self.create_session_inner(ctx, req, None, ctx.create_id, "create_session"))
            .await
            .map(|receipt| receipt.session)
    }

    pub(super) async fn create_session_with_authority(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        req: CreateSession,
        authority: CreateAuthority<'_>,
        create_id: Option<SessionId>,
        method: &'static str,
    ) -> ServiceResult<SessionCreateReceipt> {
        let req = (req, ChoiceSource::Requested);
        self.create_session_inner(ctx, req, Some(authority), create_id, method)
            .await
    }

    async fn create_session_inner(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        (mut req, source): (CreateSession, ChoiceSource),
        authority: Option<CreateAuthority<'_>>,
        create_id: Option<SessionId>,
        method: &'static str,
    ) -> ServiceResult<SessionCreateReceipt> {
        let binding = ctx
            .meta
            .idempotency_key
            .as_ref()
            .and_then(|_| create_binding(&ctx.caller, method, &req));
        self.check_open()?;
        match ctx.meta.idempotency_key.as_deref() {
            None => {
                let (driver, guard) = self.standalone_driver(ctx, &mut req, authority).await?;
                self.create_standalone_attempt(
                    ctx,
                    (req, source),
                    driver,
                    create_id.unwrap_or_default(),
                    None,
                    guard,
                )
                .await
            }
            Some(_) if create_id.is_some() => Err(ServiceError::invalid(
                "a subscribed create cannot take an idempotency key",
            )),
            Some(key) => {
                let binding = binding.ok_or_else(|| {
                    ServiceError::conflict(
                        "a keyed session create requires a verified caller and request",
                    )
                })?;
                self.create_idempotent(ctx, key, (req, source), &binding, authority)
                    .await
            }
        }
    }

    async fn standalone_driver(
        &self,
        ctx: &RequestCtx,
        req: &mut CreateSession,
        authority: Option<CreateAuthority<'_>>,
    ) -> ServiceResult<(Arc<dyn HarnessDriver>, Option<SendGuard>)> {
        let driver = self.driver_for(req.harness.kind)?;
        endpoint::resolve_agent(&mut req.harness, &*driver);
        let requested_mode = req.permission_mode;
        let mode = &mut req.permission_mode;
        let permission_modes = if req.harness.kind == HarnessKind::Acp {
            driver
                .capabilities(req.harness.agent.as_deref())
                .permission_modes
        } else {
            Vec::new()
        };
        let full_access_only = permission_modes.as_slice() == [PermissionMode::FullAccess];
        if full_access_only {
            mode.get_or_insert(PermissionMode::FullAccess);
        }
        let mut guard: Option<SendGuard> = None;
        if let Some(authority) = authority {
            let mode = *mode.get_or_insert(PermissionMode::Ask);
            match authority {
                CreateAuthority::Fixed(authority) => {
                    Reach::check_mode(authority, mode, "create a session")?;
                }
                CreateAuthority::Current(reach) if !ctx.caller.is_person() => {
                    let prompt = req.initial_prompt.as_ref();
                    let files = prompt.is_some_and(|input| !input.attachments.is_empty());
                    let reach = Arc::clone(reach);
                    let caller = ctx.caller.clone();
                    guard = Some(Arc::new(move || {
                        let reach = Arc::clone(&reach);
                        let caller = caller.clone();
                        Box::pin(async move {
                            let auth = reach.authority(&caller).await;
                            Reach::check_mode(&auth, mode, "create a session")?;
                            reach.check_files(&auth, files).await
                        })
                    }));
                    self.check_reopen_guard(guard.as_ref()).await?;
                }
                CreateAuthority::Current(_) => {}
            }
        }
        if full_access_only && *mode != Some(PermissionMode::FullAccess) {
            return Err(ServiceError::invalid("ACP agent requires Full Access"));
        }
        if permission_modes.len() == 1
            && requested_mode.is_some_and(|requested| !permission_modes.contains(&requested))
        {
            return Err(ServiceError::invalid(format!(
                "ACP agent requires {:?}",
                permission_modes[0]
            )));
        }
        crate::endpoints::check_agent_launch(
            &self.deps.config,
            &req.harness,
            ctx.caller.open_origin(),
        )?;
        Ok((driver, guard))
    }

    /// A session hanging under `parent` in the delegation tree.
    pub(super) async fn create_child(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        parent: SessionId,
        req: CreateSession,
    ) -> ServiceResult<Session> {
        self.create_child_with(ctx, parent, req, super::ChildSpec::default())
            .await
    }

    /// [`Env::create_child`] with a pre-allocated id and project.
    pub(super) async fn create_child_with(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        parent: SessionId,
        req: CreateSession,
        spec: super::ChildSpec,
    ) -> ServiceResult<Session> {
        let route_choice = endpoint::DelegateRouteChoice {
            endpoint_requested: req.endpoint.is_some(),
            ..Default::default()
        };
        self.create_child_with_guard(
            ctx,
            parent,
            req,
            spec,
            ChildLaunch {
                guard: None,
                launch_guard: None,
                route_choice,
                cancel: None,
                admission: None,
            },
        )
        .await
    }

    pub(super) async fn create_child_with_guard(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        parent: SessionId,
        req: CreateSession,
        spec: super::ChildSpec,
        launch: ChildLaunch,
    ) -> ServiceResult<Session> {
        self.check_open()?;
        let parent = self.get_session(parent).await?;
        let max = self.deps.limits.current().delegation_depth_cap();
        let depth = parent.depth.saturating_add(1);
        if depth > max {
            return Err(ServiceError::exhausted(
                format!("delegation depth {depth} exceeds the limit of {max}"),
                0,
            ));
        }
        let driver = self.driver_for(req.harness.kind)?;
        let lineage = Lineage {
            parent: parent.id,
            root: parent.root,
            depth,
            project: spec.project.or(parent.project_id),
            expect_checkout: spec.expect_checkout,
            route_choice: launch.route_choice,
            launch_cancel: launch.cancel,
            admission: launch.admission,
        };
        let id = spec.id.unwrap_or_default();
        self.create_inner(
            ctx,
            (req, ChoiceSource::Requested),
            driver,
            id,
            Some(&lineage),
            CreateOptions {
                guard: launch.guard,
                launch_guard: launch.launch_guard,
                ..CreateOptions::default()
            },
        )
        .await
        .map(|created| created.receipt.session)
    }

    /// Runs the create at most once per idempotency key, via the operations
    /// ledger; a retry returns the session the first attempt made.
    async fn create_idempotent(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        key: &str,
        (mut req, source): (CreateSession, ChoiceSource),
        binding: &str,
        authority: Option<CreateAuthority<'_>>,
    ) -> ServiceResult<SessionCreateReceipt> {
        let ledger_key = format!("session.create:{key}");
        let running_data = || {
            serde_json::json!({
                "session": SessionId::new(),
                "create_binding": binding,
            })
        };
        let deadline = deadline_of(ctx);
        let (op, _guard, driver, launch_guard) = loop {
            let lookup_key = ledger_key.clone();
            let existing = self
                .store()
                .read(move |conn| operations::by_idempotency_key(conn, &lookup_key))
                .await?;
            let now = Timestamp::now();
            if let Some(existing) = existing {
                check_create_binding(&existing, binding)?;
                let Some(guard) = InflightGuard::new(self, existing.id) else {
                    #[cfg(test)]
                    let _ = CREATE_RETRY_WAITING.try_with(|waiting| waiting.notify_one());
                    // Another request with this key is executing right now.
                    if Instant::now() >= deadline {
                        return Err(ServiceError::new(
                            fleet_protocol::error::ErrorCode::Timeout,
                            "an identical create_session is still in progress",
                        ));
                    }
                    tokio::time::sleep(IDEMPOTENT_POLL).await;
                    continue;
                };
                let op_id = existing.id;
                let Some(op) = self
                    .store()
                    .read(move |conn| operations::get(conn, op_id))
                    .await?
                else {
                    return Err(indeterminate_create());
                };
                check_create_binding(&op, binding)?;
                match op.state {
                    OperationState::Succeeded => {
                        let sid = recorded_session(&op).ok_or_else(indeterminate_create)?;
                        let initial_turn = match op.data.get("initial_turn") {
                            Some(value) => serde_json::from_value(value.clone())
                                .map_err(|_| indeterminate_create())?,
                            None => None,
                        };
                        let session = self.get_session(sid).await?;
                        return Ok(SessionCreateReceipt {
                            session,
                            initial_turn,
                        });
                    }
                    OperationState::Failed => {
                        if let Some(value) = op.data.get("startup_effort_refusal") {
                            let error: ProtoError = serde_json::from_value(value.clone())
                                .map_err(|_| indeterminate_create())?;
                            return Err(ServiceError::new(error.code, error.message)
                                .unsent(UnsentCause::StartupEffortRefused));
                        }
                        if op
                            .data
                            .get("retry_safe")
                            .and_then(serde_json::Value::as_bool)
                            != Some(true)
                        {
                            return Err(indeterminate_create());
                        }
                    }
                    OperationState::Accepted | OperationState::Running => {
                        return Err(indeterminate_create());
                    }
                }
                let (driver, launch_guard) =
                    self.standalone_driver(ctx, &mut req, authority).await?;
                let op = Operation {
                    state: OperationState::Running,
                    data: running_data(),
                    updated_at: now,
                    ..op
                };
                self.store()
                    .write(WriteCmd::UpsertOperation(op.clone()))
                    .await?;
                break (op, guard, driver, launch_guard);
            }
            let (driver, launch_guard) = self.standalone_driver(ctx, &mut req, authority).await?;
            let id = OperationId::new();
            let Some(guard) = InflightGuard::new(self, id) else {
                continue;
            };
            let op = Operation {
                id,
                kind: "session.create".into(),
                idempotency_key: Some(ledger_key.clone()),
                state: OperationState::Running,
                data: running_data(),
                created_at: now,
                updated_at: now,
            };
            match self
                .store()
                .write(WriteCmd::UpsertOperation(op.clone()))
                .await
            {
                Ok(_) => break (op, guard, driver, launch_guard),
                // Lost the race to a concurrent request with the same key:
                // look the winner up on the next pass.
                Err(StoreError::Constraint(_)) => {}
                Err(e) => return Err(e.into()),
            }
        };

        let id = recorded_session(&op).ok_or_else(indeterminate_create)?;
        let req = (req, source);
        self.create_standalone_attempt(ctx, req, driver, id, Some(op), launch_guard)
            .await
    }

    async fn create_standalone_attempt(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        req: (CreateSession, ChoiceSource),
        driver: Arc<dyn HarnessDriver>,
        id: SessionId,
        op: Option<Operation>,
        guard: Option<SendGuard>,
    ) -> ServiceResult<SessionCreateReceipt> {
        let mut may_have_dispatched = false;
        let result = self
            .create_inner(
                ctx,
                req,
                driver,
                id,
                None,
                CreateOptions {
                    may_have_dispatched: Some(&mut may_have_dispatched),
                    guard,
                    ..CreateOptions::default()
                },
            )
            .await;
        let effort_refused = result
            .as_ref()
            .is_err_and(|error| error.unsent_cause == Some(UnsentCause::StartupEffortRefused));
        if let Some(mut op) = op {
            op.updated_at = Timestamp::now();
            let binding = op.data.get("create_binding").cloned().unwrap_or_default();
            (op.state, op.data) = match &result {
                Ok(created) if !created.delivery_unknown => (
                    OperationState::Succeeded,
                    serde_json::json!({ "session": id, "initial_turn": created.receipt.initial_turn }),
                ),
                Ok(_) => (OperationState::Failed, serde_json::json!({ "session": id })),
                Err(error) if effort_refused => (
                    OperationState::Failed,
                    serde_json::json!({
                        "session": id,
                        "startup_effort_refusal": ProtoError::from(error.clone()),
                    }),
                ),
                Err(error) => (
                    OperationState::Failed,
                    serde_json::json!({
                        "session": id,
                        "error": error.message,
                        "retry_safe": !may_have_dispatched || error.harness_open || error.not_sent,
                    }),
                ),
            };
            op.data["create_binding"] = binding;
            if let Err(error) = self.store().write(WriteCmd::UpsertOperation(op)).await {
                tracing::warn!(%error, "recording create_session outcome failed");
            }
        }
        if may_have_dispatched && effort_refused {
            let _ = self.stop(id).await;
        }
        result.map(|created| created.receipt)
    }

    /// A new top-level session opened on a fork of `source`'s conversation.
    pub(super) async fn create_fork(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        req: (CreateSession, ChoiceSource),
        driver: Arc<dyn HarnessDriver>,
        (source, source_native_id): (SessionId, Option<String>),
        guard: Option<SendGuard>,
        admission_deadline: Instant,
    ) -> ServiceResult<Session> {
        let env = Arc::clone(self);
        let ctx = ctx.clone();
        let (unconfirmed, response) = tokio::sync::oneshot::channel();
        let mut task = tokio::spawn(async move {
            env.create_inner(
                &ctx,
                req,
                driver,
                SessionId::new(),
                None,
                CreateOptions {
                    fork: Some(ForkRequest {
                        source,
                        source_native_id,
                        admission_deadline,
                        unconfirmed,
                    }),
                    guard,
                    ..CreateOptions::default()
                },
            )
            .await
            .map(|created| created.receipt.session)
        });
        tokio::select! {
            result = &mut task => result,
            response = response => match response {
                Ok(error) => return Err(error),
                Err(_) => task.await,
            },
        }
        .map_err(|error| ServiceError::internal(format!("fork task failed: {error}")))?
    }

    async fn inherit_external_root_mark(
        &self,
        root: SessionId,
        id: SessionId,
        notices: &mut Vec<fleet_core::event::Notice>,
    ) -> ServiceResult<bool> {
        let remote = self.deps.canopy.remote_control();
        let origin = {
            let _lock = remote.root_lock(root).await;
            remote.root_mark(root).await?
        };
        let marked = origin.unwrap_or(true);
        if marked {
            remote.mark_external_root(id).await?;
        }
        if origin.is_none() {
            notices.push(super::plugins::notice(
                fleet_core::event::Severity::Warning,
                "fork_origin_unknown",
                "Fleet cannot read a stored record. This fork keeps its external mark even after repair. \
                 Its sessions cannot read live GitHub pull requests through Fleet. \
                 To avoid the mark, start a new local session instead of a fork. \
                 Until Fleet can read the record, new local sessions cannot read live GitHub pull requests \
                 through Fleet either.",
            ));
        }
        Ok(marked)
    }

    async fn create_inner(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        (req, choice_source): (CreateSession, ChoiceSource),
        driver: Arc<dyn HarnessDriver>,
        id: SessionId,
        lineage: Option<&Lineage>,
        options: CreateOptions<'_>,
    ) -> ServiceResult<CreatedSession> {
        let mut notices = Vec::new();
        let mut external_marked = false;
        if let ChoiceSource::Stored { root, deadline, .. } = choice_source {
            let mark = self.inherit_external_root_mark(root, id, &mut notices);
            // An unused mark is harmless if the fork stops before saving a session.
            external_marked = tokio::select! {
                biased;
                () = ctx.cancel.cancelled() => return Err(ServiceError::unavailable("fork request cancelled")),
                () = tokio::time::sleep_until(deadline) => return Err(ServiceError::unavailable("fork admission timed out")),
                result = mark => result?,
            };
        }
        let CreateOptions {
            fork: fork_request,
            guard,
            launch_guard,
            may_have_dispatched,
        } = options;
        let fork = fork_request.as_ref().map(|request| request.source);
        let (fork_guard, guard) = if fork.is_some() {
            (guard, None)
        } else {
            (None, guard)
        };
        let launch_guard =
            launch_guard.or_else(|| lineage.is_none().then(|| guard.clone()).flatten());
        let CreateSession {
            mut harness,
            worktree,
            cwd,
            mut model,
            reasoning_effort,
            select,
            speed,
            permission_mode,
            mut endpoint,
            mut no_endpoint,
            title,
            mut labels,
            initial_prompt,
            plugins,
            mcp_servers,
            disabled_skills,
        } = req;
        endpoint::resolve_agent(&mut harness, &*driver);
        let open_origin = if lineage.is_some() {
            OpenOrigin::Agent
        } else {
            ctx.caller.open_origin()
        };
        self.check_harness_launch(&harness, open_origin)?;
        let mut reasoning_effort = reasoning_effort
            .map(|e| CompactString::from(e.trim()))
            .filter(|e| !e.is_empty());
        super::settings::check_new_effort(reasoning_effort.as_deref())?;
        // Lease an explicit worktree before resolving its root. A cwd-only
        // session first canonicalizes its path, then leases any owned checkout
        // containing that cwd while keeping the actual subdirectory.
        let checkout_context = async {
            let (hold, cwd, project_id, worktree_id) = if let Some(id) = worktree {
                let hold = self.hold(Some(id))?;
                let (cwd, project_id, worktree_id) = self.resolve_cwd(&hold, id).await?;
                (hold, cwd, project_id, worktree_id)
            } else {
                let Some(cwd) = cwd.as_deref() else {
                    return Err(ServiceError::invalid(
                        "either `worktree` or `cwd` is required to create a session",
                    ));
                };
                let (hold, cwd) = self.hold_for_cwd(cwd).await?;
                if let Some(super::ExpectedCheckout(expected)) =
                    lineage.and_then(|l| l.expect_checkout)
                    && hold.worktree_id() != expected
                {
                    return Err(ServiceError::conflict(format!(
                        "{} is no longer the checkout this delegate was given (a later task reused \
                     or recreated it); delegate again",
                        cwd.display()
                    )));
                }
                (hold, cwd, None, None)
            };
            // A delegate in a plain cwd stays in its parent's project.
            let project_id = project_id.or_else(|| lineage.and_then(|l| l.project));
            // A cwd-only session remembers which checkout it was admitted under,
            // so a resume or fork can tell a reused one apart.
            let checkout = if worktree_id.is_none() {
                hold.worktree_id()
            } else {
                None
            };
            let defaults_id = match (project_id, checkout) {
                (None, Some(id)) => Some(self.worktrees.get(id).await?.project_id),
                _ => project_id,
            };
            hold.set_project(defaults_id);
            Ok::<_, ServiceError>((hold, cwd, project_id, worktree_id, checkout, defaults_id))
        };
        let context = if let Some(request) = &fork_request {
            tokio::time::timeout_at(request.admission_deadline, checkout_context)
                .await
                .map_err(|_| {
                    ServiceError::unavailable("the fork checkout could not be prepared in time")
                })??
        } else {
            checkout_context.await?
        };
        let (hold, cwd, project_id, worktree_id, checkout, defaults_id) = context;
        if let Some(lineage) = lineage
            && !no_endpoint
            && crate::endpoints::is_antigravity(&harness)
            && !(ctx.queue.is_some() && lineage.route_choice.endpoint_requested)
            && self
                .native_sign_in_in_ancestors(Some(lineage.parent), lineage.depth)
                .await?
        {
            if lineage.route_choice.endpoint_requested {
                return Err(ServiceError::invalid(endpoint::INHERITED_NATIVE_ENDPOINT));
            }
            lineage
                .route_choice
                .drop_proxy_settings(&mut model, &mut reasoning_effort);
            endpoint = None;
            no_endpoint = true;
        }
        let confirm_startup_effort = reasoning_effort.is_some()
            && lineage.is_none()
            && fork.is_none()
            && harness.kind == HarnessKind::Acp
            && driver.agents().iter().any(|agent| {
                agent.antigravity_preset.is_some()
                    && harness.agent.as_deref() == Some(agent.id.as_str())
            });
        let prepare_route = async |harness: &HarnessRef,
                                   driver: &dyn HarnessDriver,
                                   endpoint,
                                   no_endpoint,
                                   model: Option<&str>,
                                   effort: Option<&str>,
                                   select: Option<&HarnessSelection>,
                                   speed| {
            let endpoint = endpoint::prepare(self, endpoint, no_endpoint, harness, model).await?;
            let endpoint_id = endpoint.as_ref().map(crate::endpoints::Prepared::id);
            if matches!(choice_source, ChoiceSource::Requested)
                && matches!(select, Some(HarnessSelection::DisableNativeSubagents(_)))
                && !driver
                    .capabilities_for_route(harness.agent.as_deref(), endpoint_id)
                    .native_subagents
            {
                return Err(ServiceError::unsupported(
                    "this harness does not support disable_native_subagents",
                ));
            }
            if let Some(HarnessSelection::Acp(choice)) = select
                && (harness.kind != HarnessKind::Acp
                    || !choice.offered_by(&self.deps.endpoints.select_options(
                        driver,
                        harness.agent.as_deref(),
                        endpoint_id,
                    )))
            {
                return Err(ServiceError::invalid(endpoint::NO_SELECT).not_sent());
            }
            if let Some(effort) = effort {
                let caps = driver.capabilities_for_route(harness.agent.as_deref(), endpoint_id);
                let supports_effort = caps.reasoning_effort || confirm_startup_effort;
                if !supports_effort {
                    return Err(ServiceError::unsupported(format!(
                        "the {:?} harness cannot set a reasoning effort",
                        harness.kind
                    )));
                }
                super::settings::check_effort(
                    driver,
                    harness,
                    endpoint_id,
                    model.map(str::trim),
                    effort,
                )
                .await?;
            }
            if let Some(speed) = speed {
                super::settings::check_speed(
                    driver,
                    &self.deps.config.agent_build,
                    harness,
                    model,
                    endpoint.is_some(),
                    speed,
                )
                .await?;
            }
            Ok(endpoint)
        };
        let prepared = if fork.is_none() {
            prepare_route(
                &harness,
                &*driver,
                endpoint,
                no_endpoint,
                model.as_deref(),
                reasoning_effort.as_deref(),
                select.as_deref(),
                speed,
            )
            .await?
        } else {
            None
        };
        // The plugin and managed-MCP choices are decided independently and
        // validated before any resource is taken.
        let mcp_servers = mcp_servers.or_else(|| project_id.is_none().then(Vec::new));
        let selection = self.initial_plugin_selection(
            &harness,
            defaults_id,
            plugins,
            mcp_servers,
            disabled_skills,
        );
        let selection = if let Some(request) = &fork_request {
            tokio::time::timeout_at(request.admission_deadline, selection)
                .await
                .map_err(|_| {
                    ServiceError::unavailable(
                        "the fork plugin selection could not be prepared in time",
                    )
                })??
        } else {
            selection.await?
        };
        let claim = self
            .claim(id)
            .map_err(|_| ServiceError::conflict(format!("session {id} already exists")))?;
        let wait = fork_request.as_ref().map_or_else(
            || wait_of(ctx),
            |request| Wait::Until(request.admission_deadline),
        );
        let mut admitted = self.admit(&wait, hold, &ctx.cancel).await?;
        let admitted_at = Instant::now();
        let attempt = fork_request.map(|request| {
            ForkAttempt::new(
                request,
                id,
                ctx.cancel.clone(),
                admitted_at,
                driver.uses_acp_journal(),
            )
        });
        let mut initial_copies = None;
        let mut attachment_hold = None;
        let complete = Box::pin(async {
            if ctx.cancel.is_cancelled() {
                // The caller left while we queued; nobody will read the result.
                return Err(ServiceError::unavailable(
                    "the requesting client disconnected; session start abandoned",
                ));
            }
            if let Some(l) = lineage {
                // Admission can take long. A parent stopped meanwhile starts no
                // new children: a tree stop's walk could not have seen this one,
                // so it would be left running under a dead tree.
                let parent = self.get_session(l.parent).await?;
                if matches!(
                    parent.state,
                    SessionState::Stopped | SessionState::Failed { .. }
                ) {
                    return Err(ServiceError::conflict(format!(
                        "parent session {} was stopped while the child waited to start",
                        l.parent
                    )));
                }
                #[cfg(feature = "test-support")]
                self.close_pauses.tree_stop.pause(id).await;
            }
            // Held until this session is open (the native fork is done), so no
            // compaction of the source runs between the row read below and the
            // fork (see `source_use`).
            let (mut fork, validation_hold, mut fork_route_permit) = if let Some(source_id) = fork {
                #[cfg(feature = "test-support")]
                self.fork_admitted_pause
                    .pause_with(source_id, admitted_at)
                    .await;
                let hold = self.source_uses.fork(source_id)?;
                let root = self.settled_fork_source(source_id).await?.root;
                #[cfg(feature = "test-support")]
                self.fork_held_pause.pause(source_id).await;
                let permit = if crate::endpoints::is_antigravity(&harness) {
                    Some(
                        self.admit_route_open(root, &mut admitted, &wait, &ctx.cancel)
                            .await?,
                    )
                } else {
                    None
                };
                let source = Box::new(self.settled_fork_source(source_id).await?);
                if source.harness != harness || source.harness.kind != driver.kind() {
                    return Err(ServiceError::conflict(
                        "the source changed harnesses; retry the fork",
                    ));
                }
                if attempt
                    .as_ref()
                    .is_some_and(|attempt| source.native.id != attempt.source_native_id)
                {
                    return Err(ServiceError::conflict(
                        "the source conversation changed; retry the fork",
                    ));
                }
                (Some(source), Some(hold), permit)
            } else {
                (None, None, None)
            };
            let select = match &mut fork {
                Some(source) => source.select.take().filter(|choice| {
                    matches!(**choice, HarnessSelection::DisableNativeSubagents(_))
                }),
                None => select,
            };
            let latest_only = harness.kind == HarnessKind::Acp;
            let mut fork_mode = None;
            let (model, reasoning_effort, speed, endpoint) = if let Some(source) = &mut fork {
                let model = source.model.take();
                let effort = source.reasoning_effort.take();
                super::settings::check_new_effort(effort.as_deref())?;
                let speed =
                    (source.speed != fleet_core::SessionSpeed::Normal).then_some(source.speed);
                let source_endpoint = source
                    .endpoint
                    .filter(|_| source.native_sign_in != Some(true));
                let endpoint = prepare_route(
                    &harness,
                    &*driver,
                    source_endpoint,
                    source_endpoint.is_none(),
                    model.as_deref(),
                    effort.as_deref(),
                    select.as_deref(),
                    speed,
                )
                .await?;
                if fork_route_permit.is_none() {
                    fork_route_permit = Some(
                        self.admit_route_open(source.root, &mut admitted, &wait, &ctx.cancel)
                            .await?,
                    );
                }
                self.check_reopen_guard(fork_guard.as_ref()).await?;
                let Some((attempt, hold)) = attempt.as_ref().zip(validation_hold.as_ref()) else {
                    return Err(ServiceError::internal("missing fork validation"));
                };
                attempt.hold(self.source_uses.capture(hold, &attempt.fence)?);
                if harness.kind == HarnessKind::Codex {
                    self.check_compaction_markers(source.id).await?;
                }
                let current = self.settled_fork_source(source.id).await?;
                if !external_marked {
                    let mark = self.inherit_external_root_mark(current.root, id, &mut notices);
                    tokio::select! {
                        biased;
                        () = ctx.cancel.cancelled() => return Err(ServiceError::unavailable(
                            "the requesting client disconnected; session start abandoned",
                        )),
                        result = mark => {
                            result?;
                        }
                    }
                }
                if current.harness != source.harness {
                    return Err(ServiceError::conflict(
                        "the source changed harnesses; retry the fork",
                    ));
                }
                if current.native_sign_in == Some(true) {
                    if endpoint.is_some() {
                        return Err(ServiceError::conflict(
                            "the source changed to native sign-in; retry the fork",
                        ));
                    }
                    source.native_sign_in = Some(true);
                }
                let source_id = current.id;
                let recorded_point = current.last_turn;
                source.native = current.native;
                labels = current.labels;
                if current.harness.kind == HarnessKind::Codex {
                    let native_outcome = self
                        .store()
                        .read(move |conn| fleet_store::turns::last_native_end(conn, source_id))
                        .await?;
                    source.last_turn = native_outcome.or(recorded_point);
                    fork_mode = Some(ResumeMode::Fork { at: None });
                } else {
                    let point_required = || {
                        if latest_only {
                            ServiceError::conflict(
                                "ACP source has no confirmed latest native point; finish a native turn before retrying",
                            )
                        } else {
                            ServiceError::unsupported(
                                "the source has no recorded native fork point",
                            )
                        }
                    };
                    let latest_conversation = source
                        .native
                        .id
                        .as_ref()
                        .filter(|_| latest_only)
                        .map(|id| (current.harness.clone(), id.clone()));
                    let (point, is_latest) = self
                        .store()
                        .read(move |conn| {
                            if fleet_store::forks::history_pending(conn, source_id)? {
                                return Ok((None, false));
                            }
                            let Some(mut native) = recorded_point else {
                                return Ok((None, false));
                            };
                            let mut record = fleet_store::turns::get(conn, source_id, native.turn)?;
                            if record.as_ref().is_some_and(|record| {
                                matches!(record.native_end, Some(fleet_store::NativeTurnEnd::Local))
                            }) {
                                let Some(previous) =
                                    fleet_store::turns::last_native_end(conn, source_id)?
                                else {
                                    return Ok((None, false));
                                };
                                record = fleet_store::turns::get(conn, source_id, previous.turn)?;
                                native = previous;
                            }
                            let last = native.turn;
                            let is_latest = if let Some((harness, id)) = &latest_conversation {
                                fleet_store::turns::is_latest_ended(conn, source_id, last)?
                                    && !fleet_store::forks::unconfirmed_in_conversation(
                                        conn, source_id, harness, id,
                                    )?
                            } else {
                                !latest_only
                            };
                            Ok((record.map(|record| (native, record.native_end)), is_latest))
                        })
                        .await?;
                    let Some((native, durable)) = point else {
                        return Err(ServiceError::conflict(
                            "the source has no settled transcript to copy",
                        ));
                    };
                    let Some(fleet_store::NativeTurnEnd::Native {
                        fork_point: Some(point),
                        conversation,
                    }) = durable
                    else {
                        return Err(point_required());
                    };
                    if !conversation.is_some_and(|conversation| {
                        conversation.harness == current.harness
                            && Some(&conversation.id) == source.native.id.as_ref()
                    }) {
                        return Err(ServiceError::conflict(
                            "the recorded fork point does not match the current native conversation; finish a native turn and retry",
                        ));
                    }
                    if latest_only {
                        if !is_latest
                            || self.index.live(source_id).is_some_and(|live| {
                                !live.handle.latest_fork_is_at(native.turn, &point)
                            })
                        {
                            return Err(ServiceError::conflict(
                                "ACP source is not quiet at the recorded latest native point; retry once its latest turn is settled",
                            ));
                        }
                        fork_mode = Some(ResumeMode::Fork { at: None });
                    } else {
                        fork_mode = Some(ResumeMode::Fork { at: Some(point) });
                    }
                    source.last_turn = Some(native);
                }
                if ctx.cancel.is_cancelled() {
                    return Err(ServiceError::unavailable(
                        "the requesting client disconnected; session start abandoned",
                    ));
                }
                admitted.check_checkout_available()?;
                (model, effort, speed, endpoint)
            } else {
                (model, reasoning_effort, speed, prepared)
            };
            if let Some((attempt, hold)) = attempt.as_ref().zip(validation_hold) {
                attempt.hold(hold);
            }
            let endpoint_id = endpoint.as_ref().map(crate::endpoints::Prepared::id);
            let model_hold = fork
                .as_mut()
                .and_then(|source| source.model_hold.take())
                .map(|mut hold| {
                    hold.chosen = false;
                    hold
                });

            let now = Timestamp::now();
            let mut title = title
                .filter(|t| !t.trim().is_empty())
                .unwrap_or_else(|| default_title(&harness, initial_prompt.as_ref()));
            fleet_core::session_credential::redact(&mut title);
            let caps = driver.capabilities_for_route(harness.agent.as_deref(), endpoint_id);
            let mut permission_mode = permission_mode.unwrap_or(PermissionMode::Ask);
            let mut open_guard = fork_guard.or_else(|| launch_guard.clone());
            if let ChoiceSource::Stored { source, .. } = choice_source {
                let current = self.get_session(source).await?.reopen_mode();
                permission_mode =
                    std::cmp::min_by_key(permission_mode, current, |mode| mode.rank());
                // A person's fork has no guard: a change of another session never ends it.
                open_guard =
                    open_guard.map(|caller| self.fork_mode_guard(source, permission_mode, caller));
            }
            let session = Session {
                pinned: false,
                open_questions: 0,
                focus: false,
                background: Vec::new(),
                pending_plan: None,
                mode_before_plan: None,
                authorized_mode: None,
                model_hold,
                model_choice: None,
                handoff: None,
                // Explicit native sign-in: `no_endpoint` with no profile named,
                // or a fork of a session that chose it.
                native_sign_in: fork
                    .as_ref()
                    .map_or(Some(no_endpoint && endpoint_id.is_none()), |f| {
                        f.native_sign_in
                    }),
                id,
                parent: lineage.map(|l| l.parent),
                root: lineage.map_or(id, |l| l.root),
                depth: lineage.map_or(0, |l| l.depth),
                project_id,
                worktree_id,
                cwd,
                harness,
                model,
                reasoning_effort,
                select,
                speed: speed.unwrap_or_default(),
                permission_mode,
                endpoint: endpoint_id,
                title,
                labels,
                state: SessionState::Starting,
                native: NativeRef::default(),
                created_at: now,
                last_active_at: now,
                // New tabs open to the right of the existing ones.
                tab_order: now.as_millis(),
                hidden: false,
                last_turn: None,
                interrupted: None,
                checkout,
            };
            // A delegate's task comes from its parent, not from a human.
            let provenance =
                lineage.map_or(Provenance::Human, |l| Provenance::Agent { from: l.parent });
            let origin = match &ctx.caller {
                crate::ctx::Caller::Person | crate::ctx::Caller::Internal => {
                    fleet_core::handoff::InputOrigin::Person
                }
                crate::ctx::Caller::Session(_) => fleet_core::handoff::InputOrigin::Requester,
                crate::ctx::Caller::Remote(_) | crate::ctx::Caller::Unverified { .. } => {
                    fleet_core::handoff::InputOrigin::Fleet
                }
            };
            let initial_prompt = if let Some(input) = initial_prompt {
                if !input.attachments.is_empty() {
                    attachment_hold = Some(self.attachments.hold_create(id).await);
                }
                let resolved = self
                    .resolve_send(
                        id,
                        input,
                        &caps,
                        false,
                        crate::attachments::ReferenceScope::new(&session, session.harness.kind),
                    )
                    .await?;
                let (input, undo) = resolved.into_parts();
                initial_copies = crate::attachments::InitialCopies::arm(undo);
                Some(input)
            } else {
                None
            };
            let first_turn = initial_prompt.map(|input| {
                let preflight_input = Box::new(input.clone());
                let mut input = if input.meta.origins().is_empty() {
                    input.from_origin(origin)
                } else {
                    input
                };
                // A delegate's task is its parent's; anything else is the
                // request's verified caller (the person's GUI or CLI, say).
                if input.meta.source().is_none() {
                    let source = lineage.map_or_else(
                        || ctx.sent_source(None),
                        |l| {
                            Some(fleet_core::source::SentSource::of(
                                fleet_core::source::MessageSource::Parent {
                                    from: Some(l.parent),
                                },
                            ))
                        },
                    );
                    if let Some(source) = source {
                        input.meta.set_source(source);
                    }
                }
                FirstTurn {
                    // A delegate's task is a run: its parent reads the end.
                    send: lineage.is_none().then_some(super::Waits(None)),
                    initial_copies: initial_copies.clone(),
                    turn: TurnId::new(),
                    input,
                    preflight_input,
                    provenance,
                    guard,
                    commit_check: None,
                    dispatch_fence: None,
                    followups: lineage
                        .and_then(|lineage| lineage.admission.as_ref())
                        .map_or_else(Arc::default, |admission| Arc::clone(&admission.followups)),
                    launch_cancel: lineage.and_then(|lineage| lineage.launch_cancel.clone()),
                    choice_authority: None,
                    usage_stop: None,
                    riders: Vec::new(),
                    delivery: None,
                    mail: None,
                    announce_failure: true,
                    confirm_startup_effort,
                    scheduled: false,
                    retry_busy: false,
                    interactive_person: matches!(ctx.caller, crate::ctx::Caller::Person),
                }
            });
            crate::plugins::attributed(
                ctx,
                session.parent,
                "inheritance",
                Box::pin(self.deps.plugins.put_session_selection_for_target(
                    id,
                    project_id,
                    crate::plugins::Target::for_harness(&session.harness),
                    fleet_core::plugins::SelectionRecord {
                        selection,
                        generation: 0,
                    },
                )),
            )
            .await?;
            let row = if let Some(admission) = lineage.and_then(|lineage| lineage.admission.clone())
            {
                WriteCmd::BrokerDelivery(Box::new(
                    fleet_store::broker_delivery::Write::MaterializeLaunch {
                        admission,
                        session: Box::new(session.clone()),
                    },
                ))
            } else {
                WriteCmd::create_session(session.clone())
            };
            let fork_owner = fork.as_ref().map(|source| source.harness.clone());
            let (resume, resume_mode, fork_history) = match fork {
                None => (None, ResumeMode::Continue, None),
                Some(fork) => {
                    #[cfg(feature = "test-support")]
                    self.fork_copy_pause.pause(fork.id).await;
                    if ctx.cancel.is_cancelled() {
                        return Err(ServiceError::unavailable(
                            "the requesting client disconnected; session start abandoned",
                        ));
                    }
                    admitted.check_checkout_available()?;
                    let boundary = if fork.harness.kind == HarnessKind::Codex {
                        None
                    } else {
                        Some((
                            fork.last_turn
                                .as_ref()
                                .ok_or_else(|| ServiceError::internal("missing captured turn"))?
                                .turn,
                            fork.native.id.clone().ok_or_else(|| {
                                ServiceError::conflict("the source has no native history to copy")
                            })?,
                        ))
                    };
                    (
                        Some(fork.native),
                        fork_mode
                            .ok_or_else(|| ServiceError::internal("missing captured fork point"))?,
                        Some(ForkHistory {
                            attempt: Arc::clone(
                                attempt.as_ref().ok_or_else(|| {
                                    ServiceError::internal("missing fork attempt")
                                })?,
                            ),
                            last_turn: fork.last_turn,
                            boundary,
                            route_permit: fork_route_permit,
                        }),
                    )
                }
            };
            if let Some(fork) = &fork_history {
                let mut reserve = vec![WriteCmd::ReserveCheckedFork {
                    child: id,
                    source: fork.attempt.source,
                    endpoint: endpoint_id,
                    harness: fork_owner
                        .ok_or_else(|| ServiceError::internal("missing fork owner"))?,
                    native_id: resume
                        .as_ref()
                        .and_then(|native| native.id.clone())
                        .ok_or_else(|| {
                            ServiceError::conflict("the source has no native conversation to fork")
                        })?,
                }];
                if let Some(native) = driver.preallocate_fork(id) {
                    reserve.push(WriteCmd::RecordForkNative(id, native));
                }
                self.write_fork(
                    fork.attempt.source,
                    WriteCmd::Batch(reserve),
                    open_guard.as_ref(),
                )
                .await?;
            } else if !driver.uses_acp_journal() {
                self.store().write(row).await?;
                drop(attachment_hold.take());
            }
            let acp_launch = if driver.uses_acp_journal() {
                lineage
                    .and_then(|lineage| lineage.admission.clone())
                    .map(|admission| Arc::new(super::acp::DelegatedOpen::new(admission)))
            } else {
                None
            };
            let first_turn_id = first_turn.as_ref().map(|first| first.turn);
            let source = match choice_source {
                ChoiceSource::Stored { source, .. } if ctx.caller.is_person() => Some(source),
                _ => None,
            };
            let modes = caps.permission_modes.iter().copied();
            let modes = modes.filter(|mode| mode.within(permission_mode));
            let strictest = modes.min_by_key(|mode| mode.rank());
            let params = OpenParams {
                env: Arc::clone(self),
                driver,
                origin: open_origin,
                session,
                is_new: true,
                creation: Some(super::actor::Creation {
                    source,
                    history: attempt.is_some(),
                    strictest: strictest.unwrap_or(PermissionMode::Plan),
                    // The maker of a hosted chat sends its first turn.
                    wake: first_turn_id.is_none()
                        && !matches!(ctx.caller, crate::ctx::Caller::Remote(_)),
                }),
                existing_acp: None,
                acp_launch,
                acp_deadline: wait.response_deadline(),
                reopen_history: None,
                resume,
                resume_mode,
                fork_history,
                endpoint,
                route_choice: lineage.map_or_default(|lineage| lineage.route_choice),
                explicit: super::settings::Explicit::default(),
                caps,
                notices,
                first_turn,
                on_failure: if attempt.is_some() {
                    OnFailure::DiscardFork
                } else {
                    OnFailure::Fail
                },
                admitted,
                wait,
                caller: ctx.cancel.clone(),
                claim,
                handoff: None,
            };
            if let Some(may_have_dispatched) = may_have_dispatched {
                *may_have_dispatched = first_turn_id.is_some();
            }
            let opened = if attempt.is_some() {
                Box::pin(super::open::open_session(params, open_guard)).await?
            } else {
                spawn_open_guarded(params, open_guard).await?
            };
            // An initial prompt that needs a restart of the harness first (the
            // new session landed on a process a neighbour lowered meanwhile):
            // park and open again with it, once.
            let opened = self
                .reopen_first_turn(
                    opened,
                    OpenRequest::new(&wait_of(ctx), &ctx.cancel, open_origin),
                    launch_guard.as_ref(),
                )
                .await?;
            if opened.removed {
                return Err(ServiceError::conflict(
                    "the worktree was removed while the session was starting",
                ));
            }
            // A fork has no first turn: this is the refusal by its actor.
            if matches!(choice_source, ChoiceSource::Stored { .. }) {
                opened.first_turn.clone()?;
            }
            // A tab a person (or a client) created: they are at it now.
            if ctx.queue.is_none()
                && let Some(live) = self.index.live(id)
            {
                live.seen_by_person();
            }
            if attempt.is_some() {
                return Ok(CreatedSession {
                    receipt: SessionCreateReceipt {
                        session: opened.live.row.lock().clone(),
                        initial_turn: None,
                    },
                    delivery_unknown: false,
                });
            }
            let first_turn = match opened.first_turn {
                Err(error) if lineage.is_some() => {
                    let _ = self.stop(id).await;
                    return Err(error);
                }
                Err(error) if error.unsent_cause == Some(UnsentCause::StartupEffortRefused) => {
                    return Err(error);
                }
                result => result,
            };
            let delivery_unknown = first_turn.as_ref().is_err_and(|error| !error.not_sent);
            let initial_turn =
                first_turn_id.map(|turn| first_turn.map(|()| turn).map_err(first_prompt_error));
            // A refused initial prompt of an ordinary session was announced on
            // it; the session itself exists, so the create succeeded. After a
            // failed retry of its first turn `opened.live` may
            // have ended: the row is read where it is now.
            let session = match self.index.live(id) {
                Some(live) => live.row.lock().clone(),
                None => self.load(id).await?,
            };
            Ok(CreatedSession {
                receipt: SessionCreateReceipt {
                    session,
                    initial_turn,
                },
                delivery_unknown,
            })
        });
        let result = if let Some(attempt) = &attempt {
            attempt.run(self, complete).await
        } else {
            complete.await
        };
        if let Some(copies) = initial_copies {
            crate::attachments::InitialCopies::finish(copies, &self.attachments).await?;
        }
        drop(attachment_hold);
        result
    }

    async fn settled_fork_source(&self, id: SessionId) -> ServiceResult<Session> {
        let source = if let Some(live) = self.index.live(id) {
            let row = live.row.lock();
            if live.handle.needs_fresh_process() {
                return Err(super::actor::needs_restart(id, "fork it"));
            }
            if live.handle.compaction_unresolved() {
                return Err(ServiceError::conflict(format!(
                    "the last compaction of session {id} may still run in its harness; fork once the harness ends it, or stop and resume the session first"
                )));
            }
            row.clone()
        } else {
            self.load(id).await?
        };
        if !matches!(
            source.state,
            SessionState::Idle | SessionState::Parked | SessionState::Stopped
        ) {
            return Err(ServiceError::conflict(
                "a turn started while the fork waited to start; fork once it ends",
            ));
        }
        if source.hidden || source.native.id.is_none() || source.parent.is_some() {
            return Err(ServiceError::conflict(
                "the source is no longer available to fork",
            ));
        }
        Ok(source)
    }

    /// Resolves the explicit worktree after its lease has been acquired.
    async fn resolve_cwd(
        &self,
        hold: &Hold,
        id: WorktreeId,
    ) -> ServiceResult<(PathBuf, Option<ProjectId>, Option<WorktreeId>)> {
        let path = hold
            .leased_path()
            .ok_or_else(|| ServiceError::internal("worktree hold has no lease"))?;
        #[cfg(windows)]
        if fleet_core::check_local_path(path, true, true).is_err()
            || match crate::projects::canonicalize_path(path).await {
                Ok(c) => fleet_core::check_local_path(&c, true, true).is_err(),
                Err(e) => e.kind() != std::io::ErrorKind::NotFound,
            }
        {
            let msg = format!("Fleet cannot verify {} as a local path", path.display());
            return Err(ServiceError::invalid(msg));
        }
        let wt = self.worktrees.get(id).await?;
        Ok((path.to_owned(), Some(wt.project_id), Some(id)))
    }
}

fn recorded_session(op: &Operation) -> Option<SessionId> {
    op.data.get("session")?.as_str()?.parse().ok()
}

/// The words of the notice. The reply to a resume would ask for a new session.
fn first_prompt_error(mut error: ServiceError) -> ProtoError {
    error.message = super::actor::initial_prompt_error(&error);
    error.resume_reply = None;
    error.into()
}

fn indeterminate_create() -> ServiceError {
    ServiceError::conflict(
        "the previous create_session outcome is indeterminate; Fleet will not send its prompt again",
    )
}

/// Marks an idempotent create as running in this process; removes the mark on
/// drop (including cancellation).
struct InflightGuard {
    env: Arc<Env>,
    op: OperationId,
}

impl InflightGuard {
    /// `None` if another task of this process already runs `op`.
    fn new(env: &Arc<Env>, op: OperationId) -> Option<Self> {
        env.inflight_ops.lock().insert(op).then(|| Self {
            env: Arc::clone(env),
            op,
        })
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.env.inflight_ops.lock().remove(&self.op);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_first_prompt_error_never_asks_for_a_second_session() {
        let mut error = ServiceError::conflict("gone").not_sent();
        error.resume_reply = Some(&crate::error::SESSION_GONE);
        assert!(!first_prompt_error(error).message.contains("new session"));
    }

    #[test]
    fn legacy_create_binding_is_byte_stable() {
        for raw in [
            r#"{"harness":{"kind":"claude"},"title":"old"}"#,
            r#"{"harness":{"kind":"acp"},"select":{"id":"other","value":"tiny"},"title":"old"}"#,
        ] {
            let request = serde_json::from_str(raw).unwrap();
            assert_eq!(serde_json::to_vec(&request).unwrap(), raw.as_bytes());
            let bytes = format!(r#"["fleet.create.v2",["person"],"create_session",{raw}]"#);
            assert_eq!(
                create_binding(&Caller::Person, "create_session", &request),
                Some(data_encoding::HEXLOWER.encode(&Sha256::digest(bytes.as_bytes())))
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn single_mode_acp_rejects_unlisted_mode_at_create() {
        use crate::{DaemonConfig, DriverRegistry, Paths, test_support, test_tempdir};
        use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};
        use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
        use fleet_harness_codex::{CodexConfig, CodexDriver};
        use fleet_proc::Supervisor;
        use fleet_protocol::ErrorCode;

        let dir = test_tempdir::tempdir().unwrap();
        let supervisor = Supervisor::new();
        let agent = |name| AcpAgentConfig::new(name, "/bin/sh").args(["-c", "exit 1"]);
        let acp = AcpDriverConfig::new()
            .agent(agent("single"))
            .agent(agent("multi").permission_modes(vec![PermissionMode::Ask, PermissionMode::Plan]))
            .agent(agent("empty").permission_modes(Vec::new()))
            .supervisor(supervisor.clone());
        let claude = ClaudeDriver::new(ClaudeConfig::default(), supervisor.clone());
        let drivers = DriverRegistry::new()
            .with(Arc::new(AcpDriver::new(acp)))
            .with(Arc::new(claude))
            .with(Arc::new(CodexDriver::new(CodexConfig::default())));
        let paths = Paths::new(dir.path().join("home"));
        let kernel = test_support::open(paths, DaemonConfig::default(), drivers, supervisor)
            .await
            .unwrap();
        let request = |kind, agent: Option<&str>| {
            serde_json::from_value::<CreateSession>(serde_json::json!({
                "harness": HarnessRef { kind, agent: agent.map(Into::into) },
                "cwd": dir.path(), "permission_mode": "full_access", "no_endpoint": true,
            }))
            .unwrap()
        };
        let ctx = RequestCtx::internal();
        let result = kernel
            .sessions
            .create(&ctx, request(HarnessKind::Acp, Some("single")))
            .await;
        assert_eq!(result.unwrap_err().code, ErrorCode::InvalidRequest);
        assert_eq!(kernel.deps.supervisor.spawned_total(), 0);

        let env = &kernel.sessions.env;
        for (kind, agent) in [
            (HarnessKind::Acp, Some("multi")),
            (HarnessKind::Acp, Some("empty")),
            (HarnessKind::Claude, None),
            (HarnessKind::Codex, None),
        ] {
            let mut req = request(kind, agent);
            let verdict = env.standalone_driver(&ctx, &mut req, None).await;
            assert!(verdict.is_ok(), "{kind:?} {agent:?}");
        }
        // This agent ends before it has a chat, so the words promise none.
        let mut req = request(HarnessKind::Acp, Some("multi"));
        req.permission_mode = Some(PermissionMode::Ask);
        req.initial_prompt = Some(fleet_core::event::TurnInput::text("hello"));
        let error = Box::pin(kernel.sessions.create(&ctx, req)).await;
        let error = error.unwrap_err().message;
        assert_ne!(kernel.deps.supervisor.spawned_total(), 0, "{error}");
        assert!(!error.contains("fleet session"), "{error}");
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn keyed_create_checks_mode_at_each_attempt() {
        use crate::ctx::{ProcessIdentity, SessionCaller};
        use crate::{DaemonConfig, DriverRegistry, Paths, test_support, test_tempdir};
        use fleet_harness::fake::FakeDriver;
        use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};
        use fleet_proc::{Supervisor, process_start_time};
        use fleet_protocol::error::ErrorCode;
        use fleet_protocol::request::{RequestBody, RequestMeta};

        let home = test_tempdir::tempdir().unwrap();
        let workspace = test_tempdir::tempdir().unwrap();
        let supervisor = Supervisor::new();
        let acp = AcpDriver::new(
            AcpDriverConfig::new()
                .agent(AcpAgentConfig::ri("/bin/sh", home.path()))
                .supervisor(supervisor.clone()),
        );
        let kernel = test_support::open(
            Paths::new(home.path().to_owned()),
            DaemonConfig::default(),
            DriverRegistry::new()
                .with(Arc::new(FakeDriver::default()))
                .with(Arc::new(acp)),
            supervisor.clone(),
        )
        .await
        .unwrap();
        let request = |harness| {
            serde_json::from_value::<CreateSession>(serde_json::json!({
                "harness": harness, "cwd": workspace.path(), "permission_mode": "full_access",
            }))
            .unwrap()
        };
        let source = kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                request(HarnessRef::new(HarnessKind::Fake)),
            )
            .await
            .unwrap();
        let pid = std::process::id();
        let start_time = process_start_time(pid).unwrap();
        let identity = ProcessIdentity { pid, start_time };
        let _process = kernel.deps.credentials.bind_process(
            pid,
            start_time,
            source.id,
            PermissionMode::FullAccess,
        );
        let mut ctx = RequestCtx::internal();
        ctx.caller = Caller::Session(SessionCaller {
            session: Some(source.id),
            harness: Some(identity),
            evidence: Evidence::Tree,
        });
        ctx.meta = RequestMeta::idempotent("mode-check");
        let req = request(HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("ri".into()),
        });
        let binding = create_binding(&ctx.caller, "create_session", &req).unwrap();
        let now = Timestamp::now();
        let op = Operation {
            id: OperationId::new(),
            kind: "session.create".into(),
            idempotency_key: Some("session.create:mode-check".into()),
            state: OperationState::Failed,
            data: serde_json::json!({"session": SessionId::new(), "retry_safe": true, "create_binding": binding}),
            created_at: now,
            updated_at: now,
        };
        let in_flight = InflightGuard::new(&kernel.sessions.env, op.id).unwrap();
        kernel
            .deps
            .store
            .write(WriteCmd::UpsertOperation(op))
            .await
            .unwrap();
        let waiting = Arc::new(tokio::sync::Notify::new());
        let create = CREATE_RETRY_WAITING.scope(
            Arc::clone(&waiting),
            kernel.handle(&ctx, RequestBody::CreateSession(req)),
        );
        let lower = async {
            waiting.notified().await;
            kernel
                .deps
                .credentials
                .lower_floor(identity, PermissionMode::Ask);
            drop(in_flight);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(create, lower)
        })
        .await
        .unwrap();
        assert_eq!(supervisor.spawned_total(), 0);
        assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
        kernel.shutdown().await;
    }

    #[test]
    fn admission_budget_is_strictly_below_the_response_deadline() {
        for ms in [1, 10, 100, 199, 200, 250, 1_000, 30_000, 600_000] {
            let deadline = Duration::from_millis(ms);
            let budget = admission_budget(deadline);
            assert!(budget < deadline, "{ms} ms -> {budget:?}");
            assert!(budget >= deadline / 2, "{ms} ms -> {budget:?}");
        }
        // Long deadlines keep most of their time for admission.
        assert_eq!(
            admission_budget(Duration::from_secs(30)),
            Duration::from_secs(24)
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_worktree_session_create_and_child_refuse_non_local_junction() {
        use crate::win_fs::tests::{create_raw_ntfs_junction as rj, vol_guid_target as vg};
        use crate::{DaemonConfig, DriverRegistry, Paths, test_support, test_tempdir};
        use fleet_store::{Page, Store, StoreConfig, sessions};
        let tmp = test_tempdir::tempdir().unwrap();
        let (p, sup) = (Paths::new(tmp.path()), fleet_proc::Supervisor::new());
        let [dir, uj, vj] = ["ok", "u", "v"].map(|s| tmp.path().join(s));
        std::fs::create_dir_all(&dir).unwrap();
        rj(&uj, r"\??\UNC\192.0.2.1\s\r", r"\\192.0.2.1\s\r").unwrap();
        rj(&vj, &vg(&dir), &vg(&dir)).unwrap();
        let (pid, uw, vw) = (ProjectId::new(), WorktreeId::new(), WorktreeId::new());
        let st = Store::open(&p.db, StoreConfig::default()).unwrap();
        let pr = serde_json::from_value(serde_json::json!({"id":pid,"slug":"d","name":"d","source":{"kind":"local","path":&dir},"mirror_path":&dir,"default_branch":"main","created_at":1,"state":{"state":"ready"}})).unwrap();
        st.write(WriteCmd::UpsertProject(pr)).await.unwrap();
        for (id, path, sl) in [(uw, &uj, "u"), (vw, &vj, "v")] {
            let w = serde_json::from_value(serde_json::json!({"id":id,"project_id":pid,"slug":sl,"branch":"b","base_ref":"main","path":path,"origin":"attached","state":{"state":"ready"},"created_at":1})).unwrap();
            st.write(WriteCmd::UpsertWorktree(w)).await.unwrap();
        }
        st.close().await.unwrap();
        let drv = DriverRegistry::new().with(Arc::new(fleet_harness::fake::FakeDriver::default()));
        let kn = test_support::open(p, DaemonConfig::default(), drv, sup.clone());
        let kn = kn.await.unwrap();
        kn.worktrees.wait_ready().await.unwrap();
        let (ctx, s) = (RequestCtx::internal(), &kn.sessions);
        let req = |v| serde_json::from_value::<CreateSession>(v).unwrap();
        let r0 = req(serde_json::json!({"harness":{"kind":"fake"},"cwd":&dir}));
        let parent = s.create(&ctx, r0).await.unwrap().id;
        let wt_req = |w| req(serde_json::json!({"harness":{"kind":"fake"},"worktree":w}));
        let want = |p: &PathBuf| format!("Fleet cannot verify {} as a local path", p.display());
        let e1 = s.create(&ctx, wt_req(uw)).await.unwrap_err();
        assert!(e1.code == fleet_protocol::ErrorCode::InvalidRequest && e1.message == want(&uj));
        let e2 = s.create_child(&ctx, parent, wt_req(vw)).await.unwrap_err();
        assert!(e2.code == fleet_protocol::ErrorCode::InvalidRequest && e2.message == want(&vj));
        let list = |c: &_| sessions::list(c, &sessions::SessionFilter::default(), &Page::default());
        let n = kn.deps.store.read(list).await.unwrap().rows.len();
        assert_eq!((n, sup.spawned_total()), (1, 0));
        kn.shutdown().await;
    }
}
