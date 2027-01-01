//! Opening a session's harness: persist `Starting`, open through the driver,
//! spawn the actor — or record why it failed.
//!
//! The whole sequence runs in a detached task (see [`spawn_open`]) so a client
//! that disconnects mid-create cannot leave a `Starting` row or a half-opened
//! harness behind: the task always runs to a consistent end state. Admission
//! *waiting* happens before this, in the caller, where cancellation is free.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fleet_core::capabilities::HarnessSelection;
use fleet_core::endpoint::EndpointApi;
use fleet_core::event::{EventKind, Notice};
use fleet_core::model::{
    HarnessKind, HarnessRef, ModelChoiceAttempt, ModelChoicePhase, NativeRef, Session, SessionState,
};
use fleet_core::{Capabilities, OperationId, Timestamp};
use fleet_harness::acp::is_fleet_reason;
use fleet_harness::agent_build::reserved_var;
use fleet_harness::sink::{DEFAULT_SINK_CAPACITY, EventStream, channel};
use fleet_harness::{
    CloseMode, HarnessDriver, HarnessError, NativeSubagents, ProcessHook, ResumeMode, SessionSpec,
    StartupEffortCheck,
};
use fleet_protocol::event::EventBody;
use fleet_store::broker_delivery::{
    DispatchAttempt, EndDisposition, EndEvidence, EndOwner, InputOwner, OwnerPhase, OwnerSnapshot,
    ReopenOwner, ReopenUpdate, Write, owner_snapshot,
};
use fleet_store::{HistoryMarkerOwner, WriteCmd};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::actor::{
    Actor, ActorParts, COMMAND_CAPACITY, CallError, CloseCmd, ClosePolicy, Command, Emitter,
    FirstTurn, FirstTurnFailed, Startup, initial_prompt_failed,
};
use super::admission::Wait;
use super::endpoint;
use super::env::{Admitted, Claim, Env};
use super::index::{Live, ProcessBindings};
use crate::config::AgentBuild;
use crate::credentials::AUTHORITY_RECHECKS;
use crate::ctx::OpenOrigin;
use crate::error::{ServiceError, ServiceResult, UnsentCause};
use crate::reach::SendGuard;
use crate::scheduled::outcome::{DeliveryEvidence, DeliveryOutcome, classify_scheduled_send};

/// Longest a driver may take to open a session.
const OPEN_TIMEOUT: Duration = Duration::from_secs(120);
pub(super) const OPENING_EVENT_LIMIT: usize = DEFAULT_SINK_CAPACITY * 2;

impl Env {
    pub(super) fn check_harness_launch(
        &self,
        target: &HarnessRef,
        origin: OpenOrigin,
    ) -> ServiceResult<()> {
        if origin != OpenOrigin::Person
            && !self.deps.config.antigravity_delegates
            && target.kind == HarnessKind::Acp
            && target.agent.is_none()
            && let Some(driver) = self.drivers.get(target.kind)
        {
            let mut resolved = target.clone();
            endpoint::resolve_agent(&mut resolved, driver.as_ref());
            return crate::endpoints::check_agent_launch(&self.deps.config, &resolved, origin);
        }
        crate::endpoints::check_agent_launch(&self.deps.config, target, origin)
    }
}

#[cfg(feature = "test-support")]
pub(super) static REOPEN_OPENED_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

#[cfg(feature = "test-support")]
pub(super) static REOPEN_CHOICE_WRITE_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

#[cfg(feature = "test-support")]
pub(super) static REOPEN_CHOICE_PREPARED_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

/// What to record when opening fails.
#[derive(Debug, Clone)]
pub(super) enum OnFailure {
    /// A brand-new session: `Failed`.
    Fail,
    DiscardFork,
    KeepExisting,
    GuardedNew,
    /// A resume: back to `Parked`, so the client can try again.
    Repark,
    /// A stopped start, or a guarded reopen that never took effect.
    Restop,
    RestorePrior(SessionState),
}

impl OnFailure {
    fn needs_published_row(&self) -> bool {
        matches!(self, Self::KeepExisting | Self::GuardedNew)
    }
}

pub(super) struct OpenParams {
    pub(super) env: Arc<Env>,
    pub(super) driver: Arc<dyn HarnessDriver>,
    pub(super) origin: OpenOrigin,
    /// The row to open; `state` is overwritten with `Starting`.
    pub(super) session: Session,
    /// Whether the row is new (counts toward `total`).
    pub(super) is_new: bool,
    /// `None` = not a creation.
    pub(super) creation: Option<super::actor::Creation>,
    pub(super) existing_acp: Option<Arc<super::acp::ExistingOpen>>,
    pub(super) acp_launch: Option<Arc<super::acp::DelegatedOpen>>,
    pub(super) acp_deadline: Option<tokio::time::Instant>,
    pub(super) reopen_history: Option<super::source_use::SourceHold>,
    pub(super) resume: Option<NativeRef>,
    /// How `resume` is applied: continue that conversation, or fork it into
    /// a new one (the row then records the fork's native id, never the
    /// source's).
    pub(super) resume_mode: ResumeMode,
    pub(super) fork_history: Option<ForkHistory>,
    /// The endpoint profile to route through (activated here, once the
    /// session is admitted); `None` = the harness's own authentication.
    pub(super) endpoint: Option<crate::endpoints::Prepared>,
    pub(super) route_choice: endpoint::DelegateRouteChoice,
    /// Model and effort the harness is opened with although the row holds
    /// none (a restart that resets them, see `settings::Explicit`).
    pub(super) explicit: super::settings::Explicit,
    pub(super) caps: Capabilities,
    pub(super) notices: Vec<Notice>,
    pub(super) first_turn: Option<FirstTurn>,
    pub(super) on_failure: OnFailure,
    pub(super) admitted: Admitted,
    pub(super) wait: Wait,
    pub(super) caller: CancellationToken,
    pub(super) claim: Claim,
    /// The open applies a harness handoff: until the new harness is open the
    /// row writes use its durable row (the old harness), and the actor
    /// writes the transition at the commit (`sessions::handoff`).
    pub(super) handoff: Option<Box<super::handoff::HandoffOpen>>,
}

#[derive(Clone, Copy)]
pub(super) struct OpenRequest<'a> {
    pub(super) wait: &'a Wait,
    pub(super) caller: &'a CancellationToken,
    pub(super) origin: OpenOrigin,
    pub(super) gate: Option<tokio::time::Instant>,
}

impl<'a> OpenRequest<'a> {
    pub(super) const fn new(
        wait: &'a Wait,
        caller: &'a CancellationToken,
        origin: OpenOrigin,
    ) -> Self {
        Self {
            wait,
            caller,
            origin,
            gate: None,
        }
    }
}

pub(super) struct ForkHistory {
    pub(super) attempt: Arc<super::fork::ForkAttempt>,
    pub(super) last_turn: Option<fleet_core::model::LastTurn>,
    pub(super) boundary: Option<(fleet_core::TurnId, String)>,
    pub(super) route_permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// A session that is now live, and the outcome of its first turn (if any).
pub(super) struct Opened {
    pub(super) live: Arc<Live>,
    pub(super) first_turn: ServiceResult<()>,
    /// The first turn needs a restart of the harness before it can start
    /// (see [`FirstTurnFailed::Reopen`]): nothing was sent, and
    /// `first_turn` is its error for an opener that does not retry. An
    /// opener that retries parks the session and opens it again with this
    /// turn, once.
    pub(super) reopen: Option<FirstTurn>,
    /// A forced worktree removal claimed the session while it was opening:
    /// it has been stopped, regardless of the verdict of its first turn.
    pub(super) removed: bool,
}

pub(super) fn worktree_removed_during_open() -> ServiceError {
    ServiceError::conflict("the worktree was removed while the session was starting")
        .unsent(UnsentCause::Removal)
}

/// Runs [`open_session`] detached from the caller.
pub(super) async fn spawn_open_guarded(
    params: OpenParams,
    launch_guard: Option<SendGuard>,
) -> ServiceResult<Opened> {
    // An error of the open comes before its actor, so nothing was sent. The second open of a
    // create says so, too. Its first open keeps the rule for a repeat with the same key.
    let first = params.first_turn.as_ref();
    let unsent = first.is_some_and(|t| t.scheduled || (t.announce_failure && !params.is_new));
    let opened = tokio::spawn(open_session(params, launch_guard))
        .await
        .map_err(|e| ServiceError::internal(format!("session open task failed: {e}")))?;
    if unsent {
        opened.map_err(ServiceError::not_sent)
    } else {
        opened
    }
}

pub(super) async fn open_session(
    p: OpenParams,
    launch_guard: Option<SendGuard>,
) -> ServiceResult<Opened> {
    let existing = p.existing_acp.clone();
    let launch = p.acp_launch.clone();
    let direct = (existing.is_none()
        && launch.is_none()
        && p.is_new
        && p.fork_history.is_none()
        && p.driver.uses_acp_journal())
    .then(|| Arc::new(parking_lot::Mutex::new(None)));
    let id = p.session.id;
    let provisional =
        (direct.is_some() || launch.is_some()).then(|| Arc::clone(&p.env.deps.plugins));
    let store =
        (existing.is_some() || launch.is_some() || direct.is_some()).then(|| p.env.store().clone());
    // A second open has a notice of its caller, and a delegate has its report.
    let new = p.is_new && p.session.parent.is_none();
    let first = p.first_turn.as_ref().filter(|_| new);
    let prompt = first.map(|turn| (Arc::clone(&p.env), turn.preflight_input.clone()));
    let mut result = Box::pin(open_session_inner(p, launch_guard, direct.clone())).await;
    if let Some(((env, prompt), error)) = prompt.zip(result.as_mut().err()) {
        // No actor came up, so the agent never got it.
        let notice = initial_prompt_failed(&error.clone().not_sent(), &prompt);
        let tell = tokio::spawn(async move { env.post_notice(id, notice).await });
        // If the store hangs, the sender reads the error first, and the write goes on.
        let told = tokio::time::timeout(Duration::from_secs(5), tell).await;
        if matches!(told, Ok(Ok(Ok(())))) {
            // Only now is it sure that the chat exists: an ACP agent can fail before that.
            let why = error.message.trim_end_matches('.');
            error.message = format!(
                "{why}. The agent did not get the prompt. The chat of session {id} has it: `fleet session transcript {id} --all`."
            );
        } else {
            tracing::warn!(session = %id, ?told, "a lost first prompt is not in the chat yet");
        }
    }
    if let Some(store) = store {
        let direct_attempt = direct.and_then(|attempt| attempt.lock().take());
        let released = if let Some(existing) = existing {
            existing.release(&store).await
        } else if let Some(launch) = launch {
            launch.release(&store).await
        } else if let Some(attempt) = direct_attempt {
            store
                .write(WriteCmd::ReleaseAcpNew(id, attempt.id))
                .await
                .map(|_| ())
        } else {
            Ok(())
        };
        if result.is_err()
            && let Some(plugins) = provisional
            && let Err(error) = plugins.discard_unregistered_selection(id).await
        {
            tracing::warn!(%id, %error, "discarding the provisional ACP selection failed");
        }
        if let Err(error) = released {
            tracing::warn!(%error, "releasing the ACP open reservation failed");
            result?;
            return Err(error.into());
        }
    }
    result
}

async fn open_session_inner(
    p: OpenParams,
    launch_guard: Option<SendGuard>,
    direct: Option<super::acp::DirectOpen>,
) -> ServiceResult<Opened> {
    let OpenParams {
        env,
        driver,
        origin,
        mut session,
        is_new,
        creation,
        existing_acp,
        acp_launch,
        acp_deadline,
        reopen_history,
        resume,
        resume_mode,
        mut fork_history,
        mut endpoint,
        route_choice,
        explicit,
        mut caps,
        mut notices,
        first_turn,
        on_failure,
        mut admitted,
        wait,
        caller,
        claim,
        handoff,
    } = p;

    env.check_harness_launch(&session.harness, origin)
        .map_err(ServiceError::not_sent)?;
    if !is_new {
        env.require_managed_stdio_exit(session.id)
            .map_err(ServiceError::not_sent)?;
    }

    if let Some(existing) = &existing_acp {
        let id = session.id;
        let generation = env
            .store()
            .read(move |conn| fleet_store::acp_lifecycle::row_generation(conn, id))
            .await?;
        if generation != Some(existing.generation) {
            return Err(
                ServiceError::conflict("the saved session changed before its ACP open").not_sent(),
            );
        }
    }
    if !is_new && env.has_restart_fence(session.id).await? {
        return Err(ServiceError::conflict(
            "stale legacy owner; a person must stop this session before it can reopen",
        ));
    }
    let _reopen_history = if !is_new && reopen_history.is_none() {
        Some(
            env.source_uses.dispatch(
                session.id,
                driver.confirms_settings(session.harness.agent.as_deref()),
                first_turn
                    .as_ref()
                    .is_some_and(|first| first.interactive_person),
            )?,
        )
    } else {
        reopen_history
    };
    if !is_new && handoff.is_none() && existing_acp.is_none() {
        Box::pin(recover_refused_handoff(&env, &mut session)).await?;
    }
    let removal = admitted.removal_token();
    let uses_acp_journal = driver.uses_acp_journal();
    let guarded_new = is_new && fork_history.is_none() && uses_acp_journal;
    let is_fork = fork_history.is_some();
    let spawning = is_new && session.parent.is_some();
    let delegate_stop = (spawning || matches!(&wait, Wait::Queued(_))).then_some(&caller);

    // 1. Record and announce `Starting` before any process exists.
    let previous = (!is_new).then(|| session.state.clone());
    let was_failed = matches!(previous, Some(SessionState::Failed { .. }));
    let was_stopped = was_failed || previous == Some(SessionState::Stopped);
    let reopen_guard = launch_guard.as_ref().filter(|_| !is_new);
    let writer_reopen = if !is_new && let Some(hooks) = env.hooks() {
        env.check_reopen_guard(reopen_guard).await?;
        hooks.begin_writer_reopen(session.id).await?
    } else {
        None
    };
    let on_failure = if existing_acp.is_some() {
        OnFailure::KeepExisting
    } else if guarded_new {
        OnFailure::GuardedNew
    } else if was_failed
        || !is_new && uses_acp_journal && resume.is_some() && handoff.is_none() && !is_fork
    {
        restore_prior_state(previous.clone(), on_failure)
    } else if was_stopped && reopen_guard.is_some() {
        OnFailure::Restop
    } else {
        on_failure
    };
    session.state = SessionState::Starting;
    session.last_active_at = Timestamp::now();
    // A new connection runs the mode fleet authorized, never a higher one a
    // harness reported on the last connection.
    if session.authorized_mode.is_some() {
        session.set_permission_mode(session.reopen_mode());
    }
    if is_new && !is_fork {
        env.counters
            .total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    // Numbered above anything an earlier actor of this session published,
    // whatever the wall clock says now.
    let floor = {
        let id = session.id;
        env.store()
            .read(move |conn| fleet_store::sessions::event_seq_floor(conn, id))
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(session = %id, error = %e, "reading the event sequence floor failed");
                0
            })
    };
    let mut emitter = Emitter::seeded(
        env.bus().clone(),
        session.id,
        session.project_id,
        floor,
        Timestamp::now(),
    );
    // While a harness handoff applies, the stored row keeps the old harness
    // until the new one is open (the actor's first write commits it).
    // For a handoff: the stored row with the apply marked. Every failure
    // below writes it back, so the mark stays until the failure is recorded.
    let starting = handoff.as_ref().map_or_else(
        || session.clone(),
        |h| {
            let mut durable = h.durable.clone();
            durable.state = SessionState::Starting;
            durable.last_active_at = session.last_active_at;
            // A crash while the target opens leaves an interrupted apply
            // (also on the cold path, where no park wrote the mark), which
            // recovery parks and the next turn takes on or rolls back.
            if !h.way_back
                && let Some(state) = durable.handoff.as_mut()
            {
                state.applying = Some(h.pending.id);
            }
            durable
        },
    );
    if fork_history.is_none()
        && !guarded_new
        && existing_acp.is_none()
        && let Err(error) = publish_starting(
            &env,
            &starting,
            &mut emitter,
            previous.clone(),
            is_new,
            // Stored as failed until it is open: a crash must not leave it parked.
            was_failed,
        )
        .await
    {
        return fail(&env, starting, emitter, on_failure, previous, error).await;
    }
    #[cfg(test)]
    env.starting_gate.pause(session.id).await;

    let agent_build = &env.deps.config.agent_build;
    if let Err(error) = agent_build.check_open() {
        return fail(
            &env,
            handoff.map_or(session, |_| starting.clone()),
            emitter,
            on_failure,
            Some(SessionState::Starting),
            ServiceError::from(error).not_sent(),
        )
        .await;
    }

    let claimed_model_choice = !is_new
        && existing_acp.is_none()
        && session.model_hold.as_ref().is_some_and(|hold| hold.chosen);
    let open_guard = launch_guard
        .as_ref()
        .or_else(|| first_turn.as_ref().filter(|_| !is_new)?.guard.as_ref());
    if claimed_model_choice && let Err(error) = env.check_reopen_guard(open_guard).await {
        return fail(
            &env,
            handoff.map_or(session, |_| starting.clone()),
            emitter,
            on_failure,
            Some(SessionState::Starting),
            error,
        )
        .await;
    }

    #[cfg(feature = "test-support")]
    if !is_new {
        super::resume::REOPEN_PREPARED_PAUSE.pause(session.id).await;
    }
    let route_permit = async {
        let check_lineage = (session.endpoint.is_some()
            || (is_new && route_choice.endpoint_requested))
            && endpoint::is_antigravity_delegate(&session);
        if !check_lineage {
            return Ok(None);
        }
        let permit = env
            .admit_route_open(session.root, &mut admitted, &wait, &caller)
            .await
            .map_err(|error| {
                if !is_new && (caller.is_cancelled() || env.is_closing()) {
                    error.not_sent()
                } else {
                    error
                }
            })?;
        if !env.native_sign_in_in_lineage(&session).await? {
            return Ok(Some(permit));
        }
        if !is_new {
            return Err(endpoint::conflicting_reopen());
        }
        if driver
            .required_account_proxy(session.harness.agent.as_deref())
            .is_some()
        {
            return Err(ServiceError::invalid(endpoint::INHERITED_NATIVE_ENDPOINT));
        }
        session.endpoint = None;
        session.native_sign_in = Some(true);
        route_choice.drop_proxy_settings(&mut session.model, &mut session.reasoning_effort);
        if route_choice.endpoint_requested {
            return Err(ServiceError::invalid(endpoint::INHERITED_NATIVE_ENDPOINT));
        }
        drop(permit);
        endpoint = None;
        caps = driver.capabilities_for_route(session.harness.agent.as_deref(), None);
        if let Some(effort) = &session.reasoning_effort {
            env.validate_effort(&session.harness, None, session.model.as_deref(), effort)
                .await?;
        }
        if !guarded_new {
            env.store()
                .write(WriteCmd::UpsertSession(session.clone()))
                .await?;
            env.bus()
                .publish(EventBody::SessionUpserted(session.clone()));
        }
        Ok(None)
    }
    .await;
    let route_permit = match route_permit {
        Ok(permit) => permit,
        Err(error) => {
            let stopped = spawning && caller.is_cancelled() && !env.is_closing();
            // A handoff open writes back the stored (old) row, marked: never
            // the uncommitted target.
            return fail(
                &env,
                handoff.map_or(session, |_| starting.clone()),
                emitter,
                if !on_failure.needs_published_row() && !was_failed && (was_stopped || stopped) {
                    OnFailure::Restop
                } else {
                    on_failure
                },
                Some(SessionState::Starting),
                if stopped { spawn_stopped() } else { error },
            )
            .await;
        }
    };

    if session.speed == fleet_core::SessionSpeed::Ultrafast
        && let Err(error) = super::settings::check_speed(
            &*driver,
            agent_build,
            &session.harness,
            session.model.as_deref(),
            session.endpoint.is_some(),
            session.speed,
        )
        .await
    {
        return fail(
            &env,
            handoff.map_or(session, |_| starting.clone()),
            emitter,
            on_failure,
            Some(SessionState::Starting),
            error.not_sent(),
        )
        .await;
    }
    // 2. Open the harness. The starting permit is only for this step.
    let (mut sink, stream) = channel(DEFAULT_SINK_CAPACITY);
    if let Some(fork) = &fork_history {
        let child = fork.attempt.child;
        let attempt = Arc::downgrade(&fork.attempt);
        let discard_env = Arc::downgrade(&env);
        sink.set_fork_discard_recorder(move |native| {
            let env = discard_env.clone();
            async move {
                let env = env.upgrade().ok_or(HarnessError::Closed)?;
                super::fork::confirm_discarded_fork(&env, child, native)
                    .await
                    .map_err(|error| HarnessError::Unavailable(error.message))
            }
        });
        let env = Arc::downgrade(&env);
        sink.set_fork_native_recorder(move |native| {
            let env = env.clone();
            let attempt = attempt.clone();
            async move {
                let env = env.upgrade().ok_or(HarnessError::Closed)?;
                if let Some(attempt) = attempt.upgrade() {
                    attempt.record_adapter_native(&env, native).await
                } else {
                    super::fork::record_native_fork(&env, child, native)
                        .await
                        .map_err(|error| HarnessError::Unavailable(error.message))
                }
            }
        });
    }
    let grant = env
        .hooks()
        .map(|hooks| hooks.opened(&session, &caps))
        .unwrap_or_default();
    // The inputs of the focused-response tool rule; the opened thread completes it below.
    let tools_given = grant.tools.is_some();
    let tools_http = grant
        .tools
        .as_ref()
        .is_some_and(|tools| tools.http.is_some());
    // Read before the profile is consumed by the activation.
    let route_digest = endpoint
        .as_ref()
        .map(crate::endpoints::Prepared::route_digest);
    let endpoint_models = endpoint
        .as_ref()
        .map(crate::endpoints::Prepared::model_map)
        .filter(|map| !map.is_empty())
        .map(|map| Arc::new(map.clone()));
    let launch_env = agent_launch_env(&env);
    if let Err(error) = check_build_route(agent_build, endpoint.as_ref()) {
        return fail(
            &env,
            handoff.map_or(session, |_| starting.clone()),
            emitter,
            on_failure,
            Some(SessionState::Starting),
            ServiceError::invalid(error),
        )
        .await;
    }
    let mut gemini_route_generation = None;
    let endpoint_catalog = endpoint.as_ref().map(|prepared| prepared.catalog.clone());
    let (endpoint, route_notices) = match endpoint {
        None => (None, None),
        Some(prepared) => match env
            .deps
            .endpoints
            .activate(prepared, session.id, session.parent)
            .await
        {
            Ok(activated) => {
                // The route lives exactly as long as the harness: the actor
                // owns `admitted` until it ends.
                if let Some(route) = activated.route {
                    if activated.endpoint.api == EndpointApi::Gemini {
                        gemini_route_generation = Some(route.generation());
                    }
                    admitted.attach(route);
                }
                (Some(activated.endpoint), activated.notices)
            }
            Err(error) => {
                return fail(
                    &env,
                    handoff.map_or(session, |_| starting.clone()),
                    emitter,
                    on_failure,
                    Some(SessionState::Starting),
                    error,
                )
                .await;
            }
        },
    };
    let plugins = env.plugins_for_open(&session, &caps).await;
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    let mut plugins = plugins;
    notices.extend(plugins.notices);
    admitted.replace_mcp_routes(plugins.route_guards);
    admitted.attach(Arc::clone(&plugins.state.lease));
    // A credential for this open only: revoked with the admission (open
    // failure, park, stop, failure, shutdown), like the tool-route bearer.
    let (credential, credential_guard) = env.deps.credentials.issue(session.id);
    let credential_generation = credential_guard.generation;
    admitted.attach(credential_guard);
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    let grant = {
        let mut grant = grant;
        if plugins.probe_enabled
            && session.permission_mode == fleet_core::model::PermissionMode::FullAccess
            && let Some(tools) = &mut grant.tools
            && matches!(
                env.deps
                    .canopy
                    .remote_control()
                    .is_external_root(session.root)
                    .await,
                Ok(false)
            )
            && let Some((host, probe)) = env
                .deps
                .extension_host(session.id, credential_generation, &tools.host)
                .await
        {
            tools.host = host;
            plugins.state.probe_at_open = Some(probe);
            let fingerprint = super::plugins::with_probe(
                plugins.fingerprint.as_deref().unwrap_or_default(),
                probe,
            );
            *plugins.state.fingerprint.lock() = Some(fingerprint.clone());
            plugins.fingerprint = Some(fingerprint);
        }
        grant
    };
    let plugin_state = plugins.state;
    // Every harness but Claude may share one process between sessions.
    let process_bindings = ProcessBindings::new(
        Arc::clone(&env.deps.credentials),
        session.id,
        session.permission_mode,
        session.harness.kind != HarnessKind::Claude,
    );
    admitted.attach(process_bindings.admission_guard());
    let process_bindings_weak = Arc::downgrade(&process_bindings);
    let fork_attempt = fork_history
        .as_ref()
        .map(|fork| Arc::downgrade(&fork.attempt));
    let on_process: ProcessHook = Arc::new(move |pid| {
        if let Some(attempt) = fork_attempt.as_ref().and_then(std::sync::Weak::upgrade) {
            attempt.process_started();
        }
        let Some(process_bindings) = process_bindings_weak.upgrade() else {
            return;
        };
        process_bindings.bind(pid);
    });
    let check_open = agent_build.open_check();
    let (select, native_subagents) = match session.select.as_deref() {
        Some(HarnessSelection::DisableNativeSubagents(true)) => (None, NativeSubagents::Disabled),
        Some(HarnessSelection::DisableNativeSubagents(false)) => {
            (None, NativeSubagents::Unrestricted)
        }
        Some(HarnessSelection::Acp(choice)) if is_new => (
            Some(Box::new(choice.clone())),
            NativeSubagents::HarnessDefault,
        ),
        None | Some(HarnessSelection::Acp(_)) => (None, NativeSubagents::HarnessDefault),
    };
    let mut spec = SessionSpec {
        session: session.id,
        parent: session.parent,
        cwd: session.cwd.clone(),
        harness: session.harness.clone(),
        model: session.model.clone().or(explicit.model),
        permission_mode: session.permission_mode,
        resume: resume.clone(),
        // Only a harness whose system prompt takes an append (Claude, an ACP
        // agent that advertises one). Codex's thread field overrides
        // configured developer instructions; it and the rest receive the
        // hint through tools.
        system_prompt_append: (grant.tools.is_some()
            && session.worktree_id.is_some()
            && caps.system_prompt)
            .then(|| "Use fleet_get_base_branch to inspect this worktree's tracked and effective base. Set it with fleet_set_base_branch for stacked, phase or feature work on a nondefault base and PRs targeting a nondefault base.".to_owned()),
        endpoint,
        endpoint_id: session.endpoint,
        endpoint_catalog,
        tools: grant.tools,
        plugin_roots: plugins.roots,
        plugin_fingerprint: plugins.fingerprint,
        env: launch_env,
        env_inherit: agent_build.env_inherit(),
        credential: Some(credential),
        on_process: Some(on_process),
        check_open,
        open_authority: None,
        resume_mode: resume_mode.clone(),
        reasoning_effort: session.reasoning_effort.clone().or(explicit.effort),
        select,
        native_subagents,
        startup_effort_check: match &first_turn {
            Some(first) if first.confirm_startup_effort => StartupEffortCheck::FirstPrompt(first.turn),
            None if guarded_new && session.parent.is_none() && session.reasoning_effort.is_some() => {
                StartupEffortCheck::Open
            }
            _ => StartupEffortCheck::None,
        },
        speed: session.speed,
        mcp_servers: plugins.mcp_servers,
        managed_mcp: None,
        managed_mcp_env_names: plugins.managed_env_names,
        // Read at every launch, so a change reaches the next process started
        // (new, resumed, restarted) and never one already running.
        setting_sources: (session.harness.kind == HarnessKind::Claude)
            .then(|| env.deps.setting_sources.in_force()),
        model_hold: session.model_hold.as_deref().cloned(),
        acp_journal: uses_acp_journal
            .then(|| Arc::new(super::acp::Journal::opening(
                &env,
                guarded_new.then(|| session.clone()),
                direct,
                existing_acp.clone(),
                acp_launch,
                fork_history.as_ref().map(|fork| Arc::downgrade(&fork.attempt)),
            )) as Arc<dyn fleet_harness::acp::AcpJournal>),
    };
    #[cfg(feature = "test-support")]
    if claimed_model_choice {
        REOPEN_CHOICE_PREPARED_PAUSE.pause(session.id).await;
    }
    let credentials = Arc::clone(&env.deps.credentials);
    let mut rechecks = 0;
    let authorized = async {
        if let Some(guard) = launch_guard.as_ref() {
            let generation = credentials
                .settled_check_within(|| guard(), &mut rechecks)
                .await?;
            spec.open_authority = Some((credentials.authority_epoch(generation), Arc::default()));
            Ok(())
        } else {
            env.check_reopen_guard(open_guard).await
        }
    }
    .await;
    if let Err(error) = authorized.map_err(ServiceError::not_sent) {
        return fail(
            &env,
            handoff.map_or(session, |_| starting.clone()),
            emitter,
            on_failure,
            Some(SessionState::Starting),
            error,
        )
        .await;
    }
    if claimed_model_choice {
        let mut consumed = session.clone();
        let attempt = ModelChoiceAttempt {
            phase: ModelChoicePhase::Consuming,
            owner: env.bus().epoch().0,
            intent: super::choice::candidate(&session),
            prior_confirmation: None,
        };
        let write = env.store_model_choice(&mut consumed, Some(attempt));
        #[cfg(feature = "test-support")]
        let written = {
            tokio::pin!(write);
            tokio::select! {
                biased;
                result = &mut write => result,
                () = REOPEN_CHOICE_WRITE_PAUSE.pause(session.id) => write.await,
            }
        };
        #[cfg(not(feature = "test-support"))]
        let written = write.await;
        if let Err(error) = written {
            return fail(
                &env,
                session,
                emitter,
                on_failure,
                Some(SessionState::Starting),
                error,
            )
            .await;
        }
        session = consumed;
        env.bus()
            .publish(EventBody::SessionUpserted(session.clone()));
    }
    let actor_life = async {
        let Some(hooks) = env.hooks() else {
            return Ok((None, None));
        };
        if guarded_new {
            return Ok((None, None));
        }
        if let Some(fork) = &fork_history {
            if !hooks.writer_owns_input() {
                return Ok((None, None));
            }
            let (owner, operation) = stage_fork_life(&env, fork, open_guard).await?;
            return Ok((Some(owner), Some(operation)));
        }
        hooks
            .install_actor_life(session.id, writer_reopen)
            .await
            .map(|owner| (owner, None))
    };
    let (mut actor_owner, fork_life_operation) = match Box::pin(actor_life).await {
        Ok(life) => life,
        Err(mut error) => {
            if claimed_model_choice {
                restore_pending_model_choice(&env, &mut session, &mut emitter, &mut error, true)
                    .await;
            }
            return fail(
                &env,
                handoff.map_or(session, |_| starting.clone()),
                emitter,
                on_failure,
                Some(SessionState::Starting),
                error,
            )
            .await;
        }
    };
    if actor_owner.is_some()
        || (guarded_new && env.hooks().is_some_and(|hooks| hooks.writer_owns_input()))
    {
        stream.fence_turn_enqueues();
    }
    let starts_managed_stdio = !plugins.managed_stdio.is_empty();
    if (claimed_model_choice || starts_managed_stdio)
        && let Err(mut error) = env.check_reopen_guard(open_guard).await
    {
        if claimed_model_choice {
            restore_pending_model_choice(&env, &mut session, &mut emitter, &mut error, false).await;
        }
        return fail(
            &env,
            handoff.map_or(session, |_| starting.clone()),
            emitter,
            on_failure,
            Some(SessionState::Starting),
            error,
        )
        .await;
    }
    // The adapter can wait inside driver.open (for example, for a Codex
    // thread slot). If the check after open refuses the caller, close the
    // harness and restore any pending model choice before starting an actor.
    if delegate_stop.is_some_and(CancellationToken::is_cancelled) {
        let mut error = spawn_stopped();
        if claimed_model_choice {
            restore_pending_model_choice(&env, &mut session, &mut emitter, &mut error, true).await;
        }
        return fail(
            &env,
            handoff.map_or(session, |_| starting.clone()),
            emitter,
            if spawning && !on_failure.needs_published_row() && !env.is_closing() {
                OnFailure::Restop
            } else {
                on_failure
            },
            Some(SessionState::Starting),
            error,
        )
        .await;
    }
    let managed_open_check = if starts_managed_stdio {
        spec.ensure_can_open()
    } else {
        Ok(())
    };
    if starts_managed_stdio && managed_open_check.is_ok() {
        (spec.managed_mcp, admitted.managed_stdio) = crate::mcp_servers::stdio::admit_stdio(
            &env.deps.supervisor,
            &session.cwd,
            plugins.managed_stdio,
            spec.managed_mcp_env_names.as_deref().unwrap_or_default(),
            &sink,
            &mut notices,
        );
    }
    let reopen_marker = (!is_new
        && handoff.is_none()
        && existing_acp.is_none()
        && super::fork::requires_checkpoint(session.harness.kind, &caps))
    .then(OperationId::new);
    let mut reopen_checkpoint_failed = false;
    let reopen_checkpoint = if let Some(open) = reopen_marker {
        let owner = HistoryMarkerOwner::Opening(open);
        match tokio::time::timeout(
            Duration::from_secs(5),
            env.store()
                .write(WriteCmd::BeginTurnlessHistory(session.id, owner)),
        )
        .await
        {
            Ok(Ok(outcome)) => outcome.rows == 1,
            failed => {
                reopen_checkpoint_failed = true;
                env.mark_history_write_failed_with_owner(
                    session.id,
                    None,
                    fleet_store::HistoryWriteFailure::Transcript,
                    Some(owner),
                )
                .await;
                tracing::warn!(session = %session.id, error = ?failed, "recording the reopen fork checkpoint failed");
                false
            }
        }
    } else {
        false
    };
    let can_retry = !starts_managed_stdio;
    let retry = launch_guard.clone().filter(|_| can_retry);
    let open_cancel = caller.clone();
    // A repeated check's own refusal, which replaces the harness error.
    let refusal = Arc::new(parking_lot::Mutex::new(None));
    let refused = Arc::clone(&refusal);
    let bindings = Arc::clone(&process_bindings);
    let opened_by = Arc::clone(&driver);
    let open_driver = async move {
        managed_open_check?;
        let attempt = async |candidate: SessionSpec, events| {
            if spawning && retry.is_some() && open_cancel.is_cancelled() {
                return Err(HarnessError::LaunchCancelled);
            }
            candidate.ensure_can_open()?;
            driver.open(candidate, events).await
        };
        if let Some((guard, (_, committed))) = retry.as_ref().zip(spec.open_authority.clone()) {
            while rechecks < AUTHORITY_RECHECKS {
                let result = attempt(spec.clone(), sink.clone()).await;
                let stale = matches!(result, Err(HarnessError::AuthorityChanged));
                if !stale || committed.load(Ordering::Relaxed) {
                    return result;
                }
                rechecks += 1;
                bindings.revoke(true);
                let check = credentials.settled_check_within(|| guard(), &mut rechecks);
                let seen = tokio::select! {
                    biased;
                    () = open_cancel.cancelled() => return Err(HarnessError::LaunchCancelled),
                    result = check => result.map_err(|error| {
                        *refused.lock() = Some(error.not_sent());
                        HarnessError::AuthorityChanged
                    })?,
                };
                // Each check of a repeat also asks if the caller is still there.
                let gone = open_cancel.clone();
                let here = move |go: &mut dyn FnMut()| (!gone.is_cancelled()).then(go).is_some();
                let epoch = credentials.authority_epoch(seen).with_check(Arc::new(here));
                spec.open_authority = Some((epoch, Arc::clone(&committed)));
            }
        }
        attempt(spec, sink).await
    };
    let opened = if let Some(fork) = &mut fork_history {
        let permit = fork.route_permit.take();
        Some(fork.attempt.open_native(&env, permit, open_driver).await)
    } else {
        let limit = tokio::time::Instant::now() + OPEN_TIMEOUT;
        let limit = if uses_acp_journal {
            acp_deadline.map_or(limit, |deadline| limit.min(deadline))
        } else {
            limit
        };
        if tokio::time::Instant::now() >= limit {
            None
        } else {
            tokio::time::timeout_at(limit, open_driver).await.ok()
        }
    };
    drop(route_permit);
    admitted.finish_starting();
    let handle = match opened {
        Some(Ok(handle)) => {
            // Which process serves the session, so a socket peer under it is
            // known to be this session's (or this pool's) agent.
            if let Some(pid) = handle.os_pid() {
                process_bindings.bind(pid);
            }
            handle
        }
        Some(Err(e)) => {
            let refused_restore = matches!(e, HarnessError::RestoreRefused(_));
            let known_refusal = matches!(
                e,
                HarnessError::Launch { .. }
                    | HarnessError::Unsupported(_)
                    | HarnessError::Auth(_)
                    | HarnessError::HistoryUnavailable(_)
                    | HarnessError::LaunchCancelled
            ) || refused_restore
                || matches!(e, HarnessError::MissingStartFile(_));
            let unchanged_history = known_refusal
                || matches!(
                    e,
                    HarnessError::Unavailable(_)
                        | HarnessError::Busy
                        | HarnessError::AuthorityChanged
                );
            let provider_refusal = !is_new
                && open_guard.is_some()
                && origin == OpenOrigin::Agent
                && (matches!(e, HarnessError::Auth(_))
                    || matches!(&e, HarnessError::RestoreRefused(source)
                        if matches!(source.as_ref(), HarnessError::Auth(_))));
            let mut cause = &e;
            while let HarnessError::RestoreRefused(inner) | HarnessError::NotDispatched(inner) =
                cause
            {
                cause = inner;
            }
            let resume_reply = match (session.harness.kind, cause) {
                (HarnessKind::Acp, HarnessError::Protocol(why))
                    if why.starts_with(fleet_harness::acp::SESSION_UNLISTED) =>
                {
                    Some(&crate::error::SESSION_GONE)
                }
                (HarnessKind::Acp, HarnessError::Protocol(why)) if !is_fleet_reason(why) => {
                    Some(&crate::error::OPEN_UNKNOWN)
                }
                (HarnessKind::Acp, HarnessError::AgentRefused(_)) => Some(
                    &"The agent refused to open this session or sent a reply that Fleet could not read. Check the agent, then resume again.",
                ),
                (HarnessKind::Acp, HarnessError::Auth(_)) => Some(
                    &"The agent needs you to sign in. Sign in with the agent's own program, then resume again.",
                ),
                _ if handoff.is_some() && cause.conversation_gone() => {
                    Some(&crate::error::SESSION_GONE)
                }
                _ => None,
            };
            // Fleet ended the open itself: only its own checks make these two errors.
            let ended = matches!(
                cause,
                HarnessError::LaunchCancelled | HarnessError::AuthorityChanged
            );
            let mut error = refusal.lock().take().unwrap_or_else(|| match e {
                _ if ended && caller.is_cancelled() => HarnessError::LaunchCancelled.into(),
                e => e.into(),
            });
            error.resume_reply = resume_reply;
            if provider_refusal {
                error = error.unsent(UnsentCause::WakeOpenRefused);
            } else if known_refusal && first_turn.is_some() {
                error = error.not_sent();
            }
            error.harness_open = !ended;
            record_failed_open_model_choice(
                &env,
                &mut session,
                &mut emitter,
                &stream,
                &mut error,
                known_refusal || ended,
            )
            .await;
            if reopen_checkpoint
                && unchanged_history
                && let Err(error) = env.store().write(WriteCmd::SettleHistory(session.id)).await
            {
                tracing::warn!(session = %session.id, %error, "could not settle the refused open");
            }
            return fail(
                &env,
                handoff.map_or(session, |_| starting.clone()),
                emitter,
                on_failure,
                Some(SessionState::Starting),
                error,
            )
            .await;
        }
        None => {
            let mut error = ServiceError::new(
                fleet_protocol::error::ErrorCode::Timeout,
                "timed out opening the harness",
            );
            error.harness_open = true;
            record_failed_open_model_choice(
                &env,
                &mut session,
                &mut emitter,
                &stream,
                &mut error,
                false,
            )
            .await;
            return fail(
                &env,
                handoff.map_or(session, |_| starting.clone()),
                emitter,
                on_failure,
                Some(SessionState::Starting),
                error,
            )
            .await;
        }
    };

    if let (Some(open), Some(process)) = (reopen_marker, process_bindings.history_process())
        && !matches!(
            tokio::time::timeout(
                Duration::from_secs(5),
                env.store()
                    .write(WriteCmd::BindTurnlessHistory(session.id, open, process)),
            )
            .await,
            Ok(Ok(_))
        )
    {
        tracing::warn!(session = %session.id, "could not bind the reopen history marker");
    }

    #[cfg(feature = "test-support")]
    REOPEN_OPENED_PAUSE.pause(session.id).await;
    let reopening = if let Some(fork) = fork_history {
        Box::pin(async {
            admitted.check_checkout_available()?;
            let mut copied = session.clone();
            copied.last_turn = fork.last_turn;
            let attempt = &fork.attempt;
            copied.native = handle.native_ref();
            // Fleet can end before the mode is decided. The change to `Idle` writes the mode.
            copied.permission_mode = creation.map_or(session.permission_mode, |new| new.strictest);
            let acp = if uses_acp_journal {
                Some(
                    attempt
                        .take_acp_stage()
                        .ok_or_else(|| ServiceError::conflict("ACP fork has no source intent"))?,
                )
            } else {
                None
            };
            super::fork::record_native_fork(&env, attempt.child, copied.native.clone()).await?;
            let through = fork.boundary.as_ref().map(|(turn, _)| *turn);
            let transcript = env
                .store()
                .prepare_transcript_copy(
                    attempt.source,
                    session.id,
                    through,
                    Some(Arc::clone(&attempt.fence)),
                )
                .await
                .map_err(|error| super::fork::fork_store_error(attempt.source, error))?;
            let mut copy = Vec::with_capacity(5);
            if let Some((through, native_id)) = fork.boundary {
                copy.push(WriteCmd::CheckForkSource {
                    session: attempt.source,
                    through,
                    native_id,
                });
            }
            copy.extend([
                WriteCmd::UpsertItem {
                    session: session.id,
                    item: fleet_core::event::Item::session_created(session.id, session.created_at),
                },
                transcript,
            ]);
            let source = attempt.source;
            if env
                .store()
                .read(move |conn| super::transcript_gap(conn, source))
                .await?
            {
                copy.push(super::compact::transcript_gap_write(session.id));
            }
            copy.push(if let Some(stage) = &acp {
                WriteCmd::RecordAcpForkCommit {
                    child: session.id,
                    source: stage.source.clone(),
                    attempt: stage.attempt,
                    target: fleet_core::acp_lifecycle::NativeKey::for_ref(&copied.native, None)
                        .ok_or_else(|| {
                            ServiceError::conflict("ACP fork child has no native binding")
                        })?,
                }
            } else {
                WriteCmd::RecordForkCommit(session.id)
            });
            let (acp, claim) = match acp {
                Some(stage) => (Some((stage.source, stage.attempt)), Some(stage.eligible)),
                None => (None, None),
            };
            attempt
                .copy(&env, WriteCmd::Batch(copy), open_guard, claim)
                .await?;
            let publish = if let Some((source, attempt)) = acp {
                WriteCmd::PublishAcpFork {
                    session: copied.clone(),
                    life_operation: fork_life_operation,
                    source,
                    attempt,
                }
            } else {
                WriteCmd::PublishFork {
                    session: copied.clone(),
                    life_operation: fork_life_operation,
                }
            };
            attempt.release_holds(&env);
            copied.permission_mode = session.permission_mode;
            session = copied;
            #[cfg(feature = "test-support")]
            if !env.fork_restore_pause.released(attempt.source, ()).await {
                return Err(ServiceError::unavailable(
                    "could not read the copied transcript",
                ));
            }
            emitter = tokio::time::timeout(
                Duration::from_secs(5),
                Emitter::restored(env.store(), env.bus().clone(), &session),
            )
            .await
            .map_err(|_| {
                ServiceError::unavailable("reading the copied transcript took too long")
            })??;
            let mut starting = emitter.state_item(None, &session);
            starting.order = Some(emitter.seq() + 2);
            // The only check of a later lowering for a person's fork, which has no guard.
            env.check_fork_mode(attempt.source, session.permission_mode)
                .await?;
            attempt
                .register(
                    &env,
                    WriteCmd::Batch(vec![
                        publish,
                        WriteCmd::UpsertItem {
                            session: session.id,
                            item: starting.clone(),
                        },
                        WriteCmd::SetSessionEventSeq {
                            session: session.id,
                            seq: emitter.seq() + 3,
                        },
                    ]),
                    open_guard,
                )
                .await?;
            emitter.emit(EventKind::ItemUpserted {
                item: fleet_core::event::Item::session_created(session.id, session.created_at),
            });
            emitter.publish_state(starting, &session);
            env.bus()
                .publish(EventBody::SessionUpserted(session.clone()));
            Ok((None, None))
        })
        .await
    } else if guarded_new {
        session.native = handle.native_ref();
        async {
            if let Some(hooks) = env.hooks() {
                actor_owner = hooks.install_actor_life(session.id, None).await?;
            }
            publish_starting(&env, &session, &mut emitter, None, true, true).await?;
            Ok((None, None))
        }
        .await
    } else if let Some(guard) = reopen_guard {
        env.announce_reopened(session.id, was_stopped, Some(guard))
            .await
            .map(|reopening| (Some(reopening), None))
    } else {
        env.check_reopen_guard(open_guard)
            .await
            .map(|()| (None, None))
    };
    let reopening = match (reopening, open_guard) {
        (Ok((reopening, _)), Some(guard)) if claimed_model_choice && first_turn.is_some() => {
            #[cfg(feature = "test-support")]
            env.turn_checks_pause.pause(session.id).await;
            let credentials = &env.deps.credentials;
            credentials
                .settled_check(|| guard())
                .await
                .map(|generation| (reopening, Some(credentials.authority_epoch(generation))))
                .map_err(ServiceError::not_sent)
        }
        (result, _) => result,
    };
    let (_reopening, choice_authority) = match reopening {
        Ok(reopening) => reopening,
        Err(mut error) => {
            if guarded_new || existing_acp.is_some() {
                handle.abandon_acp_open();
            }
            drop(stream);
            if let Some(hooks) = env.hooks() {
                hooks.open_failed(session.id);
            }
            admitted.release_routes();
            if !matches!(on_failure, OnFailure::DiscardFork) {
                let _ =
                    tokio::time::timeout(Duration::from_secs(30), handle.close(CloseMode::Park))
                        .await;
            }
            if claimed_model_choice {
                if handle.model_choice_unsettled() {
                    env.keep_model_choice_fence(session.id, &handle);
                }
                restore_pending_model_choice(&env, &mut session, &mut emitter, &mut error, true)
                    .await;
            }
            // A failed handoff open keeps the old harness's row.
            return fail(
                &env,
                handoff.map_or(session, |_| starting.clone()),
                emitter,
                on_failure,
                Some(SessionState::Starting),
                error,
            )
            .await;
        }
    };

    // 3. Register and start the actor after reconciling the open's model choice.
    //
    //    A forced worktree removal that began while the harness was opening
    //    (opening itself is not interruptible) still gets an actor, so the
    //    state is persisted and the process closed the normal way, but the
    //    first turn is dropped and the session is stopped right below.
    let scheduled = first_turn.as_ref().is_some_and(|turn| turn.scheduled);
    let dropped_for_removal = removal.is_cancelled();
    let first_turn = if dropped_for_removal {
        None
    } else {
        first_turn.map(|mut turn| {
            if turn.choice_authority.is_none() {
                turn.choice_authority = choice_authority;
            }
            if let Some(stop) = delegate_stop {
                turn.guard = Some(guard_first_dispatch(stop.clone(), turn.guard));
            }
            turn
        })
    };
    let shutdown_pending_turn = env.is_closing() && first_turn.is_some();
    // A follow-up that the store did not accept stays held, and the next start tells its parent.
    let held_followup = (first_turn.as_ref())
        .and_then(|turn| turn.dispatch_fence.as_ref())
        .is_some_and(|fence| !fence.followups.is_empty());
    if resume_mode == ResumeMode::Continue
        && let Some(native) = resume
    {
        session.native = native;
    }
    let native = handle.native_ref();
    if native.id.is_some() {
        session.native = native;
    }
    if !is_new
        && resume_mode == ResumeMode::Continue
        && session.harness.kind == fleet_core::model::HarnessKind::Codex
    {
        Box::pin(env.refresh_transcript_gap(session.id, session.project_id, handle.as_ref())).await;
    }
    // The open taught the driver whether this agent can resume. The event that
    // says so comes later, and an eviction can ask before the actor reads it.
    caps.resume = opened_by
        .capabilities(session.harness.agent.as_deref())
        .resume;
    let resumable = caps.resume && session.native.id.is_some();
    // The session has the focused-response tool when the thread it opened has it:
    // in-band tools (not on a started Codex thread that recorded none) or the HTTP route.
    let fleet_tools = tools_given
        && (tools_http || (caps.in_band_tools && !super::focus::codex_route_only(&session)))
        && !super::focus::old_codex_thread(&session);
    // Focus Mode needs the tool: an open that cannot give it ends Focus Mode.
    let focus_off = session.focus && !fleet_tools;
    if focus_off {
        session.focus = false;
        // Sent with the startup notices, which the actor emits after the open commits.
        notices.push(Notice {
            severity: fleet_core::event::Severity::Warning,
            code: "focus_mode_off".into(),
            message: "Focus Mode is off: this session's agent did not get \
                      fleet_send_focused_response when it started"
                .into(),
            limit: None,
            compaction: None,
        });
    }
    let announce =
        cfg!(feature = "ext-host") && !is_new && session.harness.kind == HarnessKind::Claude;
    let (tx, rx) = mpsc::channel(COMMAND_CAPACITY);
    let mut live = Live::new(
        session,
        claim.generation.clone(),
        tx,
        handle,
        Arc::clone(&process_bindings),
        resumable,
        grant.pinned,
        plugin_state,
        endpoint_models,
    );
    live.route_digest = route_digest;
    live.writer_life = actor_owner.and_then(|owner| Some((owner.incarnation, owner.life?)));
    live.fleet_tools = fleet_tools;
    live.tool_grant = tools_given;
    live.credential_generation = Some(credential_generation);
    // Cwd-only sessions protect their checkout without changing their row.
    live.worktree = admitted.worktree_id();
    // Until the commit, reads show the stored row (the old harness).
    if let Some(existing) = &existing_acp {
        live.provisional = parking_lot::Mutex::new(Some(Box::new(existing.row.clone())));
    } else if handoff.is_some() {
        live.provisional = parking_lot::Mutex::new(Some(Box::new(starting.clone())));
    }
    let live = Arc::new(live);
    let (ready_tx, ready_rx) = oneshot::channel();
    let mut actor = Box::new(Actor::new(ActorParts {
        env: Arc::clone(&env),
        live: Arc::clone(&live),
        rx,
        stream,
        route_notices,
        gemini_route_generation,
        emitter,
        caps,
        admitted,
        actor_owner,
        startup: Startup {
            announce_plugins: announce,
            creation,
            notices,
            first_turn,
            ready: ready_tx,
            history_checkpoint: reopen_checkpoint,
            opening_marker: reopen_marker,
            turnless_history_failed: reopen_checkpoint_failed,
            handoff,
            existing_acp,
        },
    }));
    if claimed_model_choice {
        Box::pin(actor.settle_open_model_choice()).await;
    }
    if guarded_new && let (Some(owner), Some(hooks)) = (actor_owner, env.hooks()) {
        hooks.prepare_fresh_actor_scan(live.id, owner);
    }
    if !claim.promote(Arc::clone(&live)) {
        return Err(ServiceError::conflict("session opening changed"));
    }
    let live_id = live.id;
    let actor_env = Arc::clone(&env);
    let task = tokio::spawn(async move {
        // A selection change that landed while the harness was opening.
        let sync = actor_env.sync_plugin_generation(live_id);
        actor.pending_copies = if is_fork {
            tokio::time::timeout(Duration::from_secs(5), sync)
                .await
                .unwrap_or(true)
        } else {
            sync.await
        };
        actor.run().await;
    });
    #[cfg(any(test, feature = "test-support"))]
    env.actor_tasks.lock().push(task);
    #[cfg(not(any(test, feature = "test-support")))]
    drop(task);
    let ready = if is_fork {
        tokio::time::timeout(Duration::from_secs(60), ready_rx)
            .await
            .map_err(|_| {
                ServiceError::unavailable("the fork was registered but its actor is still starting")
            })?
    } else {
        ready_rx.await
    };
    let (first_turn, reopen) = match ready {
        Ok(Ok(())) => (Ok(()), None),
        Ok(Err(FirstTurnFailed::Error(e))) => (Err(e), None),
        Ok(Err(FirstTurnFailed::Reopen(turn))) => {
            let row = classify_scheduled_send(DeliveryEvidence::Reopen);
            (
                Err(CallError::Reopen.into_service(live.id).not_sent()),
                (row == DeliveryOutcome::Restartable).then_some(*turn),
            )
        }
        Err(_) => (
            Err(ServiceError::internal("session actor ended during startup")),
            None,
        ),
    };
    if guarded_new
        && actor_owner.is_some()
        && let Some(hooks) = env.hooks()
    {
        hooks.fresh_actor_ready(live.id);
    }
    let removed = removal.is_cancelled();
    let reopen_before_close = reopen.is_some();
    // A removed or closing session is not opened again; a turn that
    // announces its refusal says so while the actor still runs.
    let reopen = if removed || env.is_closing() {
        if let Some(turn) = reopen.as_ref().filter(|turn| turn.announce_failure)
            && let Err(e) = &first_turn
        {
            let _ = live
                .call(|reply| Command::Notice {
                    notice: Box::new(initial_prompt_failed(e, &turn.preflight_input)),
                    reply: Some(reply),
                })
                .await;
        }
        None
    } else {
        reopen
    };
    let first_turn = if removed && (!scheduled || dropped_for_removal) {
        Err(worktree_removed_during_open())
    } else if scheduled && env.is_closing() && reopen_before_close {
        Err(ServiceError::shutting_down())
    } else {
        first_turn
    };
    #[cfg(test)]
    if removed {
        env.starting_gate.pause(live.id).await;
    }
    if removed || env.is_closing() {
        // Shutdown (or a forced worktree removal) began while this session
        // was opening: do not leave an orphan behind it.
        let (mode, policy) = if removed {
            (CloseMode::Stop, ClosePolicy::Force)
        } else {
            let mode = if live.resumable.load(std::sync::atomic::Ordering::Relaxed) {
                CloseMode::Park
            } else {
                CloseMode::Stop
            };
            (
                mode,
                ClosePolicy::Shutdown {
                    mid_turn: shutdown_pending_turn
                        && !(held_followup && first_turn.as_ref().is_err_and(|e| e.not_sent)),
                },
            )
        };
        let close = live.call(|reply| {
            Command::Close(Box::new(CloseCmd {
                mode,
                policy,
                reply,
                ancestor: false,
                tree_stop: None,
                accepted: None,
                guard: None,
            }))
        });
        if is_fork {
            let _ = tokio::time::timeout(Duration::from_secs(30), close).await;
        } else {
            let _ = close.await;
        }
    }
    // What this open was in the way of asks again now, whoever still waits for the open.
    if let Some(hooks) = env.hooks() {
        hooks.claim_released(live.id);
    }
    Ok(Opened {
        live,
        first_turn,
        reopen,
        removed,
    })
}

async fn stage_fork_life(
    env: &Env,
    fork: &ForkHistory,
    guard: Option<&SendGuard>,
) -> ServiceResult<(InputOwner, uuid::Uuid)> {
    let operation = uuid::Uuid::now_v7();
    let child = fork.attempt.child;
    let incarnation = tokio::time::timeout(Duration::from_secs(5), async {
        env.write_fork(
            fork.attempt.source,
            WriteCmd::StageForkLife(child, operation),
            guard,
        )
        .await?;
        env.store()
            .read(move |conn| fleet_store::forks::provisional_incarnation(conn, child, operation))
            .await?
            .ok_or_else(|| ServiceError::conflict("fork_reservation_stale"))
    })
    .await
    .map_err(|_| ServiceError::unavailable("the fork's actor life was not confirmed"))??;
    let life = fleet_store::forks::FIRST_ACTOR_LIFE;
    Ok((
        InputOwner {
            incarnation,
            parent: None,
            parent_incarnation: None,
            reservation: None,
            generation: None,
            revision: life,
            life: Some(life),
        },
        operation,
    ))
}

fn release_unused_actor_life(
    session: fleet_core::SessionId,
    expected: OwnerSnapshot,
) -> Option<WriteCmd> {
    unused_actor_life(expected).then(|| {
        WriteCmd::BrokerDelivery(Box::new(Write::ReopenOwner(Box::new(ReopenOwner {
            operation: uuid::Uuid::now_v7(),
            session,
            expected,
            update: ReopenUpdate::ReleaseUnusedLife,
        }))))
    })
}

fn unused_actor_life(expected: OwnerSnapshot) -> bool {
    !expected.reopening
        && expected.key.life == Some(expected.key.revision)
        && matches!(expected.phase, OwnerPhase::Idle | OwnerPhase::Reserved)
        && expected.turn.is_none()
        && expected.wait.is_none()
        && expected.dispatch_attempt.is_none()
        && expected.provider_fence.is_none()
}

pub(super) async fn recover_abandoned_start(
    env: &Arc<Env>,
    id: fleet_core::SessionId,
    at_boot: bool,
) -> ServiceResult<bool> {
    let scope = if at_boot {
        StartScope::UnpublishedNew
    } else {
        StartScope::Any
    };
    let Some((mut row, fence)) = read_acp_start(env, id, scope).await? else {
        return Ok(false);
    };
    if let Some(hooks) = env.hooks() {
        hooks.open_failed(id);
    }
    let mut emitter = Emitter::restored(env.store(), env.bus().clone(), &row).await?;
    row.state = SessionState::Failed {
        reason: "ACP open failed: startup outcome unknown".into(),
    };
    persist_failed_open(
        env,
        &mut emitter,
        row,
        Some(SessionState::Starting),
        Some(fence),
    )
    .await?;
    Ok(true)
}

enum StartScope {
    Any,
    CheckedBinding,
    UnpublishedNew,
}

struct FailedStartFence {
    generation: [u8; 16],
    owner: Option<OwnerSnapshot>,
}

async fn read_acp_start(
    env: &Env,
    id: fleet_core::SessionId,
    scope: StartScope,
) -> fleet_store::Result<Option<(Session, FailedStartFence)>> {
    use fleet_store::acp_lifecycle::{binding, checked_new_unpublished, row_generation};

    env.store()
        .read(move |conn| {
            let snapshot = conn.unchecked_transaction()?;
            let Some(row) = fleet_store::sessions::get(&snapshot, id)? else {
                return Ok(None);
            };
            if row.harness.kind != HarnessKind::Acp || row.state != SessionState::Starting {
                return Ok(None);
            }
            let matches = match scope {
                StartScope::Any => true,
                StartScope::UnpublishedNew => checked_new_unpublished(&snapshot, id)?,
                StartScope::CheckedBinding => binding(&snapshot, id)?.is_some_and(|binding| {
                    row.native.id.as_deref() == Some(binding.key.native_id.as_str())
                }),
            };
            if !matches {
                return Ok(None);
            }
            let Some(generation) = row_generation(&snapshot, id)? else {
                return Ok(None);
            };
            let owner = owner_snapshot(&snapshot, id)?;
            if matches!(scope, StartScope::UnpublishedNew) && !owner.is_some_and(unused_actor_life)
            {
                return Ok(None);
            }
            Ok(Some((row, FailedStartFence { generation, owner })))
        })
        .await
}

async fn recover_refused_handoff(env: &Env, session: &mut Session) -> ServiceResult<()> {
    let Some(handoff) = session
        .handoff
        .as_mut()
        .filter(|handoff| handoff.due_sent.is_some())
    else {
        return Ok(());
    };
    let id = session.id;
    let Some(owner) = env
        .store()
        .read(move |conn| owner_snapshot(conn, id))
        .await?
    else {
        return Ok(());
    };
    let Some(turn) = owner.turn.filter(|_| {
        owner.phase == OwnerPhase::InputCommitted
            && owner.key.generation.is_none()
            && !owner.slot_held
            && !owner.reopening
    }) else {
        return Ok(());
    };
    let attempt = match owner.dispatch_attempt {
        Some(1) => DispatchAttempt::First,
        Some(2) => DispatchAttempt::Retry,
        _ => return Ok(()),
    };
    let end = Write::EndOwner(Box::new(EndOwner {
        operation: uuid::Uuid::now_v7(),
        session: id,
        owner: owner.key,
        turn,
        evidence: EndEvidence::DefinitelyUnsent(Some(attempt)),
        disposition: EndDisposition::Idle,
    }));
    env.store()
        .write(WriteCmd::BrokerDelivery(Box::new(end)))
        .await?;
    let due = handoff.due;
    let debt_kept = env
        .store()
        .read(move |conn| {
            Ok(fleet_store::sessions::get(conn, id)?
                .and_then(|session| session.handoff)
                .is_some_and(|handoff| handoff.due == due && handoff.due_sent.is_none()))
        })
        .await?;
    if debt_kept {
        handoff.due_sent = None;
    }
    Ok(())
}

fn spawn_stopped() -> ServiceError {
    ServiceError::conflict("the delegation was stopped before its first turn").not_sent()
}

fn guard_first_dispatch(stop: CancellationToken, guard: Option<SendGuard>) -> SendGuard {
    Arc::new(move || {
        let stop = stop.clone();
        let guard = guard.clone();
        Box::pin(async move {
            if stop.is_cancelled() {
                return Err(spawn_stopped());
            }
            if let Some(guard) = guard {
                guard().await?;
            }
            if stop.is_cancelled() {
                return Err(spawn_stopped());
            }
            Ok(())
        })
    })
}

async fn publish_starting(
    env: &Env,
    session: &Session,
    emitter: &mut Emitter,
    previous: Option<SessionState>,
    is_new: bool,
    row_committed: bool,
) -> ServiceResult<()> {
    if is_new {
        emitter.emit(EventKind::ItemUpserted {
            item: fleet_core::event::Item::session_created(session.id, session.created_at),
        });
        if let Some(item) = fleet_core::event::Item::session_labels_on_create(session) {
            emitter.emit(EventKind::ItemUpserted { item });
        }
    }
    emitter
        .state(
            env.store(),
            if row_committed {
                WriteCmd::Batch(Vec::new())
            } else {
                WriteCmd::UpsertSession(session.clone())
            },
            previous,
            session,
            None,
            &env.turn_signal_tap,
        )
        .await?;
    env.bus()
        .publish(EventBody::SessionUpserted(session.clone()));
    Ok(())
}

#[cfg(test)]
mod origin_tests {
    use super::*;
    use crate::ctx::{Caller, Evidence, RequestCtx, SessionCaller};
    use crate::{DaemonConfig, DriverRegistry, Paths, test_support, test_tempdir};
    use fleet_core::SessionId;
    use fleet_core::event::Provenance;
    use fleet_harness::fake::FakeDriver;
    use fleet_protocol::request::CreateSession;

    #[tokio::test]
    async fn antigravity_open_requires_an_allowed_origin_at_the_driver_gate() {
        let source = SessionId::new();
        let agent = Caller::Session(SessionCaller {
            session: Some(source),
            harness: None,
            evidence: Evidence::Credential,
        });
        let origins = [
            (Caller::Person.open_origin(), OpenOrigin::Person),
            (agent.open_origin(), OpenOrigin::Agent),
            (Caller::Internal.open_origin(), OpenOrigin::Internal),
            (OpenOrigin::Scheduler, OpenOrigin::Scheduler),
            (
                OpenOrigin::from_turn(
                    &Caller::Internal,
                    &Provenance::DelegateNotice { child: source },
                ),
                OpenOrigin::BrokerNotice,
            ),
            (
                OpenOrigin::from_turn(&Caller::Person, &Provenance::System),
                OpenOrigin::Unknown,
            ),
            (
                OpenOrigin::from_turn(
                    &Caller::Unverified {
                        conflicting_session_evidence: false,
                    },
                    &Provenance::Human,
                ),
                OpenOrigin::Unknown,
            ),
        ];
        let mut mismatches = Vec::new();
        for delegates in [false, true] {
            let home = test_tempdir::TempDir::new().unwrap();
            let fake = FakeDriver::default().recording();
            let driver: Arc<dyn HarnessDriver> = Arc::new(fake.clone());
            let kernel = test_support::open(
                Paths::new(home.path().join("fleet")),
                DaemonConfig {
                    antigravity_delegates: delegates,
                    ..DaemonConfig::default()
                },
                DriverRegistry::new().with(Arc::clone(&driver)),
                fleet_proc::Supervisor::new(),
            )
            .await
            .unwrap();
            let source = kernel
                .sessions
                .create(
                    &RequestCtx::internal(),
                    CreateSession {
                        labels: fleet_core::session_labels::SessionLabels::default(),
                        select: None,
                        harness: HarnessRef::new(HarnessKind::Fake),
                        cwd: Some(home.path().to_path_buf()),
                        worktree: None,
                        model: None,
                        reasoning_effort: None,
                        speed: None,
                        permission_mode: None,
                        endpoint: None,
                        title: None,
                        no_endpoint: true,
                        plugins: None,
                        mcp_servers: None,
                        disabled_skills: Vec::new(),
                        initial_prompt: None,
                    },
                )
                .await
                .unwrap();
            let env = &kernel.sessions.env;
            for (origin, expected) in origins {
                assert_eq!(origin, expected);
                let id = SessionId::new();
                let session = Session {
                    id,
                    root: id,
                    native: NativeRef::default(),
                    harness: HarnessRef {
                        kind: HarnessKind::Acp,
                        agent: Some("antigravity".into()),
                    },
                    ..source.clone()
                };
                let caller = CancellationToken::new();
                let wait = Wait::Until(tokio::time::Instant::now() + Duration::from_secs(10));
                let admitted = env
                    .admit(&wait, env.hold(None).unwrap(), &caller)
                    .await
                    .unwrap();
                let result = Box::pin(open_session(
                    OpenParams {
                        env: Arc::clone(env),
                        driver: Arc::clone(&driver),
                        origin,
                        session,
                        is_new: true,
                        creation: None,
                        existing_acp: None,
                        acp_launch: None,
                        acp_deadline: None,
                        reopen_history: None,
                        resume: None,
                        resume_mode: ResumeMode::Continue,
                        fork_history: None,
                        endpoint: None,
                        route_choice: crate::sessions::DelegateRouteChoice::default(),
                        explicit: crate::sessions::settings::Explicit::default(),
                        caps: driver.capabilities(Some("antigravity")),
                        notices: Vec::new(),
                        first_turn: None,
                        on_failure: OnFailure::Fail,
                        admitted,
                        wait,
                        caller,
                        claim: env.claim(id).unwrap(),
                        handoff: None,
                    },
                    None,
                ))
                .await;
                let opened = fake.resume_refs(id);
                if delegates || origin == OpenOrigin::Person {
                    assert!(result.is_ok(), "{origin:?} did not reach the driver");
                    assert_eq!(opened, [None]);
                } else if let Err(error) = result {
                    let error = super::super::ops::cold_open_refusal(id, true, error);
                    assert_eq!(error.code, fleet_protocol::ErrorCode::Unauthorized);
                    assert_eq!(
                        error.unsent_cause,
                        Some(UnsentCause::AntigravityLaunchDisabled)
                    );
                    assert!(error.not_sent && error.message.contains("[antigravity] delegates"));
                    assert_eq!(opened, []);
                    assert!(env.get_session(id).await.is_err());
                } else {
                    mismatches.push((delegates, origin, opened.len()));
                }
            }
            kernel.shutdown().await;
        }
        assert!(
            mismatches.is_empty(),
            "unexpected driver calls: {mismatches:?}"
        );
    }
}

/// The reason a failed open records: it reaches session state and events,
/// so it carries no private absolute path.
fn failed_reason(error: &ServiceError) -> String {
    fleet_core::private_paths::hide(&format!("failed to start: {}", error.message))
}

async fn record_failed_open_model_choice(
    env: &Arc<Env>,
    row: &mut Session,
    emitter: &mut Emitter,
    stream: &EventStream,
    error: &mut ServiceError,
    known_refusal: bool,
) {
    let Some(mut attempt) = row.model_choice_attempt().cloned() else {
        return;
    };
    let waiting = stream.open_model_choice_fence().is_some_and(|fence| {
        env.keep_choice_fence(
            row.id,
            super::choice::ChoiceFence::OpenTimedOut(fence.clone()),
        )
    });
    if known_refusal {
        restore_pending_model_choice(env, row, emitter, error, true).await;
        return;
    }
    error.message.push_str("; ");
    if waiting {
        attempt.phase = ModelChoicePhase::TimedOut;
        if let Err(write_error) = env.store_model_choice(row, Some(attempt)).await {
            tracing::warn!(session = %row.id, error = %write_error, "recording the open timeout failed");
        }
        error
            .message
            .push_str("wait for the last model choice request to settle");
    } else {
        error.message.push_str(super::choice::REAFFIRM_REQUIRED);
    }
}

async fn restore_pending_model_choice(
    env: &Arc<Env>,
    row: &mut Session,
    emitter: &mut Emitter,
    error: &mut ServiceError,
    retry: bool,
) {
    let Some(mut attempt) = row.model_choice_attempt().cloned() else {
        return;
    };
    let revision = attempt.intent.revision;
    attempt.phase = ModelChoicePhase::Restoring;
    if env
        .store_model_choice(row, Some(attempt.clone()))
        .await
        .is_err()
        && let Err(write_error) = env.store_model_choice(row, Some(attempt)).await
    {
        tracing::warn!(session = %row.id, error = %write_error, "recording the model choice restore failed");
        if retry {
            env.retry_model_choice_restore(row.id, revision);
            error
                .message
                .push_str("; the parked model choice awaits restore");
        } else {
            emitter.model_choice_required();
            error.message.push_str("; ");
            error.message.push_str(super::choice::REAFFIRM_REQUIRED);
        }
    } else if env.restore_model_choice(row).await.is_err()
        && let Err(write_error) = env.restore_model_choice(row).await
    {
        tracing::warn!(session = %row.id, error = %write_error, "restoring the pending model choice failed");
        env.retry_model_choice_restore(row.id, revision);
        error
            .message
            .push_str("; the parked model choice awaits restore");
    }
}

fn restore_prior_state(previous: Option<SessionState>, fallback: OnFailure) -> OnFailure {
    match previous {
        Some(SessionState::Starting) if !matches!(fallback, OnFailure::KeepExisting) => {
            OnFailure::Fail
        }
        Some(state) if !matches!(fallback, OnFailure::KeepExisting) => {
            OnFailure::RestorePrior(state)
        }
        _ => fallback,
    }
}

/// Records a failed open and returns its error.
async fn fail(
    env: &Arc<Env>,
    mut session: Session,
    mut emitter: Emitter,
    on_failure: OnFailure,
    previous: Option<SessionState>,
    mut error: ServiceError,
) -> ServiceResult<Opened> {
    tracing::warn!(session = %session.id, class = ?error.code, "opening harness failed");
    if let Some(hooks) = env.hooks() {
        // `opened` granted tools (and a route token) for a harness that never
        // came up: release them.
        hooks.open_failed(session.id);
    }
    if matches!(on_failure, OnFailure::KeepExisting) {
        return Err(error);
    }
    let mut start_fence = None;
    let on_failure = if matches!(on_failure, OnFailure::GuardedNew) {
        let id = session.id;
        let saved = tokio::time::timeout(Duration::from_secs(5), async {
            env.store().flush().await?;
            read_acp_start(env, id, StartScope::CheckedBinding).await
        })
        .await;
        let Ok(Ok(Some((row, fence)))) = saved else {
            return Err(error);
        };
        session = row;
        start_fence = Some(fence);
        OnFailure::Fail
    } else {
        on_failure
    };
    if session.harness.kind == HarnessKind::Acp && session.native.id.is_none() {
        let id = session.id;
        let saved = tokio::time::timeout(Duration::from_secs(5), async {
            env.store().flush().await?;
            env.store()
                .read(move |conn| fleet_store::sessions::get(conn, id))
                .await
        })
        .await;
        match saved {
            Ok(Ok(Some(row))) => session.native = row.native,
            Ok(Ok(None)) => {}
            _ => return Err(error),
        }
    }
    let failed_delegate = session.parent.is_some() && matches!(on_failure, OnFailure::Fail);
    session.state = match on_failure {
        OnFailure::DiscardFork | OnFailure::KeepExisting | OnFailure::GuardedNew => {
            return Err(error);
        }
        OnFailure::Fail => SessionState::Failed {
            reason: failed_reason(&error),
        },
        OnFailure::Repark => SessionState::Parked,
        OnFailure::Restop => SessionState::Stopped,
        OnFailure::RestorePrior(state) => state,
    };
    if let Err(write_error) =
        persist_failed_open(env, &mut emitter, session, previous, start_fence).await
    {
        tracing::warn!(error = %write_error, "persisting failed-start history failed");
    } else if failed_delegate && error.unsent_cause.is_none() {
        error.unsent_cause = Some(UnsentCause::OpenFailed);
    }
    Err(error)
}

async fn persist_failed_open(
    env: &Env,
    emitter: &mut Emitter,
    mut session: Session,
    previous: Option<SessionState>,
    start_fence: Option<FailedStartFence>,
) -> fleet_store::Result<()> {
    session.last_active_at = Timestamp::now();
    let upsert = WriteCmd::UpsertSession(session.clone());
    let command = if let Some(fence) = start_fence {
        let mut batch = vec![WriteCmd::RequireAcpReopenGeneration(
            session.id,
            fence.generation,
        )];
        batch.extend(
            fence
                .owner
                .and_then(|owner| release_unused_actor_life(session.id, owner)),
        );
        batch.push(upsert);
        WriteCmd::Batch(batch)
    } else {
        upsert
    };
    emitter
        .state(
            env.store(),
            command,
            previous,
            &session,
            None,
            &env.turn_signal_tap,
        )
        .await?;
    if session.state != SessionState::Parked
        && let Some(hooks) = env.hooks()
    {
        hooks.mail_ended(session.id);
    }
    env.bus().publish(EventBody::SessionUpserted(session));
    Ok(())
}

fn check_build_route(
    build: &AgentBuild,
    endpoint: Option<&crate::endpoints::Prepared>,
) -> Result<(), &'static str> {
    if !matches!(build, AgentBuild::Disabled)
        && endpoint
            .and_then(crate::endpoints::Prepared::gateway_credential_env)
            .is_some_and(reserved_var)
    {
        return Err("The selected endpoint cannot use an agent build variable");
    }
    Ok(())
}

pub(super) fn recovery_open_check(
    build: &AgentBuild,
    endpoint: Option<&crate::endpoints::Prepared>,
) -> Option<fleet_harness::spi::OpenCheck> {
    match check_build_route(build, endpoint) {
        Ok(()) => build.open_check(),
        Err(reason) => Some(Arc::new(move || {
            Err(HarnessError::InvalidSetting(reason.into()))
        })),
    }
}

pub(super) fn agent_launch_env(env: &Env) -> Vec<(String, Option<String>)> {
    agent_env(
        &env.deps.config.agent_env,
        env.deps.credentials.agent_homes(),
    )
}

/// The environment every harness process gets on top of the configured agent
/// env: the issuing daemon's home (`FLEET_SESSION_HOME`, so a client holding a
/// credential never respawns this daemon itself). Drop inherited session
/// credentials and IDs so each harness can supply its own session identity.
/// The same for every session, so it never splits a harness process pool.
pub(super) fn agent_env(
    configured: &[(String, Option<String>)],
    homes: &[std::path::PathBuf],
) -> Vec<(String, Option<String>)> {
    use fleet_core::session_credential::{
        SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV, SESSION_ID_ENV,
    };
    let mut env = configured.to_vec();
    env.retain(|(key, _)| {
        ![SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV, SESSION_ID_ENV].contains(&key.as_str())
    });
    env.push((SESSION_CREDENTIAL_ENV.to_owned(), None));
    env.push((SESSION_ID_ENV.to_owned(), None));
    // The chain of roots above the agent (this daemon's first, absolute so an
    // agent working elsewhere compares the same directories), as a path list.
    // A root that cannot be written into the list (it contains the path-list
    // separator, or is not UTF-8) makes the chain unknown: agents then start
    // no daemon at all (`fleet_client::targets_session_home`), whether or not
    // they hold a credential.
    let chain = match std::env::join_paths(homes).map(std::ffi::OsString::into_string) {
        Ok(Ok(chain)) if !chain.is_empty() => Some(chain),
        Ok(Ok(_)) if homes.is_empty() => None,
        Ok(_) | Err(_) => {
            tracing::warn!(
                "a fleet root cannot go in FLEET_SESSION_HOME; agents will start no daemon"
            );
            Some(fleet_core::session_credential::SESSION_HOME_UNKNOWN.to_owned())
        }
    };
    env.push((SESSION_HOME_ENV.to_owned(), chain));
    env
}

#[cfg(test)]
mod tests {
    //! What every harness process's environment gets from the daemon: a
    //! security boundary (a daemon started inside an agent session must not
    //! hand its creator's credential on) and a pool-key concern (the result
    //! must be the same for every session, or Codex and ACP pools split).

    use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV};

    use super::agent_env;

    #[test]
    fn pooled_launch_strips_stale_session_id() {
        const KEY: &str = "FLEET_SESSION_ID";
        for configured in [vec![], vec![(KEY.to_owned(), Some("stale".to_owned()))]] {
            let env = agent_env(&configured, &[]);
            let edits: Vec<_> = env.iter().filter(|(key, _)| key == KEY).collect();
            assert_eq!(edits, [&(KEY.to_owned(), None)]);
        }
    }

    #[test]
    fn agent_env_names_this_home_and_strips_an_inherited_credential() {
        let configured = vec![
            ("KEEP".to_owned(), Some("1".to_owned())),
            (
                SESSION_CREDENTIAL_ENV.to_owned(),
                Some("ses_x.inherited".to_owned()),
            ),
            (
                SESSION_HOME_ENV.to_owned(),
                Some("/somewhere/else".to_owned()),
            ),
        ];
        // What `Credentials::with_inherited` hands a daemon nested under
        // another: its own (absolute) root, then the root above it.
        let homes = vec![
            std::path::PathBuf::from("/fleet/test/nested"),
            std::path::PathBuf::from("/fleet/test/outer"),
        ];
        let env = agent_env(&configured, &homes);
        let value = |key: &str| env.iter().filter(|(k, _)| k == key).collect::<Vec<_>>();
        assert_eq!(value("KEEP").len(), 1);
        assert_eq!(
            value(SESSION_CREDENTIAL_ENV),
            vec![&(SESSION_CREDENTIAL_ENV.to_owned(), None)]
        );
        let chain = value(SESSION_HOME_ENV);
        assert_eq!(chain.len(), 1);
        let chain = chain[0].1.as_deref().expect("a chain");
        let parsed: Vec<_> = std::env::split_paths(chain).collect();
        assert_eq!(parsed, homes);
        // Nothing in it depends on the session, so it is the same for every
        // one and never splits a harness process pool.
        assert_eq!(env, agent_env(&configured, &homes));
        // A root the path list cannot hold makes the chain unknown, never
        // absent, so agents (with a credential or not) start no daemon.
        #[cfg(windows)]
        let unlistable = vec![std::path::PathBuf::from(r#"/fleet/test/a"b"#)];
        #[cfg(not(windows))]
        let unlistable = vec![std::path::PathBuf::from("/fleet/test/a:b")];
        let env = agent_env(&configured, &unlistable);
        let chain = env
            .iter()
            .find(|(k, _)| k == SESSION_HOME_ENV)
            .expect("a chain entry");
        assert_eq!(
            chain.1.as_deref(),
            Some(fleet_core::session_credential::SESSION_HOME_UNKNOWN)
        );
    }

    /// Gate re-check item 6: a failed open's reason carries no private
    /// absolute path.
    #[test]
    fn failed_reasons_hide_private_paths() {
        let Some(home) = std::env::var("HOME").ok().filter(|h| h.len() > 1) else {
            return;
        };
        let reason = super::failed_reason(&crate::error::ServiceError::internal(format!(
            "spawn {home}/bin/agy"
        )));
        assert_eq!(reason, "failed to start: spawn ~/bin/agy");
    }
}
