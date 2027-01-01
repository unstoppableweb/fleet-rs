//! `fleet_delegate`: accepting a delegation, admission, and launching the
//! child session.

use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::event::{Provenance, TurnInput};
use fleet_core::model::{
    CreatedVia, CreationKind, Delegation, DelegationPhase, DelegationStatus, DelegationWait,
    HarnessKind, HarnessRef, PermissionMode, Session, SessionState, WorktreeCreation,
};
use fleet_core::session_credential::display_text;
use fleet_core::{ReservationId, SessionId, Timestamp, WorktreeId};
use fleet_harness::{LaunchCancellation, ToolCallCtx};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::{CreateSession, RequestMeta};
use fleet_store::broker_delivery::{
    Generation, GenerationId, GenerationState, LaunchAdmission, Write, generation, launch_lineage,
    start_owner,
};
use fleet_store::slot_reservation::SlotReservationProof;
use fleet_store::{StoreError, WriteCmd};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::args::{DelegateArgs, IfBusy, MAX_TITLE_CHARS, parse_id, prompt_text, setting};
use super::control::CAN_RUN;
use super::error::ToolError;
use super::settle::Outcome;
use super::state::{
    Away, Caps, Job, LaunchPlan, LaunchReply, Launched, Place, ResumeAttempt, ResumeJob, Run,
    SpawnJob, State,
};
use super::{FollowupDispatch, Inner};
use crate::ctx::{AdmissionQueue, AdmissionWatch, RequestCtx};
use crate::endpoints::is_antigravity;
use crate::error::{ServiceError, ServiceResult, UnsentCause};
use crate::reach::SendGuard;
use crate::sessions::{ChildLaunch, ChildSpec, DelegateRouteChoice, ExpectedCheckout};
use crate::worktrees::ReuseRequest;

/// How long `fleet_delegate` waits for the child to start before answering
/// "starting". The launch itself carries on regardless.
const LAUNCH_WAIT: Duration = Duration::from_secs(45);
/// How long a broker request that is not a delegate's start (a message to an
/// idle peer) may wait for admission.
const ADMISSION_WAIT_MS: u64 = 10 * 60 * 1000;
/// Pause before retrying a follow-up turn that met a transient conflict, and
/// the most such retries.
const RESUME_RETRY_PAUSE: Duration = Duration::from_millis(250);
const MAX_RESUME_CONFLICTS: u32 = 20;
const RESUME_REOPEN_BUDGET: Duration = Duration::from_secs(5);
const START_STORE_BUDGET: Duration = Duration::from_secs(5);

/// A request context for work the broker does on behalf of an agent that is
/// not one of its delegates' turns (a message to an idle peer).
pub(super) fn launch_ctx(inner: &Inner) -> RequestCtx {
    RequestCtx {
        meta: RequestMeta {
            deadline_ms: Some(ADMISSION_WAIT_MS),
            ..RequestMeta::default()
        },
        cancel: inner.deps.shutdown.child_token(),
        ..RequestCtx::internal()
    }
}

/// A request context for starting a turn of delegate `child` (its session,
/// or a resume of its parked one): a start that finds the daemon at
/// `max_live_sessions` waits in the delegates' queue, as long as it takes,
/// and the run says so (status or phase `queued`, `waiting_on:
/// live_sessions`). Gives up when `cancel` fires.
pub(super) fn queued_ctx(
    inner: &Arc<Inner>,
    child: SessionId,
    first: bool,
    reply: Option<SharedReply>,
    cancel: CancellationToken,
) -> RequestCtx {
    RequestCtx {
        cancel,
        queue: Some(AdmissionQueue(Arc::new(RunWatch {
            inner: Arc::downgrade(inner),
            child,
            first,
            reply,
            attempt: None,
        }))),
        ..RequestCtx::internal()
    }
}

/// The reply of a spawn's tool call, shared by the launch and its
/// [`RunWatch`] (which answers "queued" when the child has to wait).
pub(super) type SharedReply = Arc<parking_lot::Mutex<Option<LaunchReply>>>;

/// Mirrors a delegate's wait for a live session into its run.
struct RunWatch {
    inner: Weak<Inner>,
    child: SessionId,
    /// The run had not started yet (a new delegation, or a follow-up that
    /// starts a new generation): it reads `queued` while it waits, not
    /// `running`.
    first: bool,
    reply: Option<SharedReply>,
    attempt: Option<ResumeAttempt>,
}

impl AdmissionWatch for RunWatch {
    fn queued(&self, ticket: u64) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        inner.update_scoped_run(self.child, self.attempt, |run| {
            run.live_ticket = Some(ticket);
            run.rec.phase = DelegationPhase::Queued;
            run.rec.waiting_on = Some(DelegationWait::LiveSessions);
            if self.first {
                run.rec.status = DelegationStatus::Queued;
            }
        });
        if let Some(reply) = self.reply.as_ref().and_then(|r| r.lock().take()) {
            let _ = reply.send(Ok(Launched::Queued { ticket }));
        }
    }

    fn admitted(&self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        if self.reply.is_some() {
            // A spawn: what stops its session from here on is the launch
            // failing (the intent it recorded may have expired while it
            // waited). A cancelled one keeps its reason in its `Spawning`.
            inner.note_launch_intent(self.child);
        }
        inner.update_scoped_run(self.child, self.attempt, |run| {
            run.live_ticket = None;
            run.rec.status = DelegationStatus::Running;
            run.rec.phase = DelegationPhase::Starting;
            run.rec.waiting_on = None;
        });
    }
}

fn harness_label(kind: HarnessKind) -> &'static str {
    match kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "acp",
        HarnessKind::Fake => "fake",
    }
}

/// The first line of `text`, at most `max` characters.
fn first_line(text: &str, max: usize) -> CompactString {
    text.lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .map(|line| display_text(line).chars().take(max).collect())
        .unwrap_or_default()
}

fn prompt_under_temp(path: &Path, real: &Path) -> bool {
    prompt_under_temp_in(path, real, &std::env::temp_dir())
}

fn prompt_under_temp_in(path: &Path, real: &Path, root: &Path) -> bool {
    let Ok(canonical) = root.canonicalize() else {
        return false;
    };
    #[cfg(windows)]
    let ok = crate::projects::windows_path_within_dir_allow(real, &canonical)
        && (fleet_core::win_fs::path_eq_ci(path, real)
            || fleet_core::win_fs::strip_prefix_ci(path, root)
                .is_some_and(|s| fleet_core::win_fs::path_eq_ci(&canonical.join(s), real)));
    #[cfg(not(windows))]
    let ok = real.starts_with(&canonical)
        && (path == real
            || path
                .strip_prefix(root)
                .is_ok_and(|suffix| canonical.join(suffix) == real));
    ok
}

fn prompt_in_checkout(path: &Path, real: &Path, root: &Path) -> bool {
    #[cfg(windows)]
    let ok = fleet_core::win_fs::path_eq_ci(path, real)
        && crate::projects::windows_path_within_dir_allow(real, root)
        && root
            .canonicalize()
            .is_ok_and(|c| fleet_core::win_fs::path_eq_ci(&c, root));
    #[cfg(not(windows))]
    let ok = path == real
        && real.starts_with(root)
        && root.canonicalize().is_ok_and(|canonical| canonical == root);
    ok
}

impl Inner {
    async fn read_prompt_file(
        &self,
        parent: &Session,
        path: &str,
        max: usize,
    ) -> Result<String, ToolError> {
        use fleet_core::attachment::paths::SourceLocation;

        let unreadable = || ToolError::invalid("prompt_file_unreadable");
        let path = PathBuf::from(path);
        if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
            return Err(unreadable());
        }
        let home = self.deps.paths.home.clone();
        let cwd = parent.cwd.clone();
        let owner = parent.worktree_id.or(parent.checkout);
        let index = Arc::clone(&self.worktrees);
        index
            .wait_for_reference_index()
            .await
            .map_err(|_| unreadable())?;
        tokio::task::spawn_blocking(move || {
            let location = SourceLocation::resolve(&path).ok()?;
            let checkout = index.reference_checkout(&cwd, owner, &cwd).ok()?;
            let real = location.path();
            let in_checkout = checkout.is_some_and(|r| prompt_in_checkout(&path, real, &r));
            if !in_checkout && !prompt_under_temp(&path, real) {
                return None;
            }
            let allowed = index.reference_checkout(real, owner, &cwd).ok()?;
            let file = location
                .admit_reference(&home, allowed.as_deref())
                .ok()??
                .open_regular()
                .ok()?;
            let mut text = String::new();
            file.take(max as u64 + 1).read_to_string(&mut text).ok()?;
            (text.len() <= max && !text.trim().is_empty()).then_some(text)
        })
        .await
        .ok()
        .flatten()
        .ok_or_else(unreadable)
    }

    // ---- the tool --------------------------------------------------------------

    pub(super) async fn tool_delegate(
        self: &Arc<Self>,
        caller: SessionId,
        cx: ToolCallCtx,
        args: DelegateArgs,
    ) -> Result<Value, ToolError> {
        let parent = self.caller(caller).await?;
        let lineage = if self.delivery.get().is_some() {
            let (parent_id, root) = (parent.id, parent.root);
            Some(
                self.deps
                    .store
                    .read(move |conn| launch_lineage(conn, parent_id, root))
                    .await
                    .map_err(ServiceError::from)
                    .map_err(|error| launch_error(&error))?
                    .ok_or_else(|| {
                        ToolError::new(
                            "parent_incarnation_changed",
                            "the parent is no longer available",
                        )
                    })?,
            )
        } else {
            None
        };
        // The harness processes the call came from, captured now, before any
        // await below: the mode cap uses these (see `plan`).
        let processes = self.sessions.harness_identities(caller);
        let limits = self.limits();
        let depth = parent.depth.saturating_add(1);
        let depth_cap = limits.delegation_depth_cap();
        if depth > depth_cap {
            return Err(ToolError::new(
                "depth_limit_reached",
                format!(
                    "delegation depth {depth} would exceed the limit of {depth_cap} (you are at depth {}); \
                     do this work yourself, or report back to your parent instead of delegating further",
                    parent.depth
                ),
            ));
        }
        let if_busy = args.if_busy.unwrap_or_default();
        let caps = Caps::of(&limits);
        let prompt = match (&args.prompt, &args.prompt_file) {
            (Some(text), None) => prompt_text(text, "prompt", caps.prompt)?,
            (None, Some(path)) => self.read_prompt_file(&parent, path, caps.prompt).await?,
            _ => return Err(ToolError::invalid("supply exactly one prompt source")),
        };
        let prompt_sha256 = data_encoding::HEXLOWER.encode(&Sha256::digest(prompt.as_bytes()));
        if let Some(expected) = &args.expect_prompt_sha256
            && !expected.eq_ignore_ascii_case(&prompt_sha256)
        {
            return Err(ToolError::invalid("prompt_sha256_mismatch"));
        }
        let plan = self
            .plan(&parent, &processes, &args, prompt, &prompt_sha256)
            .await?;
        // Kept with the job: its launch checks the planned mode against the
        // parent's authority again (the spawn may wait in its tree's queue).
        let authority = crate::reach::QueuedAuthority {
            floor: self
                .reach
                .session_authority_from(parent.id, &processes)
                .await
                .floor
                .unwrap_or(PermissionMode::Plan),
            processes,
            senders: vec![(parent.id, String::new())],
            followups: Vec::new(),
        };
        self.ensure_tree(parent.root).await?;
        #[cfg(test)]
        self.gates.admit.pause(parent.id).await;

        let child = SessionId::new();
        let now = Timestamp::now();
        let rec = Delegation {
            child,
            parent: parent.id,
            root: parent.root,
            depth,
            generation: 1,
            status: DelegationStatus::Queued,
            description: plan.title.clone(),
            created_at: now,
            updated_at: now,
            project: parent.project_id,
            phase: DelegationPhase::Queued,
            tool_item: cx.item,
            reason: None,
            results: Vec::new(),
            notified: true,
            waiting_on: None,
            silent: false,
        };
        let (reply, mut launched_rx) = oneshot::channel();
        let cancel = LaunchCancellation::new(self.deps.shutdown.child_token());
        let (launched, position, running, run_cap) = {
            let mut st = self.state.lock();
            // Read again under the lock: `plan` and `ensure_tree` awaited, and
            // a change made meanwhile must decide this admission
            // (`Inner::limits`).
            let limits = self.limits();
            let caps = Caps::of(&limits);
            let run_cap = limits.tree_concurrency_cap();
            let tree = st.trees.entry(parent.root).or_default();
            if tree.created >= u64::from(limits.max_tree_delegations) {
                return Err(ToolError::new(
                    "lifetime_limit_reached",
                    format!(
                        "this session tree has already created {} delegations, its lifetime maximum; \
                         no more can be started (finish the work yourself or reuse existing delegates \
                         with fleet_delegate_message)",
                        tree.created
                    ),
                ));
            }
            let busy = tree.running >= run_cap || !tree.queue.is_empty();
            if busy && if_busy == IfBusy::Reject {
                return Err(ToolError::new(
                    "capacity_exceeded",
                    format!(
                        "{} of {run_cap} delegate slots are in use and {} are queued; retry later, \
                         or omit if_busy to queue",
                        tree.running,
                        tree.queue.len()
                    ),
                )
                .retryable());
            }
            if busy && tree.queue.len() >= caps.queue {
                return Err(ToolError::new(
                    "capacity_exceeded",
                    format!(
                        "the tree's queue is full ({} delegations waiting)",
                        caps.queue
                    ),
                )
                .retryable());
            }
            if busy && !st.bytes_fit(plan.prompt.len(), caps.budget) {
                return Err(State::budget_error());
            }
            let tree = st.trees.entry(parent.root).or_default();
            tree.created += 1;
            let mut run = Run::new(rec);
            run.planned_mode = Some(plan.permission_mode);
            st.insert_run(run);
            st.push_job(
                parent.root,
                Job::Spawn(Box::new(SpawnJob {
                    child,
                    parent: parent.id,
                    lineage,
                    root: parent.root,
                    plan: plan.clone(),
                    reply: Some(reply),
                    cancel,
                    authority: Some(authority),
                })),
                false,
            );
            let launched = self.pump(&mut st, parent.root, run_cap);
            // Recorded once, waiting on its tree or not (the launch records
            // what happens next).
            st.waits_changed.retain(|id| *id != child);
            if let Some(run) = st.runs.get(&child) {
                self.persist.upsert(run.rec.clone());
            }
            self.publish_waits(&mut st);
            let position = st.queue_position(parent.root, child);
            if position.is_some() {
                launched_rx.close(); // The answer is `queued`: a notice tells a failure.
            }
            let running = st.trees.get(&parent.root).map_or(0, |t| t.running);
            (launched, position, running, run_cap)
        };
        self.repin(parent.id);
        self.launch(launched);
        #[cfg(test)]
        self.gates.delegation_answer.pause(parent.id).await;
        // After the launch: a caller cancelled at this await must not drop admitted jobs.
        self.sessions.note_delegation(parent.id, cx.turn).await;

        let mut view = json!({
            "ok": true,
            "delegate": child,
            "title": plan.title,
            "prompt_sha256": prompt_sha256,
            "prompt_bytes": plan.prompt.len(),
            "generation": 1,
            "depth": depth,
            "harness": harness_label(plan.harness.kind),
            "permission_mode": plan.permission_mode,
        });
        if plan.permission_lowered {
            view["permission_note"] = json!(
                "permission_mode was lowered because you named a different checkout that may contain \
                 someone else's work. The maximum there is `ask`. Use `new` or `reuse` for a fresh \
                 branch with the selected mode."
            );
        }
        let planned_settings = (plan.model, plan.reasoning_effort);
        let (model, reasoning_effort) = if let Some(pos) = position {
            // After a crash the next start can tell the parent only of a run that is in the store.
            let _ = tokio::time::timeout(START_STORE_BUDGET, self.persist.flush()).await;
            view["status"] = json!("queued");
            view["phase"] = json!("queued");
            view["waiting_on"] = json!(DelegationWait::TreeConcurrency.limit());
            view["queue_position"] = json!(pos);
            view["running"] = json!(running);
            view["limit"] = json!(run_cap);
            view["note"] = json!(
                "queued: the tree is at its concurrency limit. It starts automatically, in order. \
                 The model and reasoning effort are provisional. \
                 A completion notice arrives when it finishes."
            );
            planned_settings
        } else {
            match tokio::time::timeout(LAUNCH_WAIT, launched_rx).await {
                Ok(Ok(Ok(Launched::Started {
                    model,
                    reasoning_effort,
                }))) => {
                    view["status"] = json!("running");
                    view["phase"] = json!("running");
                    view["note"] = json!(
                        "started. Do not poll: a completion notice will arrive as a new message when it \
                         finishes; then call fleet_delegate_output."
                    );
                    (model, reasoning_effort)
                }
                Ok(Ok(Ok(Launched::Queued { ticket }))) => {
                    view["status"] = json!("queued");
                    view["phase"] = json!("queued");
                    view["waiting_on"] = json!(DelegationWait::LiveSessions.limit());
                    if let Some(place) = self.sessions.live_queue_position(ticket) {
                        super::read::put_place(&mut view, place);
                    }
                    view["limit"] = json!(self.limits().max_live_sessions);
                    view["note"] = json!(
                        "queued: the daemon is at its live-session limit. It starts automatically, in \
                         order, when a session frees (people's own sessions go first). The model and \
                         reasoning effort are provisional. Do not poll: a completion notice arrives \
                         when it finishes."
                    );
                    planned_settings
                }
                Ok(Ok(Err(e))) => return Err(e),
                // The task ended without answering (shutdown) or is slow.
                Ok(Err(_)) | Err(_) => {
                    view["status"] = json!("running");
                    view["phase"] = json!("starting");
                    view["note"] = json!(
                        "starting. The model and reasoning effort are provisional. Do not poll: a \
                         completion notice arrives when it finishes. Then call fleet_delegate_output."
                    );
                    planned_settings
                }
            }
        };
        if matches!(view["phase"].as_str(), Some("queued" | "starting")) {
            view["settings_provisional"] = json!(true);
        }
        if let Some(model) = model {
            view["model"] = json!(model);
        }
        if let Some(effort) = reasoning_effort {
            view["reasoning_effort"] = json!(effort);
        }
        Ok(view)
    }

    /// Loads the lifetime counter of a tree the first time it is used.
    pub(super) async fn ensure_tree(&self, root: SessionId) -> Result<(), ToolError> {
        if self.state.lock().trees.contains_key(&root) {
            return Ok(());
        }
        self.persist.flush().await;
        let created = self
            .deps
            .store
            .read(move |conn| fleet_store::delegations::count_in_tree(conn, root))
            .await?;
        self.state
            .lock()
            .trees
            .entry(root)
            .or_insert_with(|| super::state::Tree {
                created,
                ..super::state::Tree::default()
            });
        Ok(())
    }

    pub(super) async fn effort_endpoint(
        &self,
        harness: &HarnessRef,
        endpoint: Option<fleet_core::EndpointId>,
        no_endpoint: bool,
    ) -> Result<Option<fleet_core::EndpointId>, ToolError> {
        if !no_endpoint && endpoint.is_none() && is_antigravity(harness) {
            return self
                .deps
                .endpoints
                .default_for(harness)
                .await
                .map_err(ToolError::from);
        }
        Ok(endpoint)
    }

    /// Resolves what the delegate runs on and where.
    async fn plan(
        &self,
        parent: &Session,
        processes: &crate::reach::HarnessProcesses,
        args: &DelegateArgs,
        prompt: String,
        prompt_sha256: &str,
    ) -> Result<LaunchPlan, ToolError> {
        // Agent family, agent, model: inherit the parent's within a family.
        let kind: HarnessKind = args.harness.map_or(parent.harness.kind, Into::into);
        let Some(driver) = self.drivers.get(kind) else {
            let available: Vec<&str> = [
                HarnessKind::Claude,
                HarnessKind::Codex,
                HarnessKind::Acp,
                HarnessKind::Fake,
            ]
            .into_iter()
            .filter(|k| self.drivers.get(*k).is_some())
            .map(harness_label)
            .collect();
            return Err(ToolError::new(
                "route_unavailable",
                format!(
                    "the {} agent family is not available on this daemon; available: {}",
                    harness_label(kind),
                    available.join(", ")
                ),
            ));
        };
        let same_family = kind == parent.harness.kind;
        let requested_agent = args
            .agent
            .as_deref()
            .map(str::trim)
            .filter(|agent| !agent.is_empty());
        let skips_auto_preset = requested_agent.is_none()
            && same_family
            && is_antigravity(&parent.harness)
            && driver.agents().iter().any(|agent| {
                agent.id == "antigravity"
                    && agent.antigravity_preset
                        == Some(fleet_core::endpoint::AntigravityPreset::AutoRegistered)
            });
        let agent: Option<CompactString> = if skips_auto_preset {
            Some(
                driver
                    .default_agent()
                    .filter(|agent| agent != "antigravity")
                    .ok_or_else(|| {
                        ToolError::new(
                            "route_unavailable",
                            "no default ACP agent is configured; name the agent to run",
                        )
                    })?
                    .into(),
            )
        } else {
            requested_agent
                .map(CompactString::from)
                .or_else(|| same_family.then(|| parent.harness.agent.clone()).flatten())
                .or_else(|| {
                    (kind == HarnessKind::Acp)
                        .then(|| driver.default_agent())
                        .flatten()
                        .filter(|agent| agent == "antigravity")
                        .map(Into::into)
                })
        };
        let same_agent = same_family && agent == parent.harness.agent;
        let caps = driver.capabilities(agent.as_deref());
        let harness = HarnessRef { kind, agent };
        crate::endpoints::check_agent_launch(
            &self.deps.config,
            &harness,
            crate::ctx::OpenOrigin::Agent,
        )?;
        let no_endpoint =
            is_antigravity(&harness) && self.sessions.native_sign_in_in_lineage(parent).await?;
        if no_endpoint && args.endpoint.is_some() {
            return Err(ToolError::invalid(
                crate::sessions::INHERITED_NATIVE_ENDPOINT,
            ));
        }
        let endpoint = match parent.endpoint {
            Some(endpoint) if !no_endpoint && same_family && caps.endpoint_routing => {
                self.deps
                    .endpoints
                    .inherited_endpoint(endpoint, &harness)
                    .await?
            }
            _ => None,
        };
        let effort_endpoint = self
            .effort_endpoint(&harness, endpoint, no_endpoint)
            .await?;
        let inherit_model =
            same_agent && (!is_antigravity(&harness) || effort_endpoint == parent.endpoint);
        let explicit_model = setting(args.model.as_deref());
        let model_inherited = explicit_model.is_none() && inherit_model;
        let model: Option<CompactString> =
            explicit_model.or_else(|| inherit_model.then(|| parent.model.clone()).flatten());

        // Thinking effort: checked here, before any slot, session or worktree
        // is taken. An explicit level must be accepted by the agent and model
        // (the check `create_session` makes); the parent's is inherited only
        // alongside its agent and model, and quietly dropped if it no longer
        // fits (its row can hold an effort its newer model does not accept).
        let explicit_effort = setting(args.reasoning_effort.as_deref());
        let effort_inherited = explicit_effort.is_none();
        let reasoning_effort = match explicit_effort {
            Some(effort) => {
                self.sessions
                    .validate_reasoning_effort(&harness, effort_endpoint, model.as_deref(), &effort)
                    .await
                    .map_err(|e| {
                        let mut err = ToolError::from(e);
                        err.message = format!("reasoning_effort: {}", err.message);
                        err
                    })?;
                Some(effort)
            }
            None if inherit_model && model == parent.model => match parent.reasoning_effort.clone()
            {
                Some(effort)
                    if self
                        .sessions
                        .validate_reasoning_effort(
                            &harness,
                            effort_endpoint,
                            model.as_deref(),
                            &effort,
                        )
                        .await
                        .is_ok() =>
                {
                    Some(effort)
                }
                _ => None,
            },
            None => None,
        };

        // Reach includes the parent's process floor as well as its session
        // autonomy, matching what the same caller may do over a socket.
        let ceiling = self
            .reach
            .session_authority_from(parent.id, processes)
            .await
            .floor
            .unwrap_or(PermissionMode::Plan);
        let mut permission_mode = match args.permission_mode.map(PermissionMode::from) {
            Some(requested) if !requested.within(ceiling) => {
                return Err(ToolError::new(
                    "policy_blocked",
                    format!(
                        "permission_mode {requested:?} exceeds your own ({ceiling:?}); a delegate can only be given as much autonomy as you have"
                    ),
                ));
            }
            Some(requested) => {
                if !caps.permission_modes.is_empty() && !caps.permission_modes.contains(&requested)
                {
                    return Err(ToolError::new(
                        "capability_unavailable",
                        format!(
                            "that agent does not support permission_mode {requested:?}; it supports {:?}",
                            caps.permission_modes
                        ),
                    ));
                }
                requested
            }
            // Inherit: the highest mode the agent supports within the ceiling.
            None => {
                if caps.permission_modes.is_empty() || caps.permission_modes.contains(&ceiling) {
                    ceiling
                } else {
                    caps.permission_modes
                        .iter()
                        .copied()
                        .filter(|m| m.within(ceiling))
                        .max_by_key(|m| m.rank())
                        .ok_or_else(|| {
                            ToolError::new(
                                "capability_unavailable",
                                "that agent supports no permission_mode within yours",
                            )
                        })?
                }
            }
        };

        // Where it works.
        let mut elsewhere = false;
        let place = match args
            .worktree
            .as_deref()
            .map(str::trim)
            .filter(|w| !w.is_empty())
            .unwrap_or("inherit")
        {
            "inherit" if let Some(id) = parent.worktree_id => Place::Worktree(id),
            "inherit" | "none" => Place::Cwd(parent.cwd.clone(), self.parent_co(parent).await),
            "new" => {
                if parent.project_id.is_none() {
                    return Err(ToolError::invalid(
                        "worktree `new` needs your session to belong to a project; use `inherit` or `none`",
                    ));
                }
                Place::NewWorktree(parent.worktree_id)
            }
            "reuse" => {
                crate::worktrees::check_reuse_supported()?;
                if parent.project_id.is_none() {
                    return Err(ToolError::invalid(
                        "worktree `reuse` needs your session to belong to a project; use `inherit` or `none`",
                    ));
                }
                // Like `new`, reuse gives the delegate its own fresh branch;
                // the recycled checkout is not another live task's worktree.
                Place::ReuseWorktree(parent.worktree_id)
            }
            other => {
                let id: WorktreeId = parse_id(other, "worktree")?;
                let worktree = self.worktrees.get(id).await.map_err(|error| {
                    if error.code == ErrorCode::NotFound {
                        ToolError::not_found(format!("no worktree {id}"))
                    } else {
                        ToolError::read_unavailable("the worktree")
                    }
                })?;
                if Some(worktree.project_id) != parent.project_id {
                    return Err(ToolError::new(
                        "policy_blocked",
                        "that worktree belongs to a different project than yours",
                    ));
                }
                if Some(id) != parent.worktree_id {
                    // Somebody else's checkout: never one the user attached
                    // from their own repository (it holds their work), and
                    // never with more autonomy than a prompt for every action.
                    if worktree.origin.is_attached() {
                        return Err(ToolError::new(
                            "policy_blocked",
                            "that worktree is a checkout the user attached from their own repository; \
                             delegates can only work in your own worktree, in a new one (`new`), or in \
                             a worktree fleet created",
                        ));
                    }
                    elsewhere = true;
                }
                Place::Worktree(id)
            }
        };
        // Autonomy inside a checkout the parent is not working in is capped
        // at `ask`: auto-approved edits there would land in work the parent
        // never saw. `new` and `reuse` both provide a fresh task branch.
        let mut permission_lowered = false;
        if elsewhere && permission_mode.rank() > PermissionMode::Ask.rank() {
            permission_mode = if caps.permission_modes.is_empty()
                || caps.permission_modes.contains(&PermissionMode::Ask)
            {
                PermissionMode::Ask
            } else {
                caps.permission_modes
                    .iter()
                    .copied()
                    .filter(|m| m.within(PermissionMode::Ask))
                    .max_by_key(|m| m.rank())
                    .ok_or_else(|| {
                        ToolError::new(
                            "capability_unavailable",
                            "that agent supports neither `ask` nor `plan`. Naming a different existing \
                             worktree requires one of those modes. Use `new` or `reuse` for a fresh branch.",
                        )
                    })?
            };
            permission_lowered = true;
        }

        let title = args
            .description
            .as_deref()
            .map(|d| first_line(d, MAX_TITLE_CHARS))
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| {
                if args.prompt_file.is_some() {
                    compact_str::format_compact!("prompt file {prompt_sha256:.12}")
                } else {
                    first_line(&prompt, MAX_TITLE_CHARS)
                }
            });
        Ok(LaunchPlan {
            settings_revision: 0,
            harness,
            route_choice: DelegateRouteChoice {
                endpoint_requested: args.endpoint.is_some(),
                proxy_model_inherited: effort_endpoint.is_some()
                    && model_inherited
                    && model.is_some(),
                proxy_effort_inherited: effort_endpoint.is_some()
                    && effort_inherited
                    && reasoning_effort.is_some(),
            },
            model,
            reasoning_effort,
            permission_mode,
            place,
            project: parent.project_id,
            endpoint,
            no_endpoint,
            base_ref: args
                .base_ref
                .as_deref()
                .map(str::trim)
                .filter(|b| !b.is_empty())
                .map(CompactString::from),
            title,
            prompt,
            file_prompt: args.prompt_file.is_some(),
            permission_lowered,
        })
    }

    // ---- launching -------------------------------------------------------------

    fn reserved_start_guard(
        self: &Arc<Self>,
        child: SessionId,
        reservation: SlotReservationProof,
        authority: Option<SendGuard>,
        materialized: bool,
    ) -> Option<SendGuard> {
        if self.delivery.get().is_none() {
            return authority;
        }
        let owner = Arc::downgrade(self);
        Some(Arc::new(move || {
            let owner = owner.clone();
            let reservation = reservation.clone();
            let authority = authority.clone();
            Box::pin(async move {
                if let Some(authority) = authority {
                    authority().await?;
                }
                let inner = owner
                    .upgrade()
                    .ok_or_else(|| ServiceError::unavailable("the delegation broker is closing"))?;
                inner
                    .commit_reserved_start(child, reservation, materialized)
                    .await
            })
        }))
    }

    async fn commit_reserved_start(
        &self,
        child: SessionId,
        reservation: SlotReservationProof,
        materialized: bool,
    ) -> ServiceResult<()> {
        let revoked = || ServiceError::conflict("the delegation slot is no longer reserved");
        let granted = reservation.live_id_for(child).ok_or_else(revoked)?;
        let record = self
            .state
            .lock()
            .runs
            .get(&child)
            .filter(|run| {
                run.reservation
                    .as_ref()
                    .is_some_and(|slot| slot.id() == granted)
                    && run.rec.status == DelegationStatus::Running
            })
            .map(|run| run.rec.clone())
            .ok_or_else(revoked)?;
        let key = GenerationId::from(&record);
        if let Some(start) = self.read_generation_start(key).await? {
            if start.state != GenerationState::Active
                || start.reservation.is_none()
                || (materialized && start.reservation != Some(granted))
            {
                return Err(ServiceError::conflict(
                    "the delegation generation is no longer active",
                ));
            }
        } else if materialized {
            return Err(revoked());
        } else {
            let life = self.sessions.writer_life(child);
            if life.is_none() && self.sessions.is_live(child) {
                return Err(ServiceError::conflict("actor_life_missing").not_sent());
            }
            return self.commit_owned_start(record, reservation, life).await;
        }
        if reservation.live_id_for(child) != Some(granted) {
            return Err(revoked());
        }
        Ok(())
    }

    async fn commit_owned_start(
        &self,
        record: Delegation,
        reservation: SlotReservationProof,
        life: Option<(i64, i64)>,
    ) -> ServiceResult<()> {
        let key = GenerationId::from(&record);
        let root = record.root;
        let reservation_id = reservation
            .live_id_for(key.child)
            .ok_or_else(|| ServiceError::conflict("reservation_stale").not_sent())?;
        let Some(expected) = self
            .deps
            .store
            .read(move |conn| start_owner(conn, key, root, life))
            .await?
        else {
            return Err(ServiceError::conflict("reservation_stale").not_sent());
        };
        let command = Write::StartOwned {
            operation: Uuid::now_v7(),
            record,
            reservation,
            reservation_id,
            expected,
        };
        match self
            .deps
            .store
            .write(WriteCmd::BrokerDelivery(Box::new(command)))
            .await
        {
            Ok(_) => Ok(()),
            Err(StoreError::Refused(reason)) => Err(ServiceError::conflict(reason).not_sent()),
            Err(error) => Err(error.into()),
        }
    }

    async fn read_generation_start(&self, key: GenerationId) -> ServiceResult<Option<Generation>> {
        tokio::time::timeout(
            START_STORE_BUDGET,
            self.deps.store.read(move |conn| generation(conn, key)),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(|| ServiceError::unavailable("the delegation start could not be read"))
    }

    /// Creates the child session of an admitted spawn.
    pub(super) async fn run_spawn(
        self: Arc<Self>,
        job: SpawnJob,
        reservation: SlotReservationProof,
    ) {
        let (root, child) = (job.root, job.child);
        #[cfg(test)]
        let parent = job.parent;
        let started = self.run_spawn_inner(job, reservation).await;
        #[cfg(test)]
        self.gates.launched.pause(parent).await;
        // A stop cancels a spawn only while it is registered here (under the
        // lock), so one that came after the launch's own check is seen now.
        let late = {
            let mut st = self.state.lock();
            st.trees
                .get_mut(&root)
                .and_then(|t| t.spawning.remove(&child))
                .filter(|s| started && s.cancel.is_cancelled() && !self.closing())
        };
        if let Some(spawning) = late {
            let (reason, silent) = spawning.reason();
            self.stop_cancelled_spawn(child, spawning.parent, reason, silent, spawning.tree)
                .await;
        }
    }

    /// Stops the session of a spawn that a stop cancelled while it was being
    /// started, for the reason (and with the scope) the stop recorded.
    async fn stop_cancelled_spawn(
        self: &Arc<Self>,
        child: SessionId,
        parent: SessionId,
        reason: CompactString,
        silent: bool,
        tree: bool,
    ) {
        self.state.lock().note_intent(child, &reason, silent);
        let scope = if tree {
            fleet_protocol::request::StopScope::Tree
        } else {
            fleet_protocol::request::StopScope::Session
        };
        if let Err(e) = self.sessions.stop_scoped(child, scope).await {
            tracing::warn!(session = %child, error = %e, "stopping a delegate cancelled while it started failed");
            let line = format!(
                "The request to stop delegate {child} did not succeed: {}. {CAN_RUN}",
                e.message
            );
            self.told(parent, line, false);
        }
    }

    /// Records that what stops `child`'s session from now on is its launch
    /// failing (silent), unless its spawn was cancelled, whose reason its
    /// `Spawning` keeps. One lock for the check and the update.
    fn note_launch_intent(&self, child: SessionId) {
        let mut st = self.state.lock();
        let cancelled = st
            .runs
            .get(&child)
            .map(|r| r.rec.root)
            .and_then(|root| st.trees.get(&root))
            .and_then(|t| t.spawning.get(&child))
            .is_some_and(|s| s.cancel.is_cancelled());
        if !cancelled {
            st.note_intent(child, "launch_failed", true);
        }
    }

    /// Whether `child`'s spawn was cancelled (by a stop, not the daemon
    /// closing), with the reason and scope its `Spawning` records; read
    /// under one lock.
    fn spawn_cancel(
        &self,
        root: SessionId,
        child: SessionId,
        cancel: &LaunchCancellation,
    ) -> Option<(CompactString, bool, bool)> {
        let st = self.state.lock();
        if !cancel.is_cancelled() || self.closing() {
            return None;
        }
        let (reason, silent, tree) = st
            .trees
            .get(&root)
            .and_then(|t| t.spawning.get(&child))
            .map_or(("ancestor_stopped".into(), true, false), |s| {
                let (reason, silent) = s.reason();
                (reason, silent, s.tree)
            });
        Some((reason, silent, tree))
    }

    /// A refused first prompt never ran. Reserve its failure settlement before
    /// the session manager stops the idle child, whose end hook would otherwise
    /// race the launch task and settle it as merely stopped (silently).
    fn spawn_guard(
        self: &Arc<Self>,
        parent: SessionId,
        child: SessionId,
        authority: crate::reach::QueuedAuthority,
    ) -> crate::reach::SendGuard {
        let check = self.queued_guard(parent, child, authority);
        let inner = Arc::clone(self);
        Arc::new(move || {
            let check = Arc::clone(&check);
            let inner = Arc::clone(&inner);
            Box::pin(async move {
                let result = check().await;
                if result.is_err()
                    && let Some(run) = inner.state.lock().runs.get_mut(&child)
                {
                    run.settling = true;
                }
                result
            })
        })
    }

    /// Whether `parent` may still start a delegate at the planned mode: its
    /// authority recomputed now from the processes captured when it asked,
    /// never above what it had then.
    pub(super) async fn spawn_reach(
        &self,
        parent: SessionId,
        mode: PermissionMode,
        authority: &crate::reach::QueuedAuthority,
    ) -> Result<(), ToolError> {
        let checked = self.reach.queued_sender_floor(parent, authority).await;
        if mode.within(checked.unwrap_or(PermissionMode::Plan)) {
            return Ok(());
        }
        tracing::warn!(
            target: "fleet::audit",
            parent = %parent,
            planned = ?mode,
            ?checked,
            "refused queued delegate launch outside its parent's reach"
        );
        let why = checked.map_or_else(
            || "but Fleet could not check the parent or its process, so it was not started; start it again".to_owned(),
            |floor| format!("more than you have now ({floor:?}), so it was not started; ask the person, or start one at your own level"),
        );
        let mut error = ToolError::new(
            "policy_blocked",
            format!("the delegate was to start with permission_mode {mode:?}, {why}"),
        );
        error.retryable = checked.is_none();
        Err(error)
    }

    fn abandon_spawn(
        self: &Arc<Self>,
        child: SessionId,
        reply: Option<LaunchReply>,
        reason: CompactString,
        silent: bool,
    ) {
        let message = if reason == "stopped_by_parent" {
            "the delegation was stopped before it started"
        } else {
            "the delegation was cancelled: a session above you is being stopped"
        };
        self.settle_and_follow(
            child,
            Outcome::new(DelegationStatus::Stopped, Some(reason)).silent(silent),
        );
        self.tell_held(child);
        if let Some(reply) = reply {
            let _ = reply.send(Err(ToolError::conflict(message)));
        }
    }

    /// Launches the spawn; whether its session came up (and was not found
    /// cancelled when it did).
    async fn run_spawn_inner(
        self: &Arc<Self>,
        job: SpawnJob,
        reservation: SlotReservationProof,
    ) -> bool {
        let SpawnJob {
            child,
            parent,
            lineage,
            root,
            plan,
            reply,
            cancel,
            authority,
        } = job;
        // A stop between the admission from the queue and now.
        if let Some((reason, silent, _)) = self.spawn_cancel(root, child, &cancel) {
            self.abandon_spawn(child, reply, reason, silent);
            return false;
        }
        self.update_run(child, |rec| {
            rec.status = DelegationStatus::Running;
            rec.phase = DelegationPhase::Starting;
        });
        // A child whose task cannot start is stopped by the session manager;
        // that stop is the launch failing, not news for the parent.
        self.note_launch_intent(child);
        // Waiting for a live session takes as long as it takes (the run says
        // `queued` meanwhile, and the tool call is answered so); a tree stop
        // or the parent's stop cancels it, and the session manager refuses to
        // create a child under a parent that was stopped while it waited.
        let reply: SharedReply = Arc::new(parking_lot::Mutex::new(reply));
        let followups = authority.as_ref().map_or_else(Arc::default, |authority| {
            Arc::from(authority.followups.as_slice())
        });
        // Checked again at launch: a spawn can wait in its tree's queue while
        // its parent is narrowed. A refusal fails the launch, like any other.
        let refused = match &authority {
            Some(authority) => self
                .spawn_reach(parent, plan.permission_mode, authority)
                .await
                .err(),
            None => None,
        };
        let mut launch_grant = None;
        let launched = if let Some(error) = refused {
            Err(error)
        } else {
            let launch_guard: Option<SendGuard> = authority.clone().map(|authority| {
                let inner = Arc::clone(self);
                let mode = plan.permission_mode;
                Arc::new(move || {
                    let (inner, authority) = (Arc::clone(&inner), authority.clone());
                    Box::pin(async move {
                        inner
                            .spawn_reach(parent, mode, &authority)
                            .await
                            .map_err(|error| {
                                ServiceError::new(ErrorCode::Unauthorized, error.message).not_sent()
                            })
                    }) as futures::future::BoxFuture<'static, ServiceResult<()>>
                }) as SendGuard
            });
            let authority = authority.map(|auth| self.spawn_guard(parent, child, auth));
            let guard =
                self.reserved_start_guard(child, reservation.clone(), authority, lineage.is_some());
            let admission = lineage
                .map(|lineage| {
                    self.state
                        .lock()
                        .runs
                        .get(&child)
                        .map(|run| {
                            Box::new(LaunchAdmission {
                                operation: Uuid::now_v7(),
                                record: run.rec.clone(),
                                reservation,
                                lineage,
                                followups: Arc::clone(&followups),
                            })
                        })
                        .ok_or_else(|| {
                            ToolError::conflict("the delegation slot is no longer reserved")
                        })
                })
                .transpose();
            match admission {
                Ok(admission) => {
                    launch_grant = admission.as_ref().and_then(|admission| {
                        admission
                            .reservation
                            .live_id_for(child)
                            .map(|id| (admission.operation, id))
                    });
                    self.launch_child(
                        child,
                        parent,
                        &plan,
                        &cancel,
                        Arc::clone(&reply),
                        ChildLaunch {
                            guard,
                            launch_guard,
                            route_choice: plan.route_choice,
                            cancel: Some(cancel.clone()),
                            admission,
                        },
                    )
                    .await
                }
                Err(error) => Err(error),
            }
        };
        let reply = reply.lock().take();
        let cancelled = self.spawn_cancel(root, child, &cancel);
        if let (Err(error), Some((operation, reservation))) = (&launched, launch_grant) {
            let reason = cancelled.as_ref().map_or_else(
                || super::settle::reason_text(&format!("{}: {}", error.code, error.message)),
                |(reason, _, _)| reason.clone(),
            );
            let tell = reply.as_ref().is_none_or(oneshot::Sender::is_closed)
                && cancelled.as_ref().is_none_or(|(_, silent, _)| !silent);
            if self
                .reconcile_rowless_launch(
                    operation,
                    child,
                    reservation,
                    (cancelled.is_none(), tell.then_some(parent)),
                    &reason,
                )
                .await
            {
                if cancelled.is_some() {
                    self.tell_held(child);
                } else {
                    self.fail_unsent(child, &followups);
                }
                let told = reply.is_some_and(|reply| reply.send(Err(error.clone())).is_ok());
                if !told && cancelled.as_ref().is_none_or(|(_, silent, _)| !silent) {
                    let status = if cancelled.is_some() {
                        DelegationStatus::Stopped
                    } else {
                        DelegationStatus::Failed
                    };
                    Box::pin(self.tell_not_started(parent, child, status, &reason)).await;
                }
                return false;
            }
        }
        if launched.is_ok() && cancelled.is_none() {
            let mut st = self.state.lock();
            if st
                .intents
                .get(&child)
                .is_some_and(|intent| intent.reason == "launch_failed")
            {
                st.intents.remove(&child);
            }
        }
        match (launched, cancelled) {
            (Ok(_), Some((reason, silent, tree))) => {
                // The session came up while a stop was cancelling it (a tree
                // stop's walk may have missed it, or the parent stopped it
                // while it started): end it like the others, for the reason
                // the stop recorded.
                self.stop_cancelled_spawn(child, parent, reason, silent, tree)
                    .await;
                if let Some(reply) = reply {
                    let _ = reply.send(Err(ToolError::conflict(format!(
                        "a stop of delegate {child} was requested while it started. {CAN_RUN}"
                    ))));
                }
                return false;
            }
            (
                Ok(Session {
                    model,
                    reasoning_effort,
                    ..
                }),
                None,
            ) => {
                // The turn may already have ended (and been settled).
                self.update_run(child, |rec| {
                    if rec.phase == DelegationPhase::Starting {
                        rec.phase = DelegationPhase::Running;
                    }
                });
                self.sessions.link_child(parent, child).await;
                if let Some(reply) = reply {
                    let _ = reply.send(Ok(Launched::Started {
                        model,
                        reasoning_effort,
                    }));
                }
                return true;
            }
            (Err(_), Some((reason, silent, _))) => {
                self.abandon_spawn(child, reply, reason, silent);
            }
            // The daemon is shutting down (it closed the queue this spawn
            // waited in, say): left as it is recorded, `queued` or
            // `running`, the next start settles it `daemon_restarted` like
            // work in a tree's queue.
            (Err(error), None) if self.closing() => {
                if let Some(reply) = reply {
                    let _ = reply.send(Err(error));
                }
            }
            (Err(error), None) => {
                // A tool call still waiting is told directly; otherwise the
                // parent hears of the failure like of any other end.
                let waiting = reply.as_ref().is_some_and(|r| !r.is_closed())
                    && error.unsent_cause != Some(UnsentCause::OpenFailed);
                let reason = CompactString::from(format!("{}: {}", error.code, error.message));
                self.settle_and_follow(
                    child,
                    Outcome::new(
                        DelegationStatus::Failed,
                        Some(super::settle::reason_text(&reason)),
                    )
                    .silent(waiting),
                );
                self.fail_unsent(child, &followups);
                if let Some(reply) = reply {
                    let _ = reply.send(Err(error));
                }
            }
        }
        false
    }

    async fn reconcile_rowless_launch(
        self: &Arc<Self>,
        operation: Uuid,
        child: SessionId,
        reservation: ReservationId,
        (failed, tell): (bool, Option<SessionId>),
        reason: &str,
    ) -> bool {
        while !self.closing() {
            let write = self.deps.store.write(WriteCmd::BrokerDelivery(Box::new(
                Write::FinishRowlessLaunch {
                    operation,
                    reservation,
                    failed,
                    reason: reason.to_owned(),
                },
            )));
            match tokio::time::timeout(START_STORE_BUDGET, write).await {
                Ok(Ok(_)) => {
                    // Before the child leaves the count: its parent then goes on.
                    if let Some(parent) = tell {
                        let line = super::settle::not_started_line(child, failed, reason);
                        self.told(parent, line, false);
                    }
                    self.finish_rowless_launch(child, reservation);
                    return true;
                }
                Ok(Err(StoreError::Refused(reason)))
                    if matches!(
                        reason.as_str(),
                        "launch_already_materialized" | "launch_grant_not_issued"
                    ) =>
                {
                    return false;
                }
                Ok(Err(error)) => {
                    tracing::warn!(session = %child, %error, "reconciling a rowless launch grant");
                }
                Err(_) => {
                    tracing::warn!(session = %child, "rowless launch grant reconciliation timed out");
                }
            }
            tokio::select! {
                () = self.deps.shutdown.cancelled() => break,
                () = tokio::time::sleep(RESUME_RETRY_PAUSE) => {}
            }
        }
        true
    }

    /// The fleet-owned checkout the parent's cwd is in, which is what a cwd
    /// child's hold will find: the one it was admitted under when started by
    /// directory, else the owned one at that path now. Never an attached
    /// worktree (a cwd hold only covers checkouts fleet owns), so a parent
    /// in the user's own checkout expects none.
    async fn parent_co(&self, p: &fleet_core::model::Session) -> Option<WorktreeId> {
        match p.checkout {
            Some(id) => Some(id),
            None => self.worktrees.checkout_at(&p.cwd).await,
        }
    }

    async fn launch_child(
        self: &Arc<Self>,
        child: SessionId,
        parent: SessionId,
        plan: &LaunchPlan,
        cancel: &LaunchCancellation,
        reply: SharedReply,
        launch: ChildLaunch,
    ) -> Result<Session, ToolError> {
        if let Some(admission) = &launch.admission {
            self.deps
                .store
                .write(WriteCmd::BrokerDelivery(Box::new(Write::IssueLaunch(
                    admission.clone(),
                ))))
                .await
                .map_err(ServiceError::from)
                .map_err(|error| launch_error(&error))?;
            #[cfg(test)]
            self.gates.launch_granted.pause_with(parent, child).await;
            if cancel.is_cancelled() {
                return Err(ToolError::conflict(
                    "the delegation was stopped before it started",
                ));
            }
        }
        let ctx = queued_ctx(self, child, true, Some(reply), cancel.token().clone());
        let (worktree, cwd) = match &plan.place {
            Place::Worktree(w) => (Some(*w), None),
            Place::Cwd(path, _) => (None, Some(path.clone())),
            Place::NewWorktree(from) => {
                let project = plan.project.ok_or_else(|| {
                    ToolError::new("launch_failed", "the parent is not in a project")
                })?;
                let created = self
                    .worktrees
                    .create_with_origin(
                        &ctx,
                        WorktreeCreation {
                            via: CreatedVia::Delegate,
                            kind: CreationKind::Create,
                            client: None,
                            session: Some(parent),
                            worktree: *from,
                            agent: false,
                            reused_from: None,
                            reused_branch: None,
                        },
                        project,
                        None,
                        plan.base_ref.clone(),
                        None,
                    )
                    .await
                    .map_err(|e| launch_error(&e))?;
                (Some(created.worktree.id), None)
            }
            Place::ReuseWorktree(from) => {
                let project = plan.project.ok_or_else(|| {
                    ToolError::new("launch_failed", "the parent is not in a project")
                })?;
                let reused = self
                    .worktrees
                    .reuse(
                        &ctx,
                        WorktreeCreation {
                            via: CreatedVia::Delegate,
                            kind: CreationKind::Reuse,
                            client: None,
                            session: Some(parent),
                            worktree: *from,
                            reused_from: None,
                            reused_branch: None,
                            agent: false,
                        },
                        ReuseRequest {
                            project,
                            worktree: None,
                            base_ref: plan.base_ref.clone(),
                            branch: None,
                            label: None,
                            create_if_none: true,
                            force: false,
                        },
                    )
                    .await
                    .map_err(|e| launch_error(&e))?;
                (Some(reused.worktree.id), None)
            }
        };
        let mut input = TurnInput::text(plan.prompt.clone())
            .from_origin(fleet_core::handoff::InputOrigin::Requester);
        if plan.file_prompt {
            input.meta.prepend_file_prompt();
        }
        let req = CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            mcp_servers: None,
            harness: plan.harness.clone(),
            worktree,
            cwd,
            model: plan.model.clone(),
            reasoning_effort: plan.reasoning_effort.clone(),
            speed: None,
            permission_mode: Some(plan.permission_mode),
            endpoint: plan.endpoint,
            title: Some(plan.title.clone()),
            no_endpoint: plan.no_endpoint,
            // Resolve the project's extension approvals in create_inner after
            // admission, never from the queued plan or the parent's selection.
            plugins: None,
            disabled_skills: Vec::new(),
            // The delegate's task: its requester's words (a handoff replays
            // them as `Requester:`).
            initial_prompt: Some(input),
        };
        self.sessions
            .create_child_with_guard(
                &ctx,
                parent,
                req,
                ChildSpec {
                    id: Some(child),
                    project: plan.project,
                    expect_checkout: match &plan.place {
                        Place::Cwd(_, checkout) => Some(ExpectedCheckout(*checkout)),
                        _ => None,
                    },
                },
                launch,
            )
            .await
            .map_err(|e| launch_error(&e))
    }

    /// Starts a queued follow-up turn on an existing delegate.
    ///
    /// A conflict means that the session is busy with another turn (the
    /// follow-up is then held for the end of that turn) or is momentarily
    /// opening (retried). It fails the delegate only if the tries are over, or
    /// if the start of a new run is stored and cannot wait for the turn.
    pub(super) async fn run_resume(
        self: Arc<Self>,
        job: ResumeJob,
        reservation: SlotReservationProof,
    ) {
        let ResumeJob {
            retry,
            child,
            mut from,
            mut text,
            mut authority,
            restart,
        } = job;
        let mail = authority.is_none() && text == super::notice::OPEN_TASK;
        // A follow-up that starts a new generation reads `queued` while it
        // waits for a live session; one that continues a run reads `running`.
        let (first, attempt) = {
            let mut st = self.state.lock();
            let Some(run) = st.runs.get_mut(&child) else {
                return;
            };
            let Some(attempt) = reservation
                .live_id_for(child)
                .and_then(|id| ResumeAttempt::new(run, id))
            else {
                return;
            };
            let first = run.rec.status == DelegationStatus::Queued;
            let sender = authority.clone().map(|auth| (from, auth));
            run.retry_sender = sender.or_else(|| run.retry_sender.take().filter(|_| mail));
            run.mail_slot = mail.then_some(attempt.reservation);
            run.rec.status = DelegationStatus::Running;
            run.rec.phase = DelegationPhase::Starting;
            self.publish_run_update(&mut st, child);
            (first, attempt)
        };
        let undo =
            |st: &mut State| self.launch(self.undo_wake_locked(st, child, attempt.reservation));
        let mut conflicts = 0;
        let mut retry_deadline = None;
        // An open during the worktree load is refused: it would fail the delegation.
        let _ = self.worktrees.wait_ready().await;
        let sent = loop {
            if !self.can_send_resume(attempt) {
                return;
            }
            #[cfg(test)]
            {
                self.gates.resume_sending.pause(child).await;
                if !self.can_send_resume(attempt) {
                    return;
                }
            }
            if retry_deadline.is_some_and(|deadline| self.resume_retry_expired(attempt, deadline)) {
                return;
            }
            let ctx = RequestCtx {
                cancel: retry.as_ref().map_or_else(
                    || self.deps.shutdown.child_token(),
                    |retry| retry.cancel.clone(),
                ),
                queue: Some(AdmissionQueue(Arc::new(RunWatch {
                    inner: Arc::downgrade(&self),
                    child,
                    first,
                    reply: None,
                    attempt: Some(attempt),
                }))),
                ..RequestCtx::internal()
            };
            let authority_guard = match &restart {
                Some(restart) => restart.guard.clone(),
                None => authority
                    .clone()
                    .map(|auth| self.queued_guard(from, child, auth)),
            };
            let guard =
                self.reserved_start_guard(child, reservation.clone(), authority_guard, false);
            let owner = Arc::downgrade(&self);
            let capacity = retry
                .as_ref()
                .and_then(|wait| wait.capacity.clone())
                .map(Arc::new);
            let dispatch_fence = Some(Arc::new(FollowupDispatch {
                capacity: capacity.clone(),
                retry_cancel: retry.as_ref().map(|retry| retry.cancel.clone()),
                owner: owner.clone(),
                attempt,
                deadline: retry_deadline,
                followups: authority.as_ref().map_or_else(Arc::default, |authority| {
                    Arc::from(authority.followups.as_slice())
                }),
            }));
            let guard: SendGuard = Arc::new(move || {
                let owner = owner.clone();
                let guard = guard.clone();
                let capacity = capacity.clone();
                Box::pin(async move {
                    let inner = owner.upgrade().ok_or_else(|| {
                        ServiceError::unavailable("the delegation broker is closing")
                    })?;
                    inner.check_resume_owner(attempt)?;
                    if let Some(guard) = guard {
                        guard().await?;
                    }
                    if let Some(expected) = capacity {
                        let row = inner.sessions.get(child).await?;
                        let Some((digest, resolved)) = inner.sessions.retry_route(&row).await
                        else {
                            return Err(ServiceError::conflict("capacity retry route unknown"));
                        };
                        let modes = inner.sessions.autonomy(child, row.permission_mode);
                        if row.harness != expected.harness
                            || row.endpoint != expected.endpoint
                            || !expected.matches_mode(modes.floor, modes.ceiling)
                            || digest != expected.route_digest
                            || resolved != expected.resolved
                            || row.native_sign_in != expected.native_sign_in
                            || row.model != expected.model
                            || row.reasoning_effort != expected.effort
                            || row.speed != expected.speed
                        {
                            return Err(ServiceError::conflict("capacity retry settings changed"));
                        }
                    }
                    if mail && !inner.mail_may_start(child) {
                        return Err(ServiceError::conflict("the message waits").not_sent());
                    }
                    inner.check_resume_owner(attempt)
                })
            });
            let source = retry.as_ref().map(super::state::Continuation::Retry);
            let continuation = match self.claim_continuation(attempt, source).await {
                Ok(claim) => claim,
                Err(error) if error.not_sent => {
                    if let Some(retry) = &retry {
                        retry.cancel.cancel();
                    } else if !mail {
                        // The agent runs a turn of its own, or this slot had a claim before.
                        tokio::time::sleep(RESUME_RETRY_PAUSE).await;
                        let mut st = self.state.lock();
                        let Some(run) = st.runs.get_mut(&child).filter(|run| {
                            attempt.owns(run)
                                && error.message == "receiver_busy"
                                && run.refused_claims < MAX_RESUME_CONFLICTS
                        }) else {
                            break Err(error);
                        };
                        run.refused_claims += 1;
                        st.hold_accepted(child, from, &text, authority);
                    }
                    undo(&mut self.state.lock());
                    return;
                }
                Err(error) => {
                    tracing::warn!(session = %child, %error, "follow-up continuation charge is unresolved");
                    return;
                }
            };
            #[cfg(test)]
            if continuation.is_some() {
                self.gates.followup_wake_claimed.pause(child).await;
            }
            let sent = if let Some(restart) = &restart {
                self.sessions
                    .continue_interrupted_from(
                        (&ctx, restart.origin),
                        child,
                        restart.at,
                        Some(guard),
                        dispatch_fence,
                    )
                    .await
                    .map(|_| ())
            } else {
                self.sessions
                    .send_turn_with_dispatch_fence(
                        &ctx,
                        child,
                        TurnInput::text(text.clone())
                            .from_origin(fleet_core::handoff::InputOrigin::Requester)
                            .with_source(fleet_core::source::SentSource::of(if mail {
                                fleet_core::source::MessageSource::Agent { from: Some(from) }
                            } else {
                                fleet_core::source::MessageSource::Parent { from: Some(from) }
                            })),
                        Provenance::Agent { from },
                        Some(guard),
                        dispatch_fence,
                        false,
                        None,
                    )
                    .await
                    .map(|_| ())
            };
            let Err(e) = sent else { break Ok(()) };
            let retry_wait = retry.is_some()
                || continuation.as_ref().is_some_and(|wake| {
                    wake.waiting.wait.get_version() == Some(uuid::Version::Custom)
                });
            if retry_wait && !e.not_sent {
                return;
            }
            if let Some(claim) = continuation.as_ref()
                && let Err(error) = self.restore_continuation(claim, None).await
            {
                tracing::warn!(session = %child, %error, "could not restore the exact follow-up wait");
                return;
            }
            // A message that did not start its turn waits. It never ends the run.
            if retry_wait || mail {
                if let Some(retry) = &retry {
                    retry.cancel.cancel();
                }
                undo(&mut self.state.lock());
                return;
            }
            if restart.is_none() && e.acp_admission_deferred {
                self.update_scoped_run(child, Some(attempt), |run| {
                    run.live_ticket = None;
                    run.rec.status = DelegationStatus::Running;
                    run.rec.phase = DelegationPhase::Starting;
                    run.rec.waiting_on = None;
                });
                retry_deadline = None;
                continue;
            }
            if e.not_sent && e.code == ErrorCode::Conflict && restart.is_none() {
                let mut st = self.state.lock();
                if st.uncharged_turns.contains_key(&child)
                    && let Some(run) = st.runs.get_mut(&child).filter(|run| attempt.can_send(run))
                {
                    let root = run.rec.root;
                    run.rec.status = DelegationStatus::Queued;
                    run.rec.phase = DelegationPhase::Queued;
                    st.release_slot(child);
                    st.enqueue_resume(root, child, from, text, true, authority);
                    let launched = self.pump(&mut st, root, self.limits().tree_concurrency_cap());
                    self.publish_run_update(&mut st, child);
                    self.publish_waits(&mut st);
                    drop(st);
                    self.launch(launched);
                    return;
                }
            }
            if restart.is_some() || e.code != ErrorCode::Conflict {
                break Err(e);
            }
            let deadline = *retry_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + RESUME_REOPEN_BUDGET);
            match self
                .resume_conflict(
                    attempt,
                    from,
                    &text,
                    authority.clone(),
                    deadline,
                    e.not_sent,
                )
                .await
            {
                Conflict::Done => return,
                Conflict::Ended {
                    life,
                    reopen_revision,
                    outcome,
                } => {
                    let (retry, verdict) = oneshot::channel();
                    let _ = self.events.send(super::HookEvent::RunEnded {
                        attempt,
                        life,
                        reopen_revision,
                        outcome,
                        retry,
                    });
                    if verdict.await.is_err() {
                        return;
                    }
                }
                Conflict::Retry(again) => {
                    if again.is_none() && conflicts >= MAX_RESUME_CONFLICTS {
                        break Err(e);
                    }
                    // The held text may have grown by messages that arrived
                    // meanwhile: send it all.
                    if let Some(held) = again {
                        (from, text, authority) = *held;
                        #[cfg(test)]
                        self.gates.resume_taken.pause(child).await;
                    }
                    conflicts += 1;
                    if !self.pause_resume_retry(deadline, RESUME_RETRY_PAUSE).await {
                        return;
                    }
                    continue;
                }
                Conflict::Reopening => {}
                Conflict::Fail(words) => break Err(words.map_or(e, ServiceError::conflict)),
            }
            if !self.wait_resume_reopen(attempt, deadline).await {
                return;
            }
        };
        let sent = sent.map_err(|e| if restart.is_some() { e.for_resume() } else { e });
        if let Some(restart) = restart {
            if let Err(error) = &sent
                && error.message != crate::sessions::USAGE_STOP_SUPERSEDED
                && error.unsent_cause != Some(crate::error::UnsentCause::WaitExpiryCheck)
            {
                let _ = self
                    .sessions
                    .interruption_error(child, restart.at, error.message.clone())
                    .await;
            }
            let _ = restart.reply.send(sent.clone());
        }
        match sent {
            Ok(()) => self.update_scoped_run(child, Some(attempt), |run| {
                if run.rec.phase == DelegationPhase::Starting {
                    run.rec.phase = DelegationPhase::Running;
                }
            }),
            // Shutting down: the next start settles it `daemon_restarted`.
            Err(_) if self.closing() => {}
            Err(e) => {
                let st = self.state.lock();
                if !st.runs.get(&child).is_some_and(|run| attempt.can_send(run)) {
                    return;
                }
                if let Some(authority) = &authority {
                    self.fail_unsent(child, &authority.followups);
                }
                let error = launch_error(&e);
                self.settle_locked(
                    st,
                    child,
                    Outcome::new(
                        DelegationStatus::Failed,
                        Some(super::settle::reason_text(&format!(
                            "{}: {}",
                            error.code, error.message
                        ))),
                    ),
                );
            }
        }
    }

    fn can_send_resume(&self, attempt: ResumeAttempt) -> bool {
        self.state
            .lock()
            .runs
            .get(&attempt.key.child)
            .is_some_and(|run| attempt.can_send(run))
    }

    pub(super) fn check_resume_owner(&self, attempt: ResumeAttempt) -> ServiceResult<()> {
        if self.can_send_resume(attempt) {
            Ok(())
        } else {
            Err(ServiceError::conflict(
                "the delegation no longer owns this follow-up",
            ))
        }
    }

    fn resume_retry_expired(
        self: &Arc<Self>,
        attempt: ResumeAttempt,
        deadline: tokio::time::Instant,
    ) -> bool {
        if tokio::time::Instant::now() < deadline {
            return false;
        }
        if !self.closing() {
            let child = attempt.key.child;
            let mut st = self.state.lock();
            if st.runs.get(&child).is_some_and(|run| attempt.can_send(run)) {
                if let Some((_, authority)) = &st.runs[&child].retry_sender {
                    self.fail_unsent(child, &authority.followups);
                }
                if st.runs[&child].pending_end.is_some() {
                    if st.runs[&child].owned_wait.is_some() {
                        // That end ends a run that waits. A reopen keeps it when the slot is free.
                        self.launch(self.undo_wake_locked(&mut st, child, attempt.reservation));
                        return true;
                    }
                    // A reopen drops the end of a new run, and the slot has no worker any more.
                    let outcome = st.ends.get(&child).map_or_else(
                        || Outcome::new(DelegationStatus::Stopped, Some("interrupted".into())),
                        |end| Outcome::new(end.status, Some(end.reason.clone())).silent(end.silent),
                    );
                    self.settle_locked(st, child, outcome);
                    return true;
                }
                self.settle_locked(
                    st,
                    child,
                    Outcome::new(DelegationStatus::Failed, Some("reopen_timeout".into())),
                );
            }
        }
        true
    }

    async fn pause_resume_retry(&self, deadline: tokio::time::Instant, delay: Duration) -> bool {
        let next = (tokio::time::Instant::now() + delay).min(deadline);
        tokio::select! {
            biased;
            () = self.deps.shutdown.cancelled() => false,
            () = tokio::time::sleep_until(next) => true,
        }
    }

    async fn wait_resume_reopen(
        self: &Arc<Self>,
        attempt: ResumeAttempt,
        deadline: tokio::time::Instant,
    ) -> bool {
        let child = attempt.key.child;
        loop {
            if !self.pause_resume_retry(deadline, RESUME_RETRY_PAUSE).await
                || self.resume_retry_expired(attempt, deadline)
            {
                return false;
            }
            let st = self.state.lock();
            if !st.runs.get(&child).is_some_and(|run| attempt.can_send(run)) {
                return false;
            }
            if !matches!(st.away.get(&child), Some(Away::Reopening(_))) {
                return true;
            }
        }
    }

    async fn read_resume_receiver(
        self: &Arc<Self>,
        attempt: ResumeAttempt,
        deadline: tokio::time::Instant,
    ) -> Result<Session, Conflict> {
        let child = attempt.key.child;
        let read_receiver = || async {
            #[cfg(test)]
            if self.gates.resume_read_error.take(child)
                || self.gates.resume_read_errors.is_on(child)
            {
                return Err(fleet_store::StoreError::ReadTask(
                    "test follow-up read failure".into(),
                )
                .into());
            }
            self.sessions.get_optional(child).await
        };
        let mut delay = RESUME_RETRY_PAUSE;
        loop {
            if self.resume_retry_expired(attempt, deadline)
                || !self
                    .state
                    .lock()
                    .runs
                    .get(&child)
                    .is_some_and(|run| attempt.owns(run))
            {
                return Err(Conflict::Done);
            }
            let read_deadline = (tokio::time::Instant::now() + START_STORE_BUDGET).min(deadline);
            let read = tokio::select! {
                () = self.deps.shutdown.cancelled() => return Err(Conflict::Done),
                read = tokio::time::timeout_at(read_deadline, read_receiver()) => read,
            };
            if self.resume_retry_expired(attempt, deadline) {
                return Err(Conflict::Done);
            }
            match read {
                Ok(Ok(Some(row))) => return Ok(row),
                Ok(Ok(None)) => return Err(Conflict::Fail(None)),
                Ok(Err(_)) | Err(_) => {
                    if matches!(self.state.lock().away.get(&child), Some(Away::Reopening(_))) {
                        return Err(Conflict::Reopening);
                    }
                    if !self.pause_resume_retry(deadline, delay).await {
                        return Err(Conflict::Done);
                    }
                    delay = (delay * 2).min(Duration::from_secs(2));
                }
            }
        }
    }

    /// What to do with a follow-up whose turn start met a conflict.
    async fn resume_conflict(
        self: &Arc<Self>,
        attempt: ResumeAttempt,
        from: SessionId,
        text: &str,
        authority: Option<crate::reach::QueuedAuthority>,
        deadline: tokio::time::Instant,
        not_sent: bool,
    ) -> Conflict {
        let child = attempt.key.child;
        let (life, reopen_revision, was_reopening) = {
            let st = self.state.lock();
            let Some(run) = st.runs.get(&child).filter(|run| attempt.owns(run)) else {
                return Conflict::Done;
            };
            (
                run.turn_life,
                run.reopen_revision,
                matches!(st.away.get(&child), Some(Away::Reopening(_))),
            )
        };
        let row = match self.read_resume_receiver(attempt, deadline).await {
            Ok(row) => row,
            Err(outcome) => return outcome,
        };
        let mut started = !matches!(self.read_generation_start(attempt.key).await, Ok(None));
        #[cfg(test)]
        self.gates.resume_conflict_read.pause(child).await;
        if self.resume_retry_expired(attempt, deadline) {
            return Conflict::Done;
        }
        let reopening = {
            let mut st = self.state.lock();
            let Some(run) = st.runs.get(&child).filter(|run| attempt.owns(run)) else {
                return Conflict::Done;
            };
            let reopening = was_reopening
                || run.reopen_revision != reopen_revision
                || matches!(st.away.get(&child), Some(Away::Reopening(_)));
            if reopening {
                if run.settling {
                    return Conflict::Done;
                }
            } else if run.turn_life != life {
                return if run.settling {
                    Conflict::Done
                } else {
                    Conflict::Retry(None)
                };
            } else if run.settling {
                if row.state.is_busy() {
                    st.hold_accepted(child, from, text, authority);
                }
                return Conflict::Done;
            }
            let ended = match &row.state {
                SessionState::Stopped => Some(Outcome::new(
                    DelegationStatus::Stopped,
                    Some("stopped".into()),
                )),
                SessionState::Failed { reason } => Some(Outcome::new(
                    DelegationStatus::Failed,
                    Some(super::settle::reason_text(reason)),
                )),
                _ => None,
            };
            if !reopening {
                if let Some(fallback) = ended {
                    let outcome = st.ends.get(&child).map_or(fallback, |ended| {
                        Outcome::new(ended.status, Some(ended.reason.clone())).silent(ended.silent)
                    });
                    return Conflict::Ended {
                        life,
                        reopen_revision,
                        outcome,
                    };
                }
                if !row.state.is_busy() {
                    return Conflict::Retry(None);
                }
                // The start of a new run is in the store: only an end with this slot takes it back.
                started &= run.observed_turn().is_none() && run.owned_wait.is_none();
                let unused = not_sent
                    && !started
                    && self.delivery.get().is_some()
                    && run
                        .observed_turn()
                        .is_none_or(|turn| turn.reservation != Some(attempt.reservation));
                st.hold_accepted(child, from, text, authority);
                if let Some(run) = st.runs.get_mut(&child) {
                    run.rec.phase = DelegationPhase::Running;
                }
                self.publish_run_update(&mut st, child);
                if unused {
                    // Nothing counts these refusals, so what waits in line goes first.
                    self.launch(self.undo_wake_at(&mut st, child, attempt.reservation, false));
                    return Conflict::Done;
                }
            }
            reopening
        };
        if reopening {
            #[cfg(test)]
            self.gates.reopening.pause(child).await;
            return Conflict::Reopening;
        }
        match self.read_resume_receiver(attempt, deadline).await {
            Ok(row) if row.state.is_busy() && started => {
                return Conflict::Fail(Some(
                    "busy in another turn; send the message again when the agent is idle",
                ));
            }
            Ok(row) if row.state.is_busy() => return Conflict::Done,
            Ok(_) => {}
            Err(outcome) => return outcome,
        }
        let mut st = self.state.lock();
        if !st.runs.get(&child).is_some_and(|run| attempt.can_send(run)) {
            return Conflict::Done;
        }
        let Some(held) = st.take_followup(child) else {
            return Conflict::Done;
        };
        // Under one lock with the text: the run can end before the next start.
        if let Some(run) = st.runs.get_mut(&child) {
            run.retry_sender = held.2.clone().map(|auth| (held.0, auth));
        }
        Conflict::Retry(Some(Box::new(held)))
    }

    /// Changes the record of an active delegation and persists it. A
    /// delegation that is no longer active is left alone.
    pub(super) fn update_run(&self, child: SessionId, f: impl FnOnce(&mut Delegation)) {
        self.update_run_with(child, |run| f(&mut run.rec));
    }

    /// [`Inner::update_run`] with the whole run.
    pub(super) fn update_run_with(&self, child: SessionId, f: impl FnOnce(&mut Run)) {
        self.update_scoped_run(child, None, f);
    }

    fn update_scoped_run(
        &self,
        child: SessionId,
        attempt: Option<ResumeAttempt>,
        f: impl FnOnce(&mut Run),
    ) {
        let mut st = self.state.lock();
        if let Some(run) = st.runs.get_mut(&child)
            && attempt.is_none_or(|attempt| attempt.can_send(run))
        {
            f(run);
            self.publish_run_update(&mut st, child);
        }
    }

    /// Persists and announces the record of an active run. It never has the mark of a silent run,
    /// so a client drops the mark. The next look gives it again, if no sign of work came.
    pub(super) fn publish_run_update(&self, st: &mut State, child: SessionId) {
        if let Some(run) = st.runs.get_mut(&child) {
            run.silence.1 = run.silence.1.min(super::settle::SILENT_LOOKS - 1);
            run.rec.updated_at = Timestamp::now();
            self.persist.upsert(run.rec.clone());
            st.index_wait(child);
        }
    }
}

/// How a follow-up turn that met a conflict goes on.
enum Conflict {
    /// No more work for this attempt.
    Done,
    /// The session stopped or failed: the run settles as it ended.
    Ended {
        life: Uuid,
        reopen_revision: u64,
        outcome: Outcome,
    },
    /// A person is reopening the session: try again once it is open.
    Reopening,
    /// Try again (with this text, if the hold grew).
    Retry(Option<Box<super::state::Followup>>),
    /// Give up: the delegation fails, with these words for the parent if there are any.
    Fail(Option<&'static str>),
}

/// A failure to start a session, as the tool reports it.
fn launch_error(e: &ServiceError) -> ToolError {
    let mapped = ToolError::from(e.clone());
    match mapped.code {
        "capacity_exceeded" | "not_found" | "invalid_request" | "conflict" => mapped,
        _ => ToolError {
            code: "launch_failed",
            ..mapped
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn titles_come_from_the_first_nonblank_line() {
        assert_eq!(first_line("\n  \n  fix it  \nmore", 80), "fix it");
        assert_eq!(first_line("abcdef", 3), "abc");
        assert_eq!(first_line("   ", 10), "");
    }

    #[test]
    fn launch_errors_keep_actionable_codes() {
        assert_eq!(
            launch_error(&ServiceError::exhausted("full", 1)).code,
            "capacity_exceeded"
        );
        assert_eq!(
            launch_error(&ServiceError::conflict("gone")).code,
            "conflict"
        );
        assert_eq!(
            launch_error(&ServiceError::internal("boom")).code,
            "launch_failed"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_prompt_under_temp_resolves_and_admits_regular_file() {
        let home = tempfile::tempdir().unwrap();
        let temp_dir = tempfile::tempdir_in(std::env::temp_dir()).unwrap();
        let prompt = temp_dir.path().join("prompt.txt");
        std::fs::write(&prompt, "delegate task").unwrap();
        let loc = fleet_core::attachment::paths::SourceLocation::resolve(&prompt).unwrap();
        assert!(prompt_under_temp(&prompt, loc.path()));
        let mut file = loc
            .admit_reference(home.path(), None)
            .unwrap()
            .expect("existing prompt file")
            .open_regular()
            .unwrap();
        let mut text = String::new();
        file.read_to_string(&mut text).unwrap();
        assert_eq!(text, "delegate task");
    }

    #[cfg(windows)]
    #[test]
    fn windows_prompt_allow_lists_handle_path_forms_and_undecidable() {
        use crate::projects::tests::{windows_path_fixture as fix, windows_slash_path as sl};
        let ca = |p: &Path| p.canonicalize().unwrap();
        let td = tempfile::tempdir_in(std::env::temp_dir()).unwrap();
        let tp = td.path().join("p.txt");
        std::fs::write(&tp, "t").unwrap();
        let (tc, tr) = (ca(&tp), ca(&std::env::temp_dir()));
        let ts = tr.with_file_name(format!("{}2", tr.file_name().unwrap().to_string_lossy()));
        let (tsib, u) = (ts.join("p.txt"), Path::new(r"\\192.0.2.1\share\p.txt"));
        let (ut, ic) = (prompt_under_temp, prompt_in_checkout);
        assert!(ut(&sl(&tc), &tc) && !ut(&tsib, &tsib));
        assert!(!ut(&td.path().join("l"), &tc) && !ut(u, u));
        let (_t, [co, _, _, sib]) = fix();
        let (cp, sp) = (co.join("p.txt"), sib.join("p.txt"));
        std::fs::write(&cp, "c").unwrap();
        std::fs::write(&sp, "s").unwrap();
        let (coc, cpc, spc) = (ca(&co), ca(&cp), ca(&sp));
        assert!(ic(&sl(&cpc), &cpc, &coc) && !ic(&spc, &spc, &coc));
        assert!(!ic(&co.join("l"), &cpc, &coc) && !ic(u, u, &coc));
    }

    #[cfg(windows)]
    #[test]
    fn windows_prompt_containment_existing_outside_temp_and_strip_prefix_ci() {
        use crate::projects::tests::windows_slash_path as sl;
        let ca = |p: &Path| p.canonicalize().unwrap();
        let ext = ca(&Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"));
        let b = tempfile::tempdir().unwrap();
        let [rt, lt, ot, tp] = ["r", "l", "o.txt", "r/p.txt"].map(|s| b.path().join(s));
        std::fs::create_dir(&rt).unwrap();
        std::fs::write(&tp, "p").unwrap();
        std::fs::write(&ot, "o").unwrap();
        let rs = fleet_core::win_fs::strip_verbatim(&ca(&rt).to_string_lossy());
        crate::win_fs::tests::create_raw_ntfs_junction(&lt, &format!(r"\??\{rs}"), &rs).unwrap();
        let (tr, or, via) = (ca(&tp), ca(&ot), sl(&lt.join("p.txt")));
        let u = prompt_under_temp_in;
        assert!(!fleet_core::win_fs::path_eq_ci(&via, &tr) && u(&via, &tr, &lt));
        assert!(!u(&sl(&lt.join("x")), &tr, &lt) && !u(&or, &or, &rt));
        assert!(!prompt_under_temp(&ext, &ext) && !prompt_in_checkout(&or, &or, &ca(&rt)));
    }
}
