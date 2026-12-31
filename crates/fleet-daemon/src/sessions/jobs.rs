use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::poll_fn;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use std::time::Duration;

use fleet_core::event::{Provenance, TurnInput};
use fleet_core::model::PermissionMode;
use fleet_core::session_credential::{cut_start, redact};
use fleet_core::{SessionId, WorktreeId};
use fleet_proc::{Child, ExitKind, ShutdownLadder, SpawnSpec, StdioMode, Supervisor};
use fleet_protocol::request::BackgroundAction;
pub use fleet_protocol::request::BackgroundCommand;
use fleet_protocol::response::{BackgroundJob, JobStatus, JobSummary, ResponseBody};
use fleet_protocol::{ErrorCode, EventBody};
use futures::FutureExt as _;
use parking_lot::Mutex;
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt as _};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::sync::CancellationToken;

use super::SessionManager;
use super::index::Phase;
use crate::ctx::{Caller, Evidence, RequestCtx};
use crate::reach::{Reach, SendGuard};
use crate::{ServiceError, ServiceResult};

mod agent;
use agent::Launch;

const TAIL: usize = 4096;
/// One byte more than a reply shows, so that `clip` sees a cut start.
const KEEP: usize = TAIL + 1;
const LIFETIME: Duration = Duration::from_mins(30);
const RETENTION: Duration = Duration::from_mins(15);
const RESULT_LIMIT: usize = 16;
const REAP_GRACE: Duration = Duration::from_mins(15);
pub(super) const OPEN_LIMIT: usize = 4;

pub(super) type Owner = (SessionId, u64);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct Key {
    pub(super) owner: Owner,
    pub(super) id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Status {
    Exit(ExitKind),
    TimedOut,
    Stopped,
    ReapUnconfirmed,
}

pub(super) struct Output {
    expires: Instant,
    agent: bool,
    pending: Option<Arc<Record>>,
    pub(super) status: Status,
    pub(super) stdout: String,
    pub(super) stderr: String,
    pub(super) stdout_cut: bool,
    pub(super) stderr_cut: bool,
}

impl fmt::Debug for Output {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Output")
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy)]
pub(super) enum Lookup<'a> {
    Running,
    Unproven,
    Complete(&'a Output),
}

pub(super) enum Event {
    Started(Key),
    Finished(Key, Status, bool),
    Unconfirmed,
    Failed(Key, ServiceError),
    Expired,
    Closed,
}

#[derive(Clone)]
pub(super) struct Pool {
    /// Names this run of Fleet in the records of its jobs.
    pub(super) run: u64,
    // Scans take index -> owners. Close takes row -> job claim -> owners;
    // start takes credentials -> job claim -> owners. Owners is always last.
    // No store, process operation or wait under this lock.
    owners: Arc<Mutex<HashMap<SessionId, Seat>>>,
    supervisor: Supervisor,
    slots: Arc<Semaphore>,
    shutdown: CancellationToken,
    observers: tokio_util::task::TaskTracker,
    #[cfg(test)]
    simulate_reap_timeout: bool,
    #[cfg(feature = "test-support")]
    reap_pause: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
}

impl Pool {
    pub(super) fn new(supervisor: Supervisor, shutdown: &CancellationToken) -> Self {
        Self {
            run: rand::random(),
            owners: Arc::default(),
            supervisor,
            slots: Arc::new(Semaphore::new(64)),
            shutdown: shutdown.child_token(),
            observers: tokio_util::task::TaskTracker::new(),
            #[cfg(test)]
            simulate_reap_timeout: false,
            #[cfg(feature = "test-support")]
            reap_pause: Arc::default(),
        }
    }

    pub(super) fn close(&self) {
        self.slots.close();
        self.shutdown.cancel();
    }

    pub(super) fn open(&self, owner: Owner, revoked: &CancellationToken) -> Registry {
        Registry {
            store: None,
            hooks: None,
            changed: Arc::default(),
            pool: self.clone(),
            owner,
            stop: revoked.child_token(),
            slots: Arc::new(Semaphore::new(OPEN_LIMIT)),
            active: Vec::new(),
            results: VecDeque::new(),
        }
    }
}

struct Reservation {
    checkout: Option<Arc<super::env::Hold>>,
    open: OwnedSemaphorePermit,
    global: OwnedSemaphorePermit,
    _wake: Wake,
}

struct Wake(Arc<tokio::sync::Notify>);

impl Drop for Wake {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

type Reply = oneshot::Sender<ServiceResult<ResponseBody>>;
type Authorize = Box<dyn FnOnce(CancellationToken) -> ServiceResult<Launch> + Send>;

enum Action {
    Start(Vec<String>, Option<Box<Launch>>),
    Inspect(Inspection),
}

#[derive(Clone)]
enum JobAccess {
    Local,
    LocalStart(Arc<super::index::Live>),
    Session {
        live: Arc<super::index::Live>,
        credentials: Arc<crate::credentials::Credentials>,
        session: SessionId,
        generation: u64,
        root: crate::ctx::ProcessIdentity,
        tree_only: bool,
        epoch: u64,
    },
}

impl JobAccess {
    fn checked<T>(
        &self,
        refusal: fn() -> ServiceError,
        action: impl FnOnce() -> ServiceResult<T>,
    ) -> ServiceResult<T> {
        let action = || {
            if let Self::Session { live, .. } | Self::LocalStart(live) = self
                && !matches!(live.phase(), Phase::Idle | Phase::Busy)
            {
                return Err(ServiceError::unavailable("session closed"));
            }
            action()
        };
        match self {
            Self::Local => action(),
            Self::LocalStart(live) => {
                let _claim = live.job_claim();
                action()
            }
            Self::Session {
                credentials,
                session,
                generation,
                root,
                tree_only,
                epoch,
                ..
            } => credentials
                .with_job_authority(*session, *generation, *root, *tree_only, *epoch, action)
                .ok_or_else(refusal)?,
        }
    }
}

enum Inspection {
    Legacy(String),
    List,
    Get(String),
    Stop(String),
}

enum Command {
    Start(
        Vec<String>,
        Authorize,
        Arc<super::env::Hold>,
        Option<JobAccess>,
        oneshot::Sender<String>,
        Reply,
    ),
    Inspect {
        kind: Inspection,
        access: JobAccess,
        reply: Reply,
    },
}

struct Claim {
    agent: bool,
    program: Option<String>,
    deadline: Instant,
    pid: Option<u32>,
    failed: bool,
}

struct Seat {
    reason: Option<&'static str>,
    jobs: HashMap<Key, Claim>,
    epoch: u64,
    worktree: Option<WorktreeId>,
    stop: CancellationToken,
    tx: mpsc::Sender<Command>,
}

impl Pool {
    pub(super) fn blocking_job(&self, session: SessionId) -> Option<String> {
        let owners = self.owners.lock();
        let now = Instant::now();
        owners
            .get(&session)?
            .jobs
            .iter()
            .filter(|(_, job)| job.agent)
            .find(|(_, job)| now < job.deadline + REAP_GRACE)
            .map(|(key, job)| match &job.program {
                Some(name) => format!("{} ({name})", key.id),
                None => key.id.clone(),
            })
    }

    fn advance(&self, session: SessionId, ending: Option<&Key>) {
        let mut owners = self.owners.lock();
        let Some(seat) = owners.get_mut(&session) else {
            return;
        };
        let jobs = &mut seat.jobs;
        let now = Instant::now();
        let warning = jobs.iter_mut().find_map(|(key, job)| {
            if ending.is_some_and(|end| end != key) || now < job.deadline + REAP_GRACE {
                return None;
            }
            job.pid.take().map(|pid| (key.id.clone(), pid))
        });
        if let Some(key) = ending {
            jobs.remove(key);
        }
        drop(owners);
        if let Some((job, pid)) = warning {
            tracing::warn!(%job, pid, "background job end not proven at park deadline");
        }
    }

    pub(super) fn revoke(&self, id: SessionId) {
        self.cancel_for(id, "revoked");
    }

    pub(super) fn cancel_for(&self, id: SessionId, reason: &'static str) {
        if let Some(seat) = self.owners.lock().get_mut(&id)
            && !seat.stop.is_cancelled()
        {
            seat.reason = Some(reason);
            seat.stop.cancel();
        }
    }

    pub(super) async fn stop(&self, id: SessionId) {
        let tx = self.owners.lock().get(&id).map(|seat| {
            seat.stop.cancel();
            seat.tx.clone()
        });
        if let Some(tx) = tx {
            tx.closed().await;
        }
    }

    /// The jobs of the sessions in `worktree`. Each one holds a lease, also without exit proof.
    pub(super) fn count_in(&self, worktree: WorktreeId) -> usize {
        let owners = self.owners.lock();
        let here = owners.values().filter(|s| s.worktree == Some(worktree));
        here.map(|seat| seat.jobs.len()).sum()
    }

    pub(super) async fn stop_in_worktree(&self, worktree: WorktreeId) {
        let mut senders = Vec::new();
        for seat in self.owners.lock().values() {
            if seat.worktree == Some(worktree) {
                seat.stop.cancel();
                senders.push(seat.tx.clone());
            }
        }
        for tx in senders {
            tx.closed().await;
        }
    }

    pub(super) async fn drain(&self) {
        let senders: Vec<_> = {
            let owners = self.owners.lock();
            owners.values().map(|seat| seat.tx.clone()).collect()
        };
        for tx in senders {
            tx.closed().await;
        }
        self.observers.close();
        self.observers.wait().await;
    }

    fn current(&self, (session, epoch): Owner) -> ServiceResult<()> {
        let owners = self.owners.lock();
        let seat = owners.get(&session).ok_or_else(stopped)?;
        (seat.epoch == epoch && !seat.stop.is_cancelled())
            .then_some(())
            .ok_or_else(stopped)
    }

    fn wake_guard(&self, owner: Owner) -> SendGuard {
        let pool = self.clone();
        Arc::new(move || std::future::ready(pool.current(owner)).boxed())
    }
}

async fn authorize(
    reach: &Reach,
    caller: &Caller,
    session: SessionId,
    agent: bool,
) -> ServiceResult<()> {
    let auth = reach.authority(caller).await;
    let ambiguous = agent
        && matches!(caller, Caller::Session(owner) if owner.evidence == Evidence::Tree && auth.tree.len() != 1);
    if ambiguous
        || !caller.is_person()
            && (caller.session() != Some(&session) || !auth.tree.contains(&session))
    {
        return Err(ServiceError::new(
            ErrorCode::Unauthorized,
            "background jobs are owner-only",
        ));
    }
    Reach::check_mode(&auth, PermissionMode::FullAccess, "use background jobs")?;
    reach.check_reach(&auth, session).await
}

impl SessionManager {
    #[cfg(feature = "test-support")]
    pub fn delay_next_job_reap(&self) -> oneshot::Sender<()> {
        let (release, wait) = oneshot::channel();
        *self.env.jobs.reap_pause.lock() = Some(wait);
        release
    }

    pub(crate) async fn stop_worktree_jobs(&self, worktree: WorktreeId) {
        self.env.jobs.stop_in_worktree(worktree).await;
    }

    pub(crate) async fn background_job(
        self: &Arc<Self>,
        reach: &Arc<Reach>,
        ctx: &RequestCtx,
        session: SessionId,
        action: BackgroundAction,
    ) -> ServiceResult<ResponseBody> {
        let list = action == BackgroundAction::List;
        let action = match action {
            BackgroundAction::Get { id } => Action::Inspect(Inspection::Legacy(id)),
            BackgroundAction::List => Action::Inspect(Inspection::List),
            BackgroundAction::Start { argv } => Action::Start(argv, None),
        };
        let result = self.request_job(reach, ctx, session, false, action).await;
        match result {
            Err(error)
                if list
                    && !ctx.caller.is_person()
                    && matches!(
                        error.code,
                        ErrorCode::Unauthorized
                            | ErrorCode::NotFound
                            | ErrorCode::Unavailable
                            | ErrorCode::Conflict
                    ) =>
            {
                let inspect = Action::Inspect(Inspection::List);
                if (matches!(error.code, ErrorCode::Unavailable | ErrorCode::Conflict)
                    || error == crate::credentials::authority_unsettled())
                    && let Ok((access, ..)) =
                        self.job_access(reach, ctx, session, false, &inspect).await
                    && access.checked(access_changed, || Ok(())).is_ok()
                {
                    return Err(ServiceError::unavailable(
                        "Cannot list background jobs now. Try again.",
                    ));
                }
                Err(ServiceError::new(
                    ErrorCode::Unauthorized,
                    "Cannot list background jobs for this session.",
                ))
            }
            other => other,
        }
    }

    async fn job_access(
        &self,
        reach: &Reach,
        ctx: &RequestCtx,
        session: SessionId,
        agent: bool,
        action: &Action,
    ) -> ServiceResult<(JobAccess, u64, Option<Arc<super::index::Live>>)> {
        if !cfg!(any(target_os = "linux", target_os = "macos")) {
            return Err(ServiceError::unsupported(
                "background jobs require Linux or macOS",
            ));
        }
        let caller = &ctx.caller;
        let live = self.env.index.live(session);
        if matches!(action, Action::Inspect(Inspection::List))
            && caller.is_person()
            && live.is_none()
            && self.env.get_optional_session(session).await?.is_none()
        {
            return Err(ServiceError::new(ErrorCode::NotFound, "no such session"));
        }
        let seen = reach
            .settled_check(|| authorize(reach, caller, session, agent))
            .await?;
        let access = if caller.is_person() && !agent {
            match action {
                Action::Start(..) => JobAccess::LocalStart(live.clone().ok_or_else(stopped)?),
                Action::Inspect(_) => JobAccess::Local,
            }
        } else {
            let current = live
                .as_ref()
                .and_then(|seat| seat.credential_generation)
                .ok_or_else(stopped)?;
            let Caller::Session(owner) = caller else {
                return Err(stopped());
            };
            let tree_only = match (owner.evidence, ctx.tool_credential_generation) {
                (Evidence::Tree, None) => true,
                (Evidence::Both, Some(expected)) if current == expected => false,
                _ => return Err(stopped()),
            };
            JobAccess::Session {
                live: live.clone().ok_or_else(stopped)?,
                credentials: Arc::clone(&self.env.deps.credentials),
                session,
                generation: current,
                root: owner.harness.ok_or_else(stopped)?,
                tree_only,
                epoch: seen,
            }
        };
        Ok((access, seen, live))
    }

    async fn request_job(
        self: &Arc<Self>,
        reach: &Arc<Reach>,
        ctx: &RequestCtx,
        session: SessionId,
        agent: bool,
        action: Action,
    ) -> ServiceResult<ResponseBody> {
        let caller = &ctx.caller;
        let (mut access, mut seen, live) =
            self.job_access(reach, ctx, session, agent, &action).await?;
        let pool = &self.env.jobs;
        let (reply, result) = oneshot::channel();
        let mut receipt = None;
        let command = match action {
            Action::Inspect(kind) => Command::Inspect {
                kind,
                access,
                reply,
            },
            Action::Start(argv, launch) => {
                let live = live.as_ref().ok_or_else(stopped)?;
                if live.autonomy().floor != PermissionMode::FullAccess {
                    return Err(ServiceError::new(
                        ErrorCode::Unauthorized,
                        "background jobs require full_access",
                    ));
                }
                drop(Box::pin(self.job_origin(caller, session)).await?);
                let checkout = live.worktree;
                let (cwd, project, harness) =
                    live.with_shown_row(|row| (row.cwd.clone(), row.project_id, row.harness.kind));
                let hold = Arc::new(self.env.hold(checkout)?);
                let mut prepared = if let Some(mut launch) = launch {
                    let outside = || {
                        ServiceError::invalid(
                            "The working directory must be inside this session's own checkout.",
                        )
                    };
                    let root = hold.leased_path().ok_or_else(outside)?;
                    let canonical = crate::projects::canonicalize_path(&launch.cwd)
                        .await
                        .map_err(|_| outside())?;
                    if !canonical.starts_with(root)
                        || !tokio::fs::metadata(&canonical)
                            .await
                            .map_err(|_| outside())?
                            .is_dir()
                        || self
                            .env
                            .worktrees
                            .reference_checkout(&canonical, checkout, root)
                            .map_err(|_| outside())?
                            .is_none()
                    {
                        return Err(outside());
                    }
                    launch.cwd = canonical;
                    launch.removals = Some(self.env.deps.endpoints.gateway_env_names_for(harness));
                    *launch
                } else {
                    #[cfg(feature = "test-support")]
                    self.env.close_pauses.job_index.pause(session).await;
                    let index = self.env.worktrees.wait_for_reference_index();
                    let index = timeout(Duration::from_secs(5), index).await;
                    self.env.check_open()?;
                    index
                        .map_err(|_| ServiceError::unavailable(
                            "Fleet still loads the worktrees. No job started. Try again later.",
                        ))?
                        .map_err(|_| ServiceError::unavailable(
                            "Fleet could not load the worktrees. No job started. Restart Fleet and try again.",
                        ))?;
                    // Permissions can change during the wait, so check them again.
                    let check = || authorize(reach, caller, session, agent);
                    seen = reach.settled_check(check).await?;
                    if live.autonomy().floor != PermissionMode::FullAccess {
                        return Err(access_changed());
                    }
                    if let JobAccess::Session { epoch, .. } = &mut access {
                        *epoch = seen;
                    }
                    let shown = cwd;
                    let cwd = crate::projects::canonicalize_path(&shown)
                        .await
                        .map_err(|_| failed())?;
                    let dir = tokio::fs::metadata(&cwd).await.map_err(|_| failed())?;
                    if !dir.is_dir() {
                        return Err(failed());
                    }
                    if !self.env.worktrees.job_directory_matches(&cwd, checkout) {
                        return access.checked(access_changed, || {
                            Err(ServiceError::invalid(format!(
                                "Fleet cannot match {} to the session's worktree. \
                                 Start a session in a worktree or outside Fleet's worktree root and all attached checkouts.",
                                shown.display()
                            )))
                        });
                    }
                    Launch::legacy(cwd)
                };
                prepared.checkout = Some(Arc::clone(&hold));
                let refusal = agent.then(|| access.clone());
                prepared.access = access;
                #[cfg(feature = "test-support")]
                {
                    prepared.pause = Some((session, Arc::clone(&self.env.close_pauses.job_start)));
                }
                hold.set_project(project);
                let (reach, sessions) = (Arc::clone(reach), Arc::clone(self));
                let caller = caller.clone();
                let check = move |token: CancellationToken| {
                    let verdict = async {
                        #[cfg(feature = "test-support")]
                        sessions.env.close_pauses.job_check.pause(session).await;
                        let check = || authorize(&reach, &caller, session, agent);
                        reach.settled_check(check).await?;
                        prepared.origin = sessions.job_origin(&caller, session).await?;
                        Ok(prepared)
                    };
                    tokio::runtime::Handle::current().block_on(async {
                        tokio::select! {
                            () = token.cancelled() => Err(stopped()),
                            verdict = verdict => verdict,
                        }
                    })
                };
                let (send, started) = oneshot::channel();
                receipt = Some(started);
                Command::Start(argv, Box::new(check), hold, refusal, send, reply)
            }
        };
        {
            let mut owners = pool.owners.lock();
            self.env.check_open()?;
            if !self.env.deps.credentials.authority_settled(seen) {
                return Err(crate::credentials::authority_unsettled());
            }
            let seat = if let Command::Start(_, _, lease, ..) = &command {
                let live = live.as_ref().ok_or_else(stopped)?;
                if lease.cancel_token().is_cancelled()
                    || !matches!(live.phase(), Phase::Idle | Phase::Busy)
                    || live.jobs_revoked.load(Ordering::Acquire)
                    || live.mode_edits_pending()
                {
                    return Err(lowered(live, stopped()));
                }
                owners.entry(session).or_insert_with(|| {
                    let epoch = rand::random();
                    let registry = pool.open((session, epoch), &pool.shutdown);
                    let stop = registry.stop.clone();
                    let (tx, rx) = mpsc::channel(OPEN_LIMIT);
                    tokio::spawn(registry.serve(Arc::clone(self), rx));
                    Seat {
                        reason: None,
                        jobs: HashMap::new(),
                        epoch,
                        worktree: lease.worktree_id(),
                        stop,
                        tx,
                    }
                })
            } else if let Some(seat) = owners.get_mut(&session) {
                seat
            } else if let Command::Inspect {
                kind: Inspection::List,
                access,
                ..
            } = command
            {
                drop(owners);
                return access.checked(access_changed, || Ok(ResponseBody::BackgroundJobs(vec![])));
            } else {
                return Err(ServiceError::not_found("background job"));
            };
            seat.tx.try_send(command).map_err(|_| {
                ServiceError::unavailable("Fleet did not take this job request. Try again.")
            })?;
        }
        let answer = result.await.unwrap_or_else(|_| Err(stopped()));
        let (Err(error), Some(started)) = (&answer, receipt) else {
            return answer;
        };
        if let Ok(id) = started.await {
            return Err(start_error(&id));
        }
        // A session that loses full access cancels a start that waits.
        match live {
            Some(live) if *error == stopped() || *error == access_changed() => {
                Err(lowered(&live, error.clone()))
            }
            _ => answer,
        }
    }
}

impl Reservation {
    fn forget(self) {
        std::mem::forget(self.checkout);
        self.open.forget();
        self.global.forget();
    }
}

struct Slot {
    key: Key,
    stop: CancellationToken,
    agent: Option<bool>,
    started: Option<oneshot::Receiver<bool>>,
    worker: JoinHandle<ServiceResult<Output>>,
}

pub(super) struct Registry {
    store: Option<fleet_store::Store>,
    hooks: Option<super::SharedHooks>,
    changed: Arc<tokio::sync::Notify>,
    pool: Pool,
    owner: Owner,
    stop: CancellationToken,
    slots: Arc<Semaphore>,
    active: Vec<Slot>,
    results: VecDeque<(Key, Output)>,
}

impl Drop for Registry {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn stopped() -> ServiceError {
    ServiceError::unavailable("Background job request unavailable.")
}

/// The refusal of a start on `live` that ended with `error`: another one if Fleet took its jobs.
fn lowered(live: &super::index::Live, error: ServiceError) -> ServiceError {
    let open = matches!(live.phase(), Phase::Idle | Phase::Busy);
    if open && live.jobs_revoked.load(Ordering::Acquire) {
        return ServiceError::new(
            ErrorCode::Unauthorized,
            "Full access of this session was lowered or withdrawn, so the command did not start. \
             Background commands need full access.",
        );
    }
    error
}

fn access_changed() -> ServiceError {
    ServiceError::unavailable("Job access changed or is unknown. Check access before you retry.")
}

fn failed() -> ServiceError {
    ServiceError::unavailable("background job failed")
}

fn start_error(id: &str) -> ServiceError {
    let message = format!("Job {id} may have started. Do not retry. Inspect the worktree.");
    ServiceError::new(ErrorCode::StartedCleanupPending, message)
}

fn full() -> ServiceError {
    ServiceError::conflict("background job limit reached")
}

impl Registry {
    fn capacity_error(&self, access: &JobAccess) -> ServiceResult<ResponseBody> {
        access.checked(full, || {
            let owners = self.pool.owners.lock();
            let seat = owners.get(&self.owner.0).ok_or_else(full)?;
            if seat.stop.is_cancelled()
                || seat.jobs.len() != OPEN_LIMIT
                || seat.jobs.values().any(|job| !job.agent)
            {
                return Err(full());
            }
            let ids = seat.jobs.keys().map(|key| key.id.as_str()).collect::<Vec<_>>().join(", ");
            Err(ServiceError::conflict(format!(
                "Jobs {ids} occupy all four slots. Each slot returns on confirmed exit. Park does not release it. Without proof, it stays occupied until fleetd exits."
            )))
        })
    }

    fn setup_error(&self, key: &Key, fallback: ServiceError, reader: Option<bool>) -> ServiceError {
        if let Some(seat) = self.pool.owners.lock().get_mut(&key.owner.0)
            && let Some(job) = seat.jobs.get_mut(key)
            && reader.is_none_or(|agent| job.agent == agent && job.failed)
        {
            job.failed = true;
            return start_error(&key.id);
        }
        fallback
    }

    async fn serve(mut self, sessions: Arc<SessionManager>, mut rx: mpsc::Receiver<Command>) {
        let session = self.owner.0;
        self.store = Some(sessions.env.store().clone());
        self.hooks = sessions.env.hooks().cloned();
        let changed = Arc::clone(&self.changed);
        let mut replies = HashMap::<String, Reply>::new();
        loop {
            self.expire();
            // An exit proof can come after the result of a `fleet bg` job. Tell it one time.
            for (key, output) in self.results.iter_mut().filter(|(_, output)| !output.agent) {
                let late = output.pending.as_deref().and_then(Record::confirmed);
                let Some(status) = late else { continue };
                (output.status, output.pending) = (status, None);
                tokio::spawn(sessions.clone().job_finished(key.clone(), status.into()));
            }
            let cutoff = {
                let mut owners = self.pool.owners.lock();
                let jobs = &owners[&session].jobs;
                if self.active.is_empty()
                    && self.results.is_empty()
                    && jobs.is_empty()
                    && self.slots.available_permits() == OPEN_LIMIT
                    && rx.is_empty()
                {
                    owners.remove(&session);
                    drop(owners);
                    sessions.env.admission.maybe_victim();
                    return;
                }
                jobs.values()
                    .filter_map(|job| job.pid.map(|_| job.deadline + REAP_GRACE))
                    .min()
            };
            tokio::select! {
                biased;
                () = changed.notified() => sessions.env.admission.maybe_victim(),
                Some(()) = futures::future::OptionFuture::from(cutoff.map(tokio::time::sleep_until)) => {
                    self.pool.advance(session, None);
                    sessions.env.admission.maybe_victim();
                }
                event = self.next() => match event {
                    Event::Closed => {
                        let Some(next) = self.renew_for_waiters() else { break };
                        replies.clear();
                        rx = next;
                    }
                    Event::Expired | Event::Unconfirmed | Event::Finished(_, _, true) => (),
                    Event::Started(key) => {
                        if let Some(reply) = replies.remove(&key.id) {
                            let _ = reply.send(Ok(ResponseBody::BackgroundJob(snapshot(key.id, Lookup::Running))));
                        }
                    }
                    Event::Failed(key, error) => {
                        if let Some(reply) = replies.remove(&key.id) {
                            let _ = reply.send(Err(error));
                        }
                    }
                    Event::Finished(key, status, false) => {
                        let sessions = Arc::clone(&sessions);
                        tokio::spawn(async move { sessions.job_finished(key, status.into()).await });
                    }
                },
                Some(command) = rx.recv() => match command {
                    Command::Start(argv, check, lease, refusal, receipt, reply) => {
                        drop(lease);
                        match self.start_observed(argv, check, receipt) {
                            Ok(key) => {
                                #[cfg(feature = "test-support")]
                                if !sessions.env.close_pauses.job_reply.released(session, key.id.clone()).await {
                                    continue;
                                }
                                replies.insert(key.id, reply);
                            }
                            Err(error) => {
                                #[cfg(feature = "test-support")]
                                sessions.env.close_pauses.job_inspection.pause(session).await;
                                let result = match refusal {
                                    Some(access) if error == full() => self.capacity_error(&access),
                                    _ => Err(error),
                                };
                                let _ = reply.send(result);
                            }
                        }
                    }
                    Command::Inspect { kind, access, reply } => {
                        #[cfg(feature = "test-support")]
                        sessions.env.close_pauses.job_inspection.pause(session).await;
                        let owner = self.owner;
                        let key = |id| Key { owner, id };
                        let result = access.checked(access_changed, || {
                            let job = match kind {
                                Inspection::List => {
                                    let rows = self.legacy_jobs(Some(OPEN_LIMIT + RESULT_LIMIT))
                                        .map(|(key, found)| JobSummary { id: key.id.clone(), status: job_status(found) })
                                        .collect();
                                    // Cancellation can race the owner filter.
                                    return (!self.closed()).then_some(ResponseBody::BackgroundJobs(rows))
                                        .ok_or_else(|| ServiceError::unavailable("Cannot list background jobs now. Try again."));
                                }
                                Inspection::Legacy(id) => self.legacy_snapshot(&key(id)),
                                Inspection::Get(id) => self.agent_snapshot(&key(id), false),
                                Inspection::Stop(id) => self.agent_snapshot(&key(id), true),
                            };
                            job.map(ResponseBody::BackgroundJob)
                        });
                        let _ = reply.send(result);
                    }
                }
            }
        }
        self.pool.owners.lock().remove(&session);
    }

    fn renew_for_waiters(&mut self) -> Option<mpsc::Receiver<Command>> {
        if self.pool.shutdown.is_cancelled() {
            return None;
        }
        let (tx, rx) = mpsc::channel(OPEN_LIMIT);
        let stop = self.pool.shutdown.child_token();
        let mut owners = self.pool.owners.lock();
        let seat = owners.get_mut(&self.owner.0)?;
        if seat.jobs.is_empty() && self.slots.available_permits() == OPEN_LIMIT {
            return None;
        }
        seat.epoch = seat.epoch.wrapping_add(1);
        self.owner.1 = seat.epoch;
        self.stop = stop.clone();
        seat.reason = None;
        seat.stop = stop;
        seat.tx = tx;
        Some(rx)
    }

    fn closed(&self) -> bool {
        self.stop.is_cancelled() || self.pool.shutdown.is_cancelled()
    }

    pub(super) fn cancel(&mut self) {
        self.stop.cancel();
        self.results.clear();
    }

    fn start_observed(
        &mut self,
        argv: Vec<String>,
        authorize: impl FnOnce(CancellationToken) -> ServiceResult<Launch> + Send + 'static,
        receipt: oneshot::Sender<String>,
    ) -> ServiceResult<Key> {
        if self.closed() || self.pool.supervisor.orphan_registry().is_none() {
            return Err(stopped());
        }
        let Some(program) = argv.first() else {
            return Err(ServiceError::invalid("missing background command"));
        };
        if program.is_empty()
            || program.starts_with('-')
            || program.contains('=')
            || argv.len() > 128
            || argv.iter().map(String::len).sum::<usize>() > 16_384
            || argv.iter().any(|arg| arg.contains('\0'))
        {
            return Err(ServiceError::invalid("invalid background command"));
        }
        let key = Key {
            owner: self.owner,
            id: format!("{:032x}", rand::random::<u128>()),
        };
        if self.lookup(&key).is_some() {
            return Err(failed());
        }
        let pool = self.pool.clone();
        let permit = Reservation {
            checkout: None,
            open: Arc::clone(&self.slots)
                .try_acquire_owned()
                .map_err(|_| full())?,
            global: Arc::clone(&pool.slots)
                .try_acquire_owned()
                .map_err(|_| full())?,
            _wake: Wake(self.changed.clone()),
        };
        let stop = self.stop.clone();
        let cancel_job = CancellationToken::new();
        let owner_stop = cancel_job.clone();
        let (notify, started) = oneshot::channel();
        let record = self.store.as_ref().map(|store| {
            Arc::new(Record {
                proof: OnceLock::new(),
                cause: OnceLock::new(),
                key: key.clone(),
                program: program_name(&argv),
                store: store.clone(),
                hooks: self.hooks.clone(),
                pool: pool.clone(),
                changed: Arc::clone(&self.changed),
            })
        });
        let worker = tokio::spawn(async move {
            let token = stop.child_token();
            let _guard = token.clone().drop_guard();
            let cancel = token.clone();
            let mut check = tokio::task::spawn_blocking(move || authorize(token));
            let checked = tokio::select! {
                biased;
                () = stop.cancelled() => Err(stopped()),
                () = pool.shutdown.cancelled() => Err(stopped()),
                () = tokio::time::sleep(Duration::from_secs(5)) => Err(ServiceError::new(
                    fleet_protocol::error::ErrorCode::Timeout,
                    "background job authorization timed out",
                )),
                result = &mut check => Ok(result),
            };
            let launch = match checked {
                Ok(result) => result.map_err(|_| failed())??,
                Err(error) => {
                    tokio::spawn(async move {
                        let _ = check.await;
                        drop(permit);
                    });
                    return Err(error);
                }
            };
            let closing = pool.shutdown.clone();
            let supervisor = pool.supervisor.clone();
            let Launch {
                checkout,
                origin,
                cwd,
                env,
                limit,
                removals,
                access,
                agent,
                #[cfg(feature = "test-support")]
                pause,
            } = launch;
            let permit = Reservation { checkout, ..permit };
            #[cfg(feature = "test-support")]
            let delay = pool.reap_pause.lock().take();
            #[cfg(not(feature = "test-support"))]
            let delay: Option<oneshot::Receiver<()>> = None;
            let delayed = delay.is_some();
            let (ready, observed) = oneshot::channel();
            let (done, outcome) = oneshot::channel();
            let (permit, sent) = if let Some(record) = record.clone() {
                let (prepared, written) = oneshot::channel();
                let (send, start) = oneshot::channel::<fleet_proc::Started>();
                // Only agent jobs have a record for the shutdown drain to save.
                let saving = agent.then(|| pool.observers.token());
                tokio::spawn(async move {
                    let _saving = saving;
                    let result = if agent { record.write().await } else { Ok(()) };
                    let refused = result.is_err();
                    let _ = prepared.send(result);
                    if refused {
                        return;
                    }
                    let Ok(start) = start.await else {
                        record.end();
                        drop(permit);
                        if agent {
                            record.discard().await;
                        }
                        return;
                    };
                    let _ = receipt.send(record.key.id.clone());
                    record.started(start.pid);
                    let _ = ready.send(());
                    let pid = start.pid;
                    let start_time = start.start;
                    if agent {
                        let identity = json!({"state": "unknown", "pid": pid, "start": start_time});
                        let pending = record.clone();
                        tokio::spawn(async move { pending.persist(identity).await });
                    }
                    if let Some(delay) = delay {
                        let _ = delay.await;
                    }
                    if let Ok(exit) = start.reaped.await {
                        let _ = record.proof.set(exit.into());
                        if !agent {
                            record.end();
                            drop(permit);
                            return;
                        }
                        // The session is told first. Else Fleet can park it before its turn.
                        let fallback = outcome.await.unwrap_or("error");
                        record.end();
                        drop(permit);
                        let cause = record.cause.get().map_or(fallback, |pair| pair.0);
                        let exit = JobStatus::from(Status::Exit(exit.into()));
                        let end = json!({
                            "state": "finished", "cause": cause, "exit": exit,
                            "pid": pid, "start": start_time,
                        });
                        record.persist(end).await;
                    } else {
                        tracing::warn!(job = %record.key.id, "background job exit proof unavailable");
                        permit.forget();
                    }
                });
                written.await.map_err(|_| failed())??;
                (None, Some(send))
            } else {
                (Some(permit), None)
            };
            let tracking = record.clone();
            let spawned = tokio::task::spawn_blocking(move || {
                let _origin = origin;
                let spec = SpawnSpec::new("/usr/bin/env")
                    .label("background job")
                    .stdin(StdioMode::Null)
                    .env(env)
                    .stderr_tail_bytes(KEEP)
                    .private_stderr()
                    .args(argv)
                    .cwd(cwd);
                let mut refusal = None;
                let mut deadline = None;
                supervisor
                    .spawn_guarded_with_env_removals(&spec, removals.as_deref(), sent, |start| {
                        #[cfg(feature = "test-support")]
                        if let Some((session, pause)) = &pause {
                            tokio::runtime::Handle::current().block_on(pause.pause(*session));
                        }
                        access
                            .checked(access_changed, || {
                                if cancel.is_cancelled() || closing.is_cancelled() {
                                    return Err(stopped());
                                }
                                if let Some(record) = &tracking {
                                    deadline = Some(record.start(limit, agent)?);
                                }
                                start();
                                Ok(())
                            })
                            .map_err(|error| {
                                refusal = Some(error);
                                std::io::ErrorKind::PermissionDenied.into()
                            })
                    })
                    .map(|child| (child, permit, deadline, notify))
                    .map_err(|_| refusal.unwrap_or_else(failed))
            })
            .await
            .unwrap_or_else(|_| Err(failed()));
            if record.is_some() {
                let _ = observed.await;
            }
            let (mut child, permit, deadline, notify) = spawned?;
            let pipe = child.take_stdout().ok_or_else(failed)?;
            let deadline = deadline.unwrap_or_else(|| Instant::now() + limit);
            let _ = notify.send(agent);
            let told = record.clone().filter(|_| agent);
            let job = RunningJob {
                revoked: stop,
                owner_stop,
                permit,
                record,
                delayed,
            };
            let result = collect(child, pipe, deadline, job, pool, agent).await;
            if let (Some(record), Ok(output)) = (told, &result) {
                record.tell(output.status);
            }
            let _ = done.send("exit");
            result
        });
        self.active.push(Slot {
            key: key.clone(),
            agent: None,
            stop: cancel_job,
            started: Some(started),
            worker,
        });
        Ok(key)
    }

    fn expire(&mut self) {
        let now = Instant::now();
        while self.results.front().is_some_and(|row| row.1.expires <= now) {
            self.results.pop_front();
        }
    }

    /// The answer without a result here. The exit of a job from before a stop can lack its proof.
    fn unlisted(&self, key: &Key, agent: bool) -> ServiceResult<BackgroundJob> {
        if key.owner != self.owner {
            return Err(ServiceError::not_found("background job"));
        }
        let pending = |(old, job): (&Key, &Claim)| {
            old.id == key.id && job.agent == agent && (old.owner != key.owner || self.closed())
        };
        let open = |seat: &Seat| seat.jobs.iter().any(pending);
        if self.pool.owners.lock().get(&key.owner.0).is_some_and(open) {
            return Ok(snapshot(key.id.clone(), Lookup::Unproven));
        }
        Err(self.setup_error(key, ServiceError::not_found("background job"), Some(agent)))
    }

    fn legacy_jobs(&mut self, limit: Option<usize>) -> impl Iterator<Item = (&Key, Lookup<'_>)> {
        self.expire();
        let running = self
            .active
            .iter()
            .filter(|slot| slot.agent == Some(false))
            .map(|slot| (&slot.key, Lookup::Running));
        let ended = self
            .results
            .iter()
            .filter(|(_, output)| !output.agent)
            .map(|(key, output)| (key, Lookup::Complete(output)));
        // A worker can still appear here after its admission slot returns.
        let result_limit = limit.map_or(usize::MAX, |limit| {
            limit.saturating_sub(running.clone().count())
        });
        let owner = (!self.closed()).then_some(self.owner);
        running
            .chain(ended.rev().take(result_limit))
            .filter(move |(key, _)| Some(key.owner) == owner)
    }

    fn legacy_snapshot(&mut self, key: &Key) -> ServiceResult<BackgroundJob> {
        let job = self
            .legacy_jobs(None)
            .find(|(candidate, _)| *candidate == key)
            .map(|(_, found)| snapshot(key.id.clone(), found));
        job.map_or_else(|| self.unlisted(key, false), Ok)
    }

    fn agent_snapshot(&mut self, key: &Key, stop: bool) -> ServiceResult<BackgroundJob> {
        let missing = || ServiceError::not_found("background job");
        if key.owner != self.owner {
            return Err(missing());
        }
        if self.closed() {
            return self.unlisted(key, true);
        }
        if let Some(slot) = self.active.iter().find(|slot| slot.key == *key) {
            if slot.agent != Some(true) {
                return Err(missing());
            }
            if stop {
                slot.stop.cancel();
            }
            return Ok(snapshot(key.id.clone(), Lookup::Running));
        }
        match self.lookup(key) {
            Some(Lookup::Complete(output)) if output.agent => {
                Ok(snapshot(key.id.clone(), Lookup::Complete(output)))
            }
            _ => self.unlisted(key, true),
        }
    }

    pub(super) fn lookup(&mut self, key: &Key) -> Option<Lookup<'_>> {
        if self.closed() || key.owner != self.owner {
            return None;
        }
        if self.active.iter().any(|slot| slot.key == *key) {
            return Some(Lookup::Running);
        }
        self.expire();
        self.results
            .iter()
            .find(|(candidate, _)| candidate == key)
            .map(|(_, output)| Lookup::Complete(output))
    }

    async fn change(active: &mut Vec<Slot>) -> (Key, Option<ServiceResult<Output>>) {
        poll_fn(|ctx| {
            for (index, slot) in active.iter_mut().enumerate() {
                if let Some(started) = &mut slot.started {
                    let Poll::Ready(result) = started.poll_unpin(ctx) else {
                        continue;
                    };
                    slot.started = None;
                    if let Ok(agent) = result {
                        slot.agent = Some(agent);
                        return Poll::Ready((slot.key.clone(), None));
                    }
                }
                if let Poll::Ready(result) = slot.worker.poll_unpin(ctx) {
                    let key = active.swap_remove(index).key;
                    return Poll::Ready((key, Some(result.unwrap_or_else(|_| Err(failed())))));
                }
            }
            Poll::Pending
        })
        .await
    }

    pub(super) async fn next(&mut self) -> Event {
        loop {
            let idle = self.active.is_empty();
            if !idle {
                self.expire();
            }
            let change = Self::change(&mut self.active);
            let expiry = self.results.front().map(|row| row.1.expires);
            let (key, result) = tokio::select! {
                biased;
                () = self.stop.cancelled() => break,
                () = self.pool.shutdown.cancelled() => break,
                ready = async {
                    match expiry {
                        Some(at) => timeout_at(at, change).await.ok(),
                        None => Some(change.await),
                    }
                } => match ready {
                    Some(event) => event,
                    None if idle => return Event::Expired,
                    None => continue,
                },
            };
            if self.closed() {
                break;
            }
            return match result {
                None => Event::Started(key),
                Some(Err(error)) => {
                    let error = self.setup_error(&key, error, None);
                    Event::Failed(key, error)
                }
                Some(Ok(output)) => {
                    let status = output.status;
                    let agent = output.agent;
                    let index = self
                        .results
                        .partition_point(|row| row.1.expires <= output.expires);
                    self.results.insert(index, (key.clone(), output));
                    if self.results.len() > RESULT_LIMIT {
                        self.results.pop_front();
                    }
                    self.expire();
                    if status == Status::ReapUnconfirmed {
                        Event::Unconfirmed
                    } else {
                        Event::Finished(key, status, agent)
                    }
                }
            };
        }
        self.cancel();
        while let Some(slot) = self.active.last_mut() {
            let _ = (&mut slot.worker).await;
            self.active.pop();
        }
        Event::Closed
    }
}

async fn drain(mut pipe: impl AsyncRead + Unpin, bytes: &mut Vec<u8>) -> bool {
    let mut cut = false;
    let mut chunk = [0; TAIL];
    loop {
        match pipe.read(&mut chunk).await {
            Ok(0) => return cut,
            Err(_) => return true,
            Ok(count) => {
                let excess = (bytes.len() + count).saturating_sub(KEEP);
                cut |= excess > 0;
                bytes.drain(..excess);
                bytes.extend_from_slice(&chunk[..count]);
            }
        }
    }
}

fn clip(text: &mut String) -> bool {
    let excess = text.len().saturating_sub(TAIL);
    text.drain(..cut_start(text, excess));
    redact(text);
    excess > 0
}

/// The file name of the program that runs. None when it is not certain: after an option of
/// `/usr/bin/env`, or behind an `env` that PATH finds, which can be a program of the project.
fn program_name(argv: &[String]) -> Option<String> {
    let wrapper = |arg: &str| arg == "/usr/bin/env" || arg.contains('=') && !arg.starts_with('-');
    let program = argv.iter().find(|arg| !wrapper(arg))?;
    let name = std::path::Path::new(program).file_name()?.to_str()?;
    let certain = program != "env" && !program.starts_with('-') && name.len() <= 80;
    let mut name = certain.then(|| name.to_owned())?;
    redact(&mut name);
    Some(name)
}

struct Record {
    proof: OnceLock<ExitKind>,
    cause: OnceLock<(&'static str, Option<Status>)>,
    key: Key,
    program: Option<String>,
    store: fleet_store::Store,
    hooks: Option<super::SharedHooks>,
    pool: Pool,
    changed: Arc<tokio::sync::Notify>,
}

impl Record {
    /// Tells the session how its job ended, but not after a stop that it asked for.
    /// The output is not in the text: a paired reader on the web gets the messages of a chat.
    fn tell(&self, status: Status) {
        let end = match status {
            Status::Exit(ExitKind::Success) => "exit code 0".to_owned(),
            Status::Exit(ExitKind::Code(code)) => format!("exit code {code}"),
            Status::Exit(ExitKind::Signal(signal)) => format!("signal {signal}"),
            Status::Exit(ExitKind::Unknown) => "exit code not known".to_owned(),
            Status::TimedOut => "Fleet stopped it at its time limit".to_owned(),
            Status::Stopped | Status::ReapUnconfirmed => return,
        };
        let (session, id) = (self.key.owner.0, &self.key.id);
        let program = self.program.as_deref().unwrap_or("program unknown");
        let text = format!(
            "A background command ({program}, job {id}) ended: {end}. For at most 15 minutes, \
             `fleet run background-cmd --get {id}` can show more."
        );
        if let Some(hooks) = &self.hooks {
            hooks.told(session, text, false);
        }
    }

    fn confirmed(&self) -> Option<Status> {
        let exit = *self.proof.get()?;
        let cause = self.cause.get().and_then(|pair| pair.1);
        Some(cause.unwrap_or(Status::Exit(exit)))
    }

    fn name(&self) -> String {
        format!("agent-job:{}:{}", self.key.owner.0, self.key.id)
    }

    fn apply(&self, data: serde_json::Value) -> fleet_store::WriteCmd {
        fleet_store::WriteCmd::AgentJob(self.key.owner.0, self.key.id.clone(), data)
    }

    async fn write(&self) -> ServiceResult<()> {
        let worktree = self.update(|seat| seat.worktree).ok_or_else(stopped)?;
        let intent = json!({
            "version": 1, "state": "intent", "worktree": worktree, "program": self.program,
            "since": fleet_core::Timestamp::now(), "epoch": self.key.owner.1, "run": self.pool.run,
        });
        self.store.write(self.apply(intent)).await?;
        Ok(())
    }

    async fn persist(&self, data: serde_json::Value) {
        let command = self.apply(data);
        let mut result = self.store.write(command.clone()).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        let retry = async {
            while let Err(error) = result {
                tracing::warn!(%error, job = %self.key.id, "could not save background job state");
                tokio::time::sleep(Duration::from_millis(250)).await;
                result = self.store.write(command.clone()).await;
            }
        };
        tokio::select! {
            biased;
            result = timeout_at(deadline, retry) => if result.is_err() {
                tracing::warn!(job = %self.key.id, "background job write timed out");
            },
            () = self.pool.shutdown.cancelled() => (),
        }
    }

    async fn discard(&self) {
        if let Err(error) = self
            .store
            .write(fleet_store::WriteCmd::DeleteKv(self.name()))
            .await
        {
            tracing::warn!(%error, "could not remove background job record");
        }
    }

    fn update<T>(&self, action: impl FnOnce(&mut Seat) -> T) -> Option<T> {
        let (session, epoch) = self.key.owner;
        self.pool
            .owners
            .lock()
            .get_mut(&session)
            .filter(|seat| seat.epoch == epoch)
            .map(action)
    }

    fn start(&self, limit: Duration, agent: bool) -> ServiceResult<Instant> {
        self.update(|seat| {
            seat.jobs
                .entry(self.key.clone())
                .or_insert_with(|| Claim {
                    agent,
                    program: self.program.clone(),
                    deadline: Instant::now() + limit,
                    pid: None,
                    failed: false,
                })
                .deadline
        })
        .ok_or_else(stopped)
    }

    fn started(&self, pid: u32) {
        if let Some(seat) = self.pool.owners.lock().get_mut(&self.key.owner.0)
            && let Some(job) = seat.jobs.get_mut(&self.key)
        {
            job.pid = Some(pid);
        }
        self.changed.notify_one();
    }

    fn end(&self) {
        self.pool.advance(self.key.owner.0, Some(&self.key));
    }
}

struct RunningJob {
    revoked: CancellationToken,
    owner_stop: CancellationToken,
    permit: Option<Reservation>,
    record: Option<Arc<Record>>,
    delayed: bool,
}

impl RunningJob {
    async fn wait(&self, child: &Child, pool: &Pool, deadline: Instant) -> ServiceResult<Status> {
        let cause = tokio::select! {
            biased;
            result = child.wait() => return Ok(match result {
                Ok(exit) => Status::Exit(exit.into()),
                Err(_) => Status::ReapUnconfirmed,
            }),
            () = self.revoked.cancelled() => Err(stopped()),
            () = pool.shutdown.cancelled() => Err(stopped()),
            () = tokio::time::sleep_until(deadline) => Ok(Status::TimedOut),
            () = self.owner_stop.cancelled() => Ok(Status::Stopped),
        };
        #[cfg(test)]
        if pool.simulate_reap_timeout {
            return Ok(Status::ReapUnconfirmed);
        }
        shutdown_for(child, cause, self.record.as_deref()).await
    }

    fn finish(self, child: Child, result: &ServiceResult<Status>) {
        let Self { permit, record, .. } = self;
        if matches!(result, Ok(Status::ReapUnconfirmed)) {
            tracing::warn!("background job reap unconfirmed; retaining both capacity slots");
            tokio::spawn(async move {
                let exit = child.wait().await;
                let Some(permit) = permit else { return };
                if exit.is_err() {
                    tracing::warn!("background job reap failed; forfeiting both capacity slots");
                    permit.forget();
                } else if let Some(record) = record {
                    record.end();
                }
            });
        } else if let Some(record) = record
            && permit.is_some()
        {
            record.end();
        }
    }
}

async fn shutdown_for(
    child: &Child,
    cause: ServiceResult<Status>,
    record: Option<&Record>,
) -> ServiceResult<Status> {
    let reason = record.map(|record| match &cause {
        Ok(Status::Stopped) => "stopped",
        Ok(_) => "timed_out",
        Err(_) => match record.update(|seat| seat.reason).flatten() {
            Some(reason) => reason,
            None if record.pool.shutdown.is_cancelled() => "shutdown",
            None => "closed",
        },
    });
    let mut stopped_running = false;
    let stop = || {
        stopped_running = true;
        if let Some((record, reason)) = record.zip(reason) {
            let _ = record.cause.set((reason, cause.as_ref().ok().copied()));
        }
    };
    let result = child.shutdown_with(ShutdownLadder::default(), stop).await;
    if let Ok(outcome) = result {
        if !stopped_running {
            return Ok(Status::Exit(outcome.kind()));
        }
    } else {
        let Ok(Ok(exit)) = timeout(Duration::from_millis(250), child.wait()).await else {
            return Ok(Status::ReapUnconfirmed);
        };
        if !stopped_running {
            return Ok(Status::Exit(exit.into()));
        }
    }
    cause
}

async fn collect(
    child: Child,
    pipe: tokio::process::ChildStdout,
    deadline: Instant,
    job: RunningJob,
    pool: Pool,
    agent: bool,
) -> ServiceResult<Output> {
    let mut bytes = Vec::with_capacity(KEEP);
    let (status, stdout_cut) = {
        let wait = job.wait(&child, &pool, deadline);
        let read = drain(pipe, &mut bytes);
        tokio::pin!(wait, read);
        tokio::select! {
            status = &mut wait => {
                let cut = timeout(Duration::from_millis(250), read).await.unwrap_or(true);
                (status, cut)
            }
            cut = &mut read => (wait.await, cut),
        }
    };
    let mut stdout = String::from_utf8_lossy(&bytes).into_owned();
    let mut stderr = child.stderr_tail();
    let stderr_cut = child.stderr_truncated();
    let status = if job.delayed {
        Ok(Status::ReapUnconfirmed)
    } else {
        status
    };
    let pending = job
        .record
        .clone()
        .filter(|_| status == Ok(Status::ReapUnconfirmed));
    job.finish(child, &status);
    let status = status?;
    Ok(Output {
        expires: Instant::now() + RETENTION,
        agent,
        pending,
        status,
        stdout_cut: clip(&mut stdout) || stdout_cut,
        stderr_cut: clip(&mut stderr) || stderr_cut || status == Status::ReapUnconfirmed,
        stdout,
        stderr,
    })
}

impl From<Status> for JobStatus {
    fn from(status: Status) -> Self {
        match status {
            Status::Exit(ExitKind::Success) => Self::Exited(0),
            Status::Exit(ExitKind::Code(code)) => Self::Exited(code),
            Status::Exit(ExitKind::Signal(signal)) => Self::Signaled(signal),
            Status::Exit(ExitKind::Unknown) => Self::Unknown,
            Status::TimedOut => Self::TimedOut,
            Status::Stopped => Self::Stopped,
            Status::ReapUnconfirmed => Self::ReapUnconfirmed,
        }
    }
}

fn job_status(found: Lookup<'_>) -> JobStatus {
    match found {
        Lookup::Running => JobStatus::Running,
        Lookup::Unproven => JobStatus::ReapUnconfirmed,
        Lookup::Complete(out) => out
            .pending
            .as_deref()
            .and_then(Record::confirmed)
            .unwrap_or(out.status)
            .into(),
    }
}

fn snapshot(id: String, found: Lookup<'_>) -> BackgroundJob {
    let status = job_status(found);
    let output = match found {
        Lookup::Complete(output) => Some(output),
        Lookup::Running | Lookup::Unproven => None,
    };
    let output = output.filter(|_| status != JobStatus::ReapUnconfirmed);
    BackgroundJob {
        id,
        status,
        stdout: output.map(|out| out.stdout.clone()).unwrap_or_default(),
        stderr: output.map(|out| out.stderr.clone()).unwrap_or_default(),
        stdout_cut: output.is_some_and(|out| out.stdout_cut),
        stderr_cut: output.is_some_and(|out| out.stderr_cut),
    }
}

impl SessionManager {
    async fn job_finished(self: Arc<Self>, key: Key, status: JobStatus) {
        let Key { owner, id } = key;
        let session = owner.0;
        let Ok(row) = self.get(session).await else {
            return;
        };
        if row.hidden
            || row.permission_mode != PermissionMode::FullAccess
            || self.env.jobs.current(owner).is_err()
        {
            return;
        }
        let input = TurnInput::text(format!(
            "Background job {id} finished: {status:?}. Read with fleet bg {session} --get {id}."
        ));
        self.env.bus().publish(EventBody::BackgroundJobFinished {
            session,
            project: row.project_id,
            id,
            status,
        });
        let guard = self.env.jobs.wake_guard(owner);
        let ctx = RequestCtx::internal();
        let wake = self.send_turn_with_dispatch_fence(
            &ctx,
            session,
            input,
            Provenance::System,
            Some(guard),
            None,
            true,
            None,
        );
        let _ = Box::pin(wake).await;
    }
}

#[cfg(test)]
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod tests;
