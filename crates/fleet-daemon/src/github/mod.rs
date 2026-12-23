//! Daemon-wide GitHub polling and its worktree read model.
//!
//! The driver owns the planner and the indexes it needs to react to project,
//! worktree, and status events. Listings only take an O(1) lookup in the
//! shared pull-request projection. Explicit live reads share the driver's broker.

use std::collections::{HashMap, HashSet};
use std::future::poll_fn;
use std::path::Path;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use fleet_core::model::{Project, ProjectSource, Worktree, WorktreeState, WorktreeStatus};
use fleet_core::pull_request::PullRequest;
use fleet_core::{ProjectId, WorktreeId};
use fleet_git::{GitCall, GitRunner};
use fleet_github::poller::{BranchKey, Evidence, Generation, Planner, PlannerConfig, Work};
use fleet_github::{
    AuthState, Github, GithubError, Lane, Lookup, RepoId, SweepItem, parse_github_remote,
};
use fleet_protocol::event::{EventBody, SubscriptionFilter, Topics};
use fleet_protocol::response::{GithubAuth, GithubStatus, RateLimit};
use fleet_store::{MAX_PAGE_LIMIT, Page, Store, projects};
use parking_lot::{Mutex, RwLock};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::bus::{Delivery, EventBus, Subscription};
use crate::error::{ServiceError, ServiceResult};
use crate::projects::ProjectService;
use crate::worktrees::WorktreeService;

const COMMAND_CAPACITY: usize = 64;
const MAX_IN_FLIGHT: usize = 2;
const AUTH_REFRESH_INTERVAL: Duration = Duration::from_mins(10);

/// Shared, read-only GitHub state plus commands for the one daemon driver.
#[derive(Debug, Clone)]
pub struct Service {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    github: Github,
    git: GitRunner,
    store: Store,
    bus: EventBus,
    shutdown: CancellationToken,
    projection: RwLock<Projection>,
    commands_tx: mpsc::Sender<Command>,
    commands_rx: Mutex<Option<mpsc::Receiver<Command>>>,
}

#[derive(Debug)]
struct Projection {
    repositories: HashMap<RepoId, HashSet<ProjectId>>,
    pull_requests: HashMap<WorktreeId, Box<PullRequest>>,
    status: GithubStatus,
}

#[derive(Debug)]
enum Command {
    Refresh { ids: Vec<WorktreeId> },
}

impl Service {
    /// Creates the shared GitHub service without starting I/O.
    #[must_use]
    pub fn new(
        github: Github,
        git: GitRunner,
        store: Store,
        bus: EventBus,
        shutdown: CancellationToken,
    ) -> Self {
        let (commands_tx, commands_rx) = mpsc::channel(COMMAND_CAPACITY);
        Self {
            inner: Arc::new(Inner {
                github,
                git,
                store,
                bus,
                shutdown,
                projection: RwLock::new(Projection {
                    repositories: HashMap::new(),
                    pull_requests: HashMap::new(),
                    status: GithubStatus {
                        auth: GithubAuth::NoToken,
                        tracked: 0,
                        core: None,
                        graphql: None,
                        paused_until: None,
                    },
                }),
                commands_tx,
                commands_rx: Mutex::new(Some(commands_rx)),
            }),
        }
    }

    /// Starts the sole polling driver for this daemon.
    pub fn start(&self, worktrees: Arc<WorktreeService>) {
        let Some(commands_rx) = self.inner.commands_rx.lock().take() else {
            return;
        };
        let service = self.clone();
        tokio::spawn(async move {
            Driver::new(service, worktrees, commands_rx).run().await;
        });
    }

    /// Cached PR for a worktree. This performs no I/O.
    #[must_use]
    pub fn pull_request(&self, id: WorktreeId) -> Option<Box<PullRequest>> {
        self.inner.projection.read().pull_requests.get(&id).cloned()
    }

    /// Current authentication, tracking, quota, and pause state.
    #[must_use]
    pub fn status(&self) -> GithubStatus {
        self.inner.projection.read().status.clone()
    }

    fn track_repo(&self, id: ProjectId, old: Option<RepoId>, new: Option<&RepoId>) {
        let mut projection = self.inner.projection.write();
        let repositories = &mut projection.repositories;
        if let Some(old) = old
            && let Some(ids) = repositories.get_mut(&old)
        {
            ids.remove(&id);
            if ids.is_empty() {
                repositories.remove(&old);
            }
        }
        if let Some(repo) = new {
            repositories.entry(repo.clone()).or_default().insert(id);
        }
    }

    async fn resolve_repo(&self, project: &Project) -> Option<RepoId> {
        if !project.is_ready() {
            return None;
        }
        match &project.source {
            ProjectSource::Remote { url } => parse_github_remote(url),
            ProjectSource::Local { path } => resolve_local_repo(&self.inner.git, path).await,
        }
    }

    /// Requests an interactive refresh without waiting for GitHub. A full or
    /// stopped driver drops this hint; normal polling still refreshes state.
    pub fn refresh(&self, ids: &[WorktreeId]) {
        let _ = self
            .inner
            .commands_tx
            .try_send(Command::Refresh { ids: ids.to_vec() });
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ReadScope {
    service: Service,
    projects: Arc<ProjectService>,
    repo: RepoId,
    project: Option<ProjectId>,
    generation: Option<u64>,
}

impl ReadScope {
    pub(crate) fn new(
        service: Service,
        projects: Arc<ProjectService>,
        repo: &str,
    ) -> ServiceResult<Self> {
        let (owner, name) = fleet_core::pull_request::github_repo_parts(repo)
            .ok_or_else(|| ServiceError::invalid("expected OWNER/REPO"))?;
        Ok(Self {
            service,
            projects,
            repo: RepoId::new(owner, name),
            project: None,
            generation: None,
        })
    }

    pub(crate) async fn bind(&mut self) -> ServiceResult<()> {
        let candidates = self
            .service
            .inner
            .projection
            .read()
            .repositories
            .get(&self.repo)
            .cloned()
            .unwrap_or_default();
        for &id in &candidates {
            if self.tracked(id).await? {
                self.project = Some(id);
                return Ok(());
            }
        }
        let projects = load_projects(&self.service.inner.store)
            .await
            .map_err(|_| ServiceError::unavailable("cannot read GitHub projects"))?;
        for project in projects {
            if !candidates.contains(&project.id)
                && self.service.resolve_repo(&project).await.as_ref() == Some(&self.repo)
            {
                self.project = Some(project.id);
                return Ok(());
            }
        }
        Err(ServiceError::not_found("tracked GitHub repository"))
    }

    async fn tracked(&self, id: ProjectId) -> ServiceResult<bool> {
        let project = self
            .service
            .inner
            .store
            .read(move |conn| projects::get(conn, id))
            .await
            .map_err(|_| ServiceError::unavailable("cannot read GitHub project"))?;
        let Some(project) = project else {
            return Ok(false);
        };
        Ok(self.service.resolve_repo(&project).await.as_ref() == Some(&self.repo))
    }

    pub(crate) fn credentials_current(&self) -> bool {
        self.generation
            .is_none_or(|generation| generation == self.service.inner.github.generation())
    }

    pub(crate) async fn while_tracked<T>(
        &self,
        mut attempt: impl FnMut(&mut Context<'_>) -> Poll<ServiceResult<T>>,
    ) -> ServiceResult<T> {
        let Some(id) = self.project else {
            return poll_fn(attempt).await;
        };
        loop {
            let mut lock = Some(self.projects.lock_source(id).await);
            if !self.tracked(id).await? {
                return Err(ServiceError::not_found("tracked GitHub repository"));
            }
            let outcome = poll_fn(|cx| {
                let Some(_held) = lock.take() else {
                    return Poll::Ready(None);
                };
                attempt(cx).map(Some)
            })
            .await;
            if let Some(result) = outcome {
                return result;
            }
        }
    }

    pub(crate) async fn view(
        &mut self,
        number: i32,
        fields: &[String],
    ) -> ServiceResult<fleet_protocol::response::GithubRead> {
        use fleet_protocol::response::GithubRead;
        if self.project.is_none() || !self.credentials_current() {
            return Err(ServiceError::not_found("tracked GitHub repository"));
        }
        let broker = &self.service.inner.github;
        let response = broker.pr_view(&self.repo, number, fields).await;
        self.generation = Some(broker.generation());
        match response {
            Ok((generation, fields)) => {
                self.generation = Some(generation);
                Ok(GithubRead::View { fields })
            }
            Err(GithubError::RateLimited { retry_at, .. }) => Ok(GithubRead::Quota { retry_at }),
            Err(GithubError::HeadChanged) => Ok(GithubRead::HeadChanged),
            Err(_) => Err(ServiceError::unavailable(
                "cannot read the GitHub pull request",
            )),
        }
    }
}

#[derive(Debug)]
enum Completed {
    Gate {
        repo: RepoId,
        page: u32,
        generation: Generation,
        result: Result<fleet_github::GatePage, GithubError>,
    },
    Sweep {
        items: Vec<(BranchKey, Generation)>,
        results: Vec<Result<Lookup, GithubError>>,
    },
    LookupOwned {
        key: BranchKey,
        generation: Generation,
        result: Box<Result<Lookup, GithubError>>,
    },
    Auth(AuthState),
}

#[derive(Debug)]
struct Driver {
    service: Service,
    worktrees: Arc<WorktreeService>,
    commands_rx: mpsc::Receiver<Command>,
    results_tx: mpsc::Sender<Completed>,
    results_rx: mpsc::Receiver<Completed>,
    // Dropping the set aborts every request and auth check on shutdown.
    tasks: JoinSet<()>,
    in_flight: usize,
    gates_in_flight: usize,
    auth_in_flight: bool,
    auth_recheck: bool,
    planner: Planner,
    projects: HashMap<ProjectId, Option<RepoId>>,
    project_worktrees: HashMap<ProjectId, HashSet<WorktreeId>>,
    worktrees_by_id: HashMap<WorktreeId, WorktreeTrack>,
    branch_worktrees: HashMap<BranchKey, BranchTrack>,
    worktree_branch: HashMap<WorktreeId, BranchKey>,
    auth: Option<AuthState>,
    last_auth_check: Option<Instant>,
    next_auth_refresh: Option<Instant>,
    next_snapshot_retry: Option<Instant>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WorktreeTrack {
    row: Worktree,
    status: Option<WorktreeStatus>,
}

#[derive(Debug)]
struct BranchTrack {
    worktrees: HashSet<WorktreeId>,
    upstream_count: usize,
    pull_request: Option<PullRequest>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BranchMemberChange {
    inserted: bool,
    first_member: bool,
    evidence_changed: bool,
    evidence: bool,
}

impl BranchTrack {
    fn add_member(&mut self, id: WorktreeId, upstream: bool) -> BranchMemberChange {
        let first_member = self.worktrees.is_empty();
        let was_observed = self.upstream_count > 0;
        let inserted = self.worktrees.insert(id);
        if inserted && upstream {
            self.upstream_count += 1;
        }
        let evidence = self.upstream_count > 0;
        BranchMemberChange {
            inserted,
            first_member,
            evidence_changed: was_observed != evidence,
            evidence,
        }
    }
}

impl Driver {
    fn new(
        service: Service,
        worktrees: Arc<WorktreeService>,
        commands_rx: mpsc::Receiver<Command>,
    ) -> Self {
        // Two work completions and one auth check can be pending at once.
        let (results_tx, results_rx) = mpsc::channel(MAX_IN_FLIGHT + 1);
        Self {
            service,
            worktrees,
            commands_rx,
            results_tx,
            results_rx,
            tasks: JoinSet::new(),
            in_flight: 0,
            gates_in_flight: 0,
            auth_in_flight: false,
            auth_recheck: false,
            planner: Planner::new(PlannerConfig::default()),
            projects: HashMap::new(),
            project_worktrees: HashMap::new(),
            worktrees_by_id: HashMap::new(),
            branch_worktrees: HashMap::new(),
            worktree_branch: HashMap::new(),
            auth: None,
            last_auth_check: None,
            next_auth_refresh: None,
            next_snapshot_retry: None,
        }
    }

    async fn run(mut self) {
        // Register before the initial reads. Events that race the snapshot are
        // replayed from this bounded subscription and applied after it.
        let Some(subscription) = self.subscribe() else {
            tracing::error!("GitHub poller could not subscribe to the daemon event bus");
            return;
        };
        self.start_auth_check();
        self.run_loop(subscription).await;
    }

    async fn run_loop(mut self, mut subscription: Subscription) {
        loop {
            if self.service.inner.shutdown.is_cancelled() {
                return;
            }
            while let Some(result) = self.tasks.try_join_next() {
                if let Err(error) = result {
                    tracing::error!(
                        cancelled = error.is_cancelled(),
                        "GitHub task stopped unexpectedly"
                    );
                    return;
                }
            }

            tokio::select! {
                biased;
                () = self.service.inner.shutdown.cancelled() => return,
                () = wait_until(self.next_auth_refresh) => {
                    self.start_auth_check();
                    continue;
                }
                command = self.commands_rx.recv() => {
                    let Some(command) = command else { return; };
                    self.handle_command(command);
                }
                delivery = subscription.next() => {
                    let Some(next) = self.handle_delivery(delivery, subscription).await else {
                        return;
                    };
                    subscription = next;
                }
                result = self.results_rx.recv() => {
                    let Some(result) = result else { return; };
                    if !self.handle_result(result).await { return; }
                }
                () = std::future::ready(()) => {}
            }

            // A gate selected first can invalidate branch generations. Apply
            // it before selecting a sweep, so bootstrap reads stay current.
            let can_dispatch = self.auth == Some(AuthState::Ready)
                && self.in_flight < MAX_IN_FLIGHT
                && self.gates_in_flight == 0;
            let work = if can_dispatch {
                let github = &self.service.inner.github;
                self.planner
                    .next_work(Instant::now(), |lane, resource| github.pace(lane, resource))
            } else {
                None
            };
            if let Some(work) = work {
                self.start_work(work);
                continue;
            }

            let poll_wake = can_dispatch.then(|| self.planner.next_wake()).flatten();
            let auth_wake = self.next_auth_refresh;
            let snapshot_wake = self.next_snapshot_retry;

            tokio::select! {
                biased;
                () = self.service.inner.shutdown.cancelled() => return,
                () = wait_until(auth_wake) => self.start_auth_check(),
                command = self.commands_rx.recv() => {
                    let Some(command) = command else { return; };
                    self.handle_command(command);
                }
                delivery = subscription.next() => {
                    let Some(next) = self.handle_delivery(delivery, subscription).await else {
                        return;
                    };
                    subscription = next;
                }
                result = self.results_rx.recv() => {
                    let Some(result) = result else { return; };
                    if !self.handle_result(result).await { return; }
                }
                () = wait_until(poll_wake) => {}
                () = wait_until(snapshot_wake) => {
                    match self.load_snapshot_until_shutdown().await {
                        Some(false) => {
                            self.next_snapshot_retry =
                                Some(Instant::now() + Duration::from_secs(1));
                        }
                        Some(true) => {}
                        None => return,
                    }
                }
            }
        }
    }

    fn subscribe(&self) -> Option<Subscription> {
        match self.service.inner.bus.subscribe(
            SubscriptionFilter {
                topics: Topics {
                    sessions: false,
                    projects: true,
                    worktrees: true,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
        ) {
            Ok(subscription) => Some(subscription),
            Err(error) => {
                tracing::warn!(reason = ?error.0, "GitHub poller subscription needs a fresh snapshot");
                None
            }
        }
    }

    async fn handle_delivery(
        &mut self,
        delivery: Option<Delivery>,
        subscription: Subscription,
    ) -> Option<Subscription> {
        match delivery {
            Some(Delivery::Event(event)) => {
                let shutdown = self.service.inner.shutdown.clone();
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return None,
                    () = self.handle_event(&event.body) => (),
                }
                Some(subscription)
            }
            Some(Delivery::Deltas { .. }) => Some(subscription),
            Some(Delivery::Lagged) | None => {
                let subscription = self.subscribe()?;
                if self.auth == Some(AuthState::Ready) {
                    match self.load_snapshot_until_shutdown().await {
                        Some(false) => {
                            self.next_snapshot_retry =
                                Some(Instant::now() + Duration::from_secs(1));
                        }
                        Some(true) => {}
                        None => return None,
                    }
                }
                Some(subscription)
            }
        }
    }

    fn start_work(&mut self, work: Work) {
        self.in_flight += 1;
        if matches!(work, Work::Gate { .. }) {
            self.gates_in_flight += 1;
        }
        let github = self.service.inner.github.clone();
        let results = self.results_tx.clone();
        self.tasks.spawn(async move {
            let completed = match work {
                Work::Gate {
                    repo,
                    page,
                    generation,
                } => {
                    let result = github.gate(&repo, page, Lane::Background).await;
                    Completed::Gate {
                        repo,
                        page,
                        generation,
                        result,
                    }
                }
                Work::Sweep { lane, items } => {
                    let request_items: Vec<SweepItem> = items
                        .iter()
                        .map(|(key, _)| SweepItem {
                            repo: key.repo.clone(),
                            branch: key.branch.clone(),
                        })
                        .collect();
                    let results = github.sweep(&request_items, lane).await;
                    Completed::Sweep { items, results }
                }
                Work::LookupOwned { key, r#gen, lane } => {
                    let result = github
                        .lookup_owned(&key.repo, &key.branch, lane)
                        .await
                        .map(|pr| pr.map_or(Lookup::NoPr, Lookup::Found));
                    Completed::LookupOwned {
                        key,
                        generation: r#gen,
                        result: Box::new(result),
                    }
                }
            };
            let _ = results.send(completed).await;
        });
    }

    fn start_auth_check(&mut self) {
        if self.auth_in_flight {
            self.auth_recheck = true;
            return;
        }
        self.auth_in_flight = true;
        self.next_auth_refresh = None;
        let github = self.service.inner.github.clone();
        let results = self.results_tx.clone();
        self.tasks.spawn(async move {
            let auth = github.auth().await;
            let _ = results.send(Completed::Auth(auth)).await;
        });
    }

    async fn handle_result(&mut self, completed: Completed) -> bool {
        if !matches!(completed, Completed::Auth(_)) {
            self.in_flight -= 1;
        }
        match completed {
            Completed::Gate {
                repo,
                page,
                generation,
                result,
            } => {
                self.gates_in_flight -= 1;
                if matches!(result, Err(GithubError::NotAuthenticated)) {
                    self.start_auth_check();
                }
                self.planner
                    .on_gate(&repo, page, generation, result, Instant::now());
            }
            Completed::Sweep { items, results } => {
                if results
                    .iter()
                    .any(|result| matches!(result, Err(GithubError::NotAuthenticated)))
                {
                    self.start_auth_check();
                }
                for ((key, generation), result) in items.into_iter().zip(results) {
                    if let Some(change) =
                        self.planner
                            .on_lookup(&key, generation, result, Instant::now())
                    {
                        self.apply_change(&change);
                    }
                }
            }
            Completed::LookupOwned {
                key,
                generation,
                result,
            } => {
                if matches!(result.as_ref(), Err(GithubError::NotAuthenticated)) {
                    self.start_auth_check();
                }
                if let Some(change) =
                    self.planner
                        .on_lookup(&key, generation, *result, Instant::now())
                {
                    self.apply_change(&change);
                }
            }
            Completed::Auth(auth) => {
                self.auth_in_flight = false;
                let recheck = std::mem::take(&mut self.auth_recheck);
                // A request may reject auth after this check read Ready but
                // before its completion reached us. Do not accept that answer.
                if recheck && auth == AuthState::Ready {
                    self.start_auth_check();
                    return true;
                }
                let became_ready = self.change_auth(auth);
                if recheck {
                    self.start_auth_check();
                }
                if became_ready {
                    match self.load_snapshot_until_shutdown().await {
                        Some(false) => {
                            self.next_snapshot_retry =
                                Some(Instant::now() + Duration::from_secs(1));
                        }
                        Some(true) => {}
                        None => return false,
                    }
                }
            }
        }
        self.refresh_projection_status();
        true
    }

    fn handle_command(&mut self, command: Command) {
        match command {
            Command::Refresh { ids } => {
                if self.auth == Some(AuthState::Ready) {
                    let now = Instant::now();
                    for id in ids {
                        if let Some(key) = self.worktree_branch.get(&id) {
                            self.planner.refresh(key, now);
                        }
                    }
                }
            }
        }
    }

    async fn handle_event(&mut self, event: &EventBody) {
        match event {
            // Removals also clean cached projections after auth is lost. These
            // paths touch only the explicitly removed project/worktree.
            EventBody::ProjectRemoved { id } => self.remove_project(*id),
            EventBody::WorktreeRemoved { id, project } => self.remove_worktree(*id, *project),
            EventBody::ProjectUpserted(project) if self.auth == Some(AuthState::Ready) => {
                self.upsert_project(project.clone()).await;
            }
            EventBody::WorktreeUpserted(row) if self.auth == Some(AuthState::Ready) => {
                let status = self
                    .worktrees_by_id
                    .get(&row.id)
                    .and_then(|entry| {
                        status_for_row_branch(&entry.row.branch, &row.branch, entry.status.as_ref())
                    })
                    .or_else(|| {
                        self.worktrees.status(row.id).filter(|status| {
                            status.checked_out_branch() == Some(row.branch.as_str())
                        })
                    });
                self.upsert_worktree(row.clone(), status);
            }
            EventBody::WorktreeStatus {
                id,
                project,
                status,
            } if self.auth == Some(AuthState::Ready) => {
                if let Some(entry) = self.worktrees_by_id.get(id) {
                    let mut row = entry.row.clone();
                    row.project_id = *project;
                    self.upsert_worktree(row, Some(status.clone()));
                }
            }
            _ => {}
        }
    }

    async fn load_snapshot(&mut self) -> bool {
        if self.auth != Some(AuthState::Ready) {
            self.next_snapshot_retry = None;
            return true;
        }
        let projects = match load_projects(&self.service.inner.store).await {
            Ok(projects) => projects,
            Err(error) => {
                tracing::warn!(error = %error, "GitHub poller could not read its project snapshot");
                return false;
            }
        };
        let entries = match self.worktrees.github_snapshot().await {
            Ok(entries) => entries,
            Err(error) => {
                tracing::warn!(error = %error, "GitHub poller could not read its worktree snapshot");
                return false;
            }
        };

        let project_ids: HashSet<ProjectId> = projects.iter().map(|project| project.id).collect();
        let removed_projects: Vec<ProjectId> = self
            .projects
            .keys()
            .filter(|id| !project_ids.contains(id))
            .copied()
            .collect();
        for id in removed_projects {
            self.remove_project(id);
        }
        for project in projects {
            self.upsert_project(project).await;
        }

        let worktree_ids: HashSet<WorktreeId> =
            entries.iter().map(|entry| entry.worktree.id).collect();
        for entry in entries {
            self.upsert_worktree(entry.worktree, entry.status);
        }
        let removed_worktrees: Vec<(WorktreeId, ProjectId)> = self
            .worktrees_by_id
            .iter()
            .filter(|(id, _)| !worktree_ids.contains(id))
            .map(|(id, entry)| (*id, entry.row.project_id))
            .collect();
        for (id, project) in removed_worktrees {
            self.remove_worktree(id, project);
        }
        self.next_snapshot_retry = None;
        self.refresh_projection_status();
        true
    }

    async fn load_snapshot_until_shutdown(&mut self) -> Option<bool> {
        let shutdown = self.service.inner.shutdown.clone();
        tokio::select! {
            biased;
            () = shutdown.cancelled() => None,
            loaded = self.load_snapshot() => Some(loaded),
        }
    }

    async fn upsert_project(&mut self, project: Project) {
        let repo = self.service.resolve_repo(&project).await;
        let id = project.id;
        let previous = self.projects.insert(id, repo.clone());
        if previous.as_ref() != Some(&repo) {
            self.service
                .track_repo(id, previous.flatten(), repo.as_ref());
            let ids: Vec<WorktreeId> = self
                .project_worktrees
                .get(&id)
                .into_iter()
                .flat_map(|members| members.iter().copied())
                .collect();
            for worktree in ids {
                if let Some(entry) = self.worktrees_by_id.get(&worktree).cloned() {
                    self.upsert_worktree(entry.row, entry.status);
                }
            }
        }
        self.refresh_projection_status();
    }

    fn remove_project(&mut self, id: ProjectId) {
        self.service
            .track_repo(id, self.projects.remove(&id).flatten(), None);
        let worktrees: Vec<WorktreeId> = self
            .project_worktrees
            .get(&id)
            .into_iter()
            .flat_map(|members| members.iter().copied())
            .collect();
        for worktree in worktrees {
            if let Some(entry) = self.worktrees_by_id.get(&worktree).cloned() {
                self.upsert_worktree(entry.row, entry.status);
            }
        }
        self.project_worktrees.remove(&id);
        self.refresh_projection_status();
    }

    fn upsert_worktree(&mut self, row: Worktree, status: Option<WorktreeStatus>) {
        let id = row.id;
        let project = row.project_id;
        let previous = self.worktrees_by_id.get(&id).cloned();
        let old_key = self.worktree_branch.get(&id).cloned();
        let new_key = self.branch_key(&row, status.as_ref());
        let old_upstream = previous
            .as_ref()
            .and_then(|entry| entry.status.as_ref())
            .is_some_and(|status| status.upstream.is_some());
        let new_upstream = status
            .as_ref()
            .is_some_and(|status| status.upstream.is_some());
        let local_push = previous
            .as_ref()
            .is_some_and(|entry| local_push_signal(entry.status.as_ref(), status.as_ref()));

        if let Some(previous) = &previous
            && previous.row.project_id != row.project_id
        {
            let old_project = previous.row.project_id;
            let no_members = self
                .project_worktrees
                .get_mut(&old_project)
                .is_some_and(|ids| {
                    ids.remove(&id);
                    ids.is_empty()
                });
            if no_members {
                self.project_worktrees.remove(&old_project);
            }
        }
        self.project_worktrees
            .entry(row.project_id)
            .or_default()
            .insert(id);
        self.worktrees_by_id
            .insert(id, WorktreeTrack { row, status });

        if old_key != new_key {
            self.set_worktree_pull_request(id, project, None);
            if let Some(key) = &old_key {
                self.remove_branch_member(key, id, old_upstream);
            }
            if let Some(key) = &new_key {
                self.add_branch_member(key.clone(), id, new_upstream);
            }
        } else if let Some(key) = &new_key {
            if local_push && self.auth == Some(AuthState::Ready) {
                self.planner.local_push(key, Instant::now());
            }
            if old_upstream != new_upstream {
                self.change_branch_evidence(key, id, old_upstream, new_upstream);
            }
        }

        if let Some(key) = new_key {
            self.worktree_branch.insert(id, key.clone());
            let pull_request = self
                .branch_worktrees
                .get(&key)
                .and_then(|branch| branch.pull_request.clone());
            self.set_worktree_pull_request(id, project, pull_request);
        } else {
            self.worktree_branch.remove(&id);
            self.set_worktree_pull_request(id, project, None);
        }
        self.refresh_projection_status();
    }

    fn branch_key(&self, row: &Worktree, status: Option<&WorktreeStatus>) -> Option<BranchKey> {
        if !matches!(row.state, WorktreeState::Ready) {
            return None;
        }
        let repo = self.projects.get(&row.project_id)?.clone()?;
        let branch = checked_out_branch(&row.branch, status)?;
        Some(BranchKey::new(repo, branch))
    }

    fn add_branch_member(&mut self, key: BranchKey, id: WorktreeId, upstream: bool) {
        let branch = self
            .branch_worktrees
            .entry(key.clone())
            .or_insert_with(|| BranchTrack {
                worktrees: HashSet::new(),
                upstream_count: 0,
                pull_request: None,
            });
        let change = branch.add_member(id, upstream);
        if self.auth == Some(AuthState::Ready) && (change.first_member || change.evidence_changed) {
            self.planner.track(
                key.clone(),
                Evidence {
                    upstream: change.evidence,
                },
                Instant::now(),
            );
        }
        self.worktree_branch.insert(id, key);
    }

    fn remove_branch_member(&mut self, key: &BranchKey, id: WorktreeId, upstream: bool) {
        let Some(branch) = self.branch_worktrees.get_mut(key) else {
            return;
        };
        let old_evidence = branch.upstream_count > 0;
        let removed = branch.worktrees.remove(&id);
        if removed && upstream {
            branch.upstream_count = branch.upstream_count.saturating_sub(1);
        }
        let empty = branch.worktrees.is_empty();
        let evidence = branch.upstream_count > 0;
        if empty {
            self.branch_worktrees.remove(key);
            self.planner.untrack(key);
        } else if old_evidence != evidence && self.auth == Some(AuthState::Ready) {
            self.planner
                .track(key.clone(), Evidence { upstream: evidence }, Instant::now());
        }
        self.worktree_branch.remove(&id);
    }

    fn change_branch_evidence(
        &mut self,
        key: &BranchKey,
        id: WorktreeId,
        old_upstream: bool,
        new_upstream: bool,
    ) {
        let Some(branch) = self.branch_worktrees.get_mut(key) else {
            return;
        };
        let old_evidence = branch.upstream_count > 0;
        if old_upstream != new_upstream {
            if new_upstream {
                branch.upstream_count += 1;
            } else {
                branch.upstream_count = branch.upstream_count.saturating_sub(1);
            }
        }
        let evidence = branch.upstream_count > 0;
        if old_evidence != evidence && self.auth == Some(AuthState::Ready) {
            self.planner
                .track(key.clone(), Evidence { upstream: evidence }, Instant::now());
        }
        self.worktree_branch.insert(id, key.clone());
    }

    fn remove_worktree(&mut self, id: WorktreeId, project: ProjectId) {
        let previous = self.worktrees_by_id.remove(&id);
        if let Some(previous) = &previous {
            let project_id = previous.row.project_id;
            let no_members = if let Some(members) = self.project_worktrees.get_mut(&project_id) {
                members.remove(&id);
                members.is_empty()
            } else {
                false
            };
            if no_members {
                self.project_worktrees.remove(&project_id);
            }
            if let Some(key) = self.worktree_branch.get(&id).cloned() {
                let upstream = previous
                    .status
                    .as_ref()
                    .is_some_and(|status| status.upstream.is_some());
                self.remove_branch_member(&key, id, upstream);
            }
        }
        self.worktree_branch.remove(&id);
        self.set_worktree_pull_request(id, project, None);
        self.refresh_projection_status();
    }

    fn apply_change(&mut self, change: &fleet_github::poller::Change) {
        let Some(branch) = self.branch_worktrees.get_mut(&change.key) else {
            return;
        };
        branch.pull_request.clone_from(&change.pull_request);
        let members: Vec<WorktreeId> = branch.worktrees.iter().copied().collect();
        for id in members {
            if self.worktree_branch.get(&id) != Some(&change.key) {
                continue;
            }
            let Some(project) = self
                .worktrees_by_id
                .get(&id)
                .map(|entry| entry.row.project_id)
            else {
                continue;
            };
            self.set_worktree_pull_request(id, project, change.pull_request.clone());
        }
    }

    fn set_worktree_pull_request(
        &self,
        id: WorktreeId,
        project: ProjectId,
        pull_request: Option<PullRequest>,
    ) {
        let changed = {
            let mut projection = self.service.inner.projection.write();
            let previous = projection.pull_requests.get(&id);
            if previous.is_some_and(|previous| Some(previous.as_ref()) == pull_request.as_ref())
                || (previous.is_none() && pull_request.is_none())
            {
                false
            } else {
                match &pull_request {
                    Some(pull_request) => {
                        projection
                            .pull_requests
                            .insert(id, Box::new(pull_request.clone()));
                    }
                    None => {
                        projection.pull_requests.remove(&id);
                    }
                }
                true
            }
        };
        if changed {
            self.service
                .inner
                .bus
                .publish(EventBody::WorktreePullRequest {
                    id,
                    project,
                    pull_request: pull_request.map(Box::new),
                });
        }
    }

    fn change_auth(&mut self, auth: AuthState) -> bool {
        let now = Instant::now();
        let previous = self.auth.replace(auth);
        if previous != Some(auth) {
            // Drop aborts old requests, including broker admission/rate-limit
            // waits. Replace the inbox too: an already queued old completion
            // must not release a slot belonging to the new auth state.
            self.tasks = JoinSet::new();
            (self.results_tx, self.results_rx) = mpsc::channel(MAX_IN_FLIGHT + 1);
            self.in_flight = 0;
            self.gates_in_flight = 0;
            self.auth_in_flight = false;
            self.auth_recheck = false;
            self.planner.auth_changed(now);
            tracing::info!(auth = ?auth, "GitHub poller authentication changed");
            if auth == AuthState::Ready {
                self.activate_branches();
            } else {
                self.next_snapshot_retry = None;
                let shown =
                    std::mem::take(&mut self.service.inner.projection.write().pull_requests);
                for (id, _) in shown {
                    if let Some(key) = self.worktree_branch.get(&id)
                        && let Some(branch) = self.branch_worktrees.get_mut(key)
                    {
                        branch.pull_request = None;
                    }
                    if let Some(entry) = self.worktrees_by_id.get(&id) {
                        self.service
                            .inner
                            .bus
                            .publish(EventBody::WorktreePullRequest {
                                id,
                                project: entry.row.project_id,
                                pull_request: None,
                            });
                    }
                }
            }
        }
        self.last_auth_check = Some(now);
        self.update_auth_deadline();
        self.refresh_projection_status();
        previous != Some(AuthState::Ready) && auth == AuthState::Ready
    }

    fn activate_branches(&mut self) {
        if self.auth != Some(AuthState::Ready) {
            return;
        }
        let now = Instant::now();
        let mut keys: Vec<BranchKey> = self.branch_worktrees.keys().cloned().collect();
        keys.sort_by(|left, right| {
            left.repo
                .owner
                .cmp(&right.repo.owner)
                .then_with(|| left.repo.name.cmp(&right.repo.name))
                .then_with(|| left.branch.cmp(&right.branch))
        });
        for key in keys {
            let upstream = self
                .branch_worktrees
                .get(&key)
                .is_some_and(|branch| branch.upstream_count > 0);
            // Forget the old answer without resetting generation counters:
            // responses from before auth loss may still be in flight.
            self.planner.untrack(&key);
            self.planner.track(key, Evidence { upstream }, now);
        }
    }

    fn update_auth_deadline(&mut self) {
        self.next_auth_refresh = self
            .last_auth_check
            .filter(|_| !self.auth_in_flight)
            .and_then(|checked_at| {
                auth_refresh_deadline(self.auth, self.branch_worktrees.len(), checked_at)
            });
    }

    fn refresh_projection_status(&mut self) {
        let quota = self.service.inner.github.quota();
        let core = rate_limit(quota.core);
        let graphql = rate_limit(quota.graphql);
        let paused_until = [quota.core.paused_until, quota.graphql.paused_until]
            .into_iter()
            .flatten()
            .max();
        let mut projection = self.service.inner.projection.write();
        projection.status.auth = match self.auth.unwrap_or(AuthState::NoToken) {
            AuthState::Ready => GithubAuth::Ready,
            AuthState::NoToken => GithubAuth::NoToken,
            AuthState::Rejected => GithubAuth::Rejected,
        };
        projection.status.tracked = u32::try_from(self.branch_worktrees.len()).unwrap_or(u32::MAX);
        projection.status.core = core;
        projection.status.graphql = graphql;
        projection.status.paused_until = paused_until;
        drop(projection);
        self.update_auth_deadline();
    }
}

fn checked_out_branch<'a>(
    row_branch: &'a str,
    status: Option<&'a WorktreeStatus>,
) -> Option<&'a str> {
    let branch = match status {
        Some(status) => status.checked_out_branch()?,
        None => row_branch,
    };
    (branch != "(detached)").then_some(branch)
}

async fn resolve_local_repo(git: &GitRunner, path: &Path) -> Option<RepoId> {
    let output = git
        .run(
            GitCall::new(["config", "--get", "remote.origin.url"])
                .cwd(path)
                .check(false),
        )
        .await
        .ok()?;
    (output.code == 0)
        .then(|| output.stdout_trimmed())
        .and_then(|url| parse_github_remote(&url))
}

fn status_for_row_branch(
    previous_branch: &str,
    current_branch: &str,
    status: Option<&WorktreeStatus>,
) -> Option<WorktreeStatus> {
    status
        .filter(|status| {
            previous_branch == current_branch || status.checked_out_branch() == Some(current_branch)
        })
        .cloned()
}

fn local_push_signal(previous: Option<&WorktreeStatus>, current: Option<&WorktreeStatus>) -> bool {
    let Some(current) = current else {
        return false;
    };
    let upstream_appeared = previous
        .and_then(|previous| previous.upstream.as_ref())
        .is_none()
        && current.upstream.is_some();
    let pushed_ahead_commits = previous.is_some_and(|previous| previous.ahead > 0)
        && current.ahead == 0
        && current.upstream.is_some();
    upstream_appeared || pushed_ahead_commits
}

fn rate_limit(quota: fleet_github::ResourceQuota) -> Option<RateLimit> {
    Some(RateLimit {
        limit: u32::try_from(quota.limit?).unwrap_or(u32::MAX),
        remaining: u32::try_from(quota.remaining?).unwrap_or(u32::MAX),
        reset_at: quota.reset?,
    })
}

async fn load_projects(store: &Store) -> Result<Vec<Project>, fleet_store::StoreError> {
    store
        .read(|conn| {
            let mut rows = Vec::new();
            let mut cursor = None;
            loop {
                let page = projects::list(
                    conn,
                    &Page {
                        after: cursor.take(),
                        limit: MAX_PAGE_LIMIT,
                    },
                )?;
                rows.extend(page.rows);
                match page.next {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            Ok(rows)
        })
        .await
}

async fn wait_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
        None => std::future::pending().await,
    }
}

fn auth_refresh_deadline(
    auth: Option<AuthState>,
    tracked_branches: usize,
    checked_at: Instant,
) -> Option<Instant> {
    match auth {
        Some(AuthState::Ready) if tracked_branches > 0 => {
            checked_at.checked_add(AUTH_REFRESH_INTERVAL)
        }
        Some(AuthState::NoToken | AuthState::Rejected) => {
            checked_at.checked_add(AUTH_REFRESH_INTERVAL)
        }
        Some(AuthState::Ready) | None => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::test_tempdir as tempfile;

    use super::*;

    pub(crate) mod inflight;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    struct SwitchToken(
        Mutex<fleet_github::StaticToken>,
        std::sync::atomic::AtomicUsize,
    );

    #[async_trait::async_trait]
    impl fleet_github::TokenSource for SwitchToken {
        async fn token(&self) -> Result<Option<fleet_github::Token>, fleet_github::AuthError> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let source = self.0.lock().clone();
            fleet_github::TokenSource::token(&source).await
        }
    }

    type Fixture = (
        tempfile::TempDir,
        Arc<crate::Kernel>,
        Driver,
        Worktree,
        Arc<SwitchToken>,
    );

    async fn driver_fixture() -> TestResult<Fixture> {
        driver_fixture_with_config(fleet_github::Config {
            api_base: "http://127.0.0.1:9".into(),
            graphql_url: "http://127.0.0.1:9/graphql".into(),
            ..Default::default()
        })
        .await
    }

    fn test_project(home: &Path, source: ProjectSource) -> TestResult<Project> {
        Ok(Project {
            id: ProjectId::new(),
            slug: fleet_core::Slug::parse("pr-review").ok_or("invalid fixture slug")?,
            name: "PR review".into(),
            source,
            mirror_path: home.join("mirror.git"),
            default_branch: "main".into(),
            local_repo: None,
            state: fleet_core::model::ProjectState::Ready,
            created_at: fleet_core::Timestamp::now(),
            rank: None,
            reuse: fleet_core::model::WorktreeReuse::default(),
        })
    }

    async fn test_kernel(
        mut github: fleet_github::Config,
        initial: Option<fleet_github::Token>,
    ) -> TestResult<(tempfile::TempDir, Arc<crate::Kernel>, Arc<SwitchToken>)> {
        github.token_cache = Duration::ZERO;
        let home = tempfile::tempdir()?;
        let token = Arc::new(SwitchToken(
            Mutex::new(fleet_github::StaticToken(initial)),
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let kernel = crate::Kernel::open_with_github(
            crate::Paths::new(home.path()),
            crate::DaemonConfig {
                canopy_roots: Some(Vec::new()),
                ..Default::default()
            },
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::default(),
            github,
            token.clone(),
        )
        .await?;
        // No indexed worktrees exist, so the background driver stays idle.
        kernel.worktrees.github_snapshot().await?;
        Ok((home, kernel, token))
    }

    async fn driver_fixture_with_config(github: fleet_github::Config) -> TestResult<Fixture> {
        let (home, kernel, token) = test_kernel(
            github,
            Some(fleet_github::Token::new("synthetic-review-token")),
        )
        .await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while kernel.deps.github.status().auth != GithubAuth::Ready {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let project = test_project(
            home.path(),
            ProjectSource::Remote {
                url: "https://github.com/acme/widgets.git".into(),
            },
        )?;
        let row = Worktree {
            pinned: false,
            base_branch: None,
            id: WorktreeId::new(),
            project_id: project.id,
            slug: fleet_core::Slug::parse("pr-review-branch").ok_or("invalid fixture slug")?,
            branch: "old".into(),
            base_ref: "main".into(),
            path: home.path().join("checkout"),
            state: WorktreeState::Ready,
            created_at: fleet_core::Timestamp::now(),
            origin: fleet_core::model::WorktreeOrigin::Owned,
            label: None,
            rank: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        };
        kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertProject(project))
            .await?;
        kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertWorktree(row.clone()))
            .await?;
        let (_, rx) = mpsc::channel(COMMAND_CAPACITY);
        let mut driver = Driver::new(
            kernel.deps.github.clone(),
            Arc::clone(&kernel.worktrees),
            rx,
        );
        driver.change_auth(AuthState::Ready);
        driver.projects.insert(
            row.project_id,
            parse_github_remote("https://github.com/acme/widgets"),
        );
        driver.upsert_worktree(
            row.clone(),
            Some(WorktreeStatus {
                branch: Some(row.branch.clone()),
                upstream: Some("origin/old".into()),
                ..Default::default()
            }),
        );
        Ok((home, kernel, driver, row, token))
    }

    fn begin_lookup(
        planner: &mut Planner,
        key: &BranchKey,
        now: Instant,
    ) -> TestResult<fleet_github::poller::Generation> {
        for _ in 0..4 {
            match planner.next_work(now, |_, _| fleet_github::Pace::Normal) {
                Some(Work::Gate {
                    repo,
                    page,
                    generation,
                }) => planner.on_gate(
                    &repo,
                    page,
                    generation,
                    Ok(fleet_github::GatePage {
                        not_modified: false,
                        prs: Vec::new(),
                        has_next: false,
                    }),
                    now,
                ),
                Some(Work::Sweep { items, .. }) => {
                    return items
                        .into_iter()
                        .find(|(candidate, _)| candidate == key)
                        .map(|(_, generation)| generation)
                        .ok_or_else(|| "branch missing from sweep".into());
                }
                _ => break,
            }
        }
        Err("expected bootstrap sweep".into())
    }

    fn test_pr() -> PullRequest {
        PullRequest {
            number: 42,
            url: "https://github.com/acme/widgets/pull/42".into(),
            title: "Review regression".into(),
            state: fleet_core::pull_request::PullRequestState::Open,
            merge_queue: None,
            checks: None,
            body_preview: String::new(),
            author: None,
            updated_at: fleet_core::Timestamp(0),
            base_ref: "main".into(),
        }
    }

    #[tokio::test]
    async fn auth_loss_clears_listings_once_and_recovery_bootstraps_same_pr() -> TestResult {
        let (_home, kernel, mut driver, row, token) = driver_fixture().await?;
        let mut second = row.clone();
        second.id = WorktreeId::new();
        second.slug = fleet_core::Slug::parse("pr-review-second").ok_or("invalid fixture slug")?;
        kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertWorktree(second.clone()))
            .await?;
        driver.upsert_worktree(
            second.clone(),
            Some(WorktreeStatus {
                branch: Some(row.branch.clone()),
                upstream: Some("origin/old".into()),
                ..Default::default()
            }),
        );
        let key = driver.worktree_branch[&row.id].clone();
        let generation = begin_lookup(&mut driver.planner, &key, Instant::now())?;
        let pr = test_pr();
        let change = driver
            .planner
            .on_lookup(
                &key,
                generation,
                Ok(Lookup::Found(pr.clone())),
                Instant::now(),
            )
            .ok_or("initial lookup should change")?;
        driver.apply_change(&change);
        let listed = kernel
            .worktrees
            .list(Some(row.project_id), fleet_protocol::PageRequest::first(10))
            .await?;
        assert_eq!(listed.items.len(), 2);
        assert!(
            listed
                .items
                .iter()
                .all(|entry| entry.pull_request.as_deref() == Some(&pr))
        );
        let mut events = kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)?;

        // Swap the injected credential, then run the periodic auth path
        // without waiting ten real minutes.
        *token.0.lock() = fleet_github::StaticToken(None);
        let auth = driver.service.inner.github.auth().await;
        driver.handle_result(Completed::Auth(auth)).await;
        assert_eq!(driver.service.status().auth, GithubAuth::NoToken);
        assert!(driver.service.pull_request(row.id).is_none());
        let listed = kernel
            .worktrees
            .list(Some(row.project_id), fleet_protocol::PageRequest::first(10))
            .await?;
        assert!(
            listed
                .items
                .iter()
                .all(|entry| entry.pull_request.is_none())
        );
        let mut cleared = HashSet::new();
        for _ in 0..2 {
            let event = tokio::time::timeout(Duration::from_secs(1), events.next()).await?;
            let Some(Delivery::Event(event)) = event else {
                return Err("expected clearing event".into());
            };
            let EventBody::WorktreePullRequest {
                id,
                pull_request: None,
                ..
            } = event.body.as_ref()
            else {
                return Err("expected PR=None".into());
            };
            assert!(cleared.insert(*id), "each row clears once");
        }
        assert_eq!(cleared, HashSet::from([row.id, second.id]));
        driver.change_auth(AuthState::NoToken);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), events.next())
                .await
                .is_err()
        );

        *token.0.lock() =
            fleet_github::StaticToken(Some(fleet_github::Token::new("synthetic-review-token")));
        let auth = driver.service.inner.github.auth().await;
        driver.change_auth(auth);
        let old_generation = generation;
        // Auth recovery keeps the global sweep spacing as well as generation
        // counters; advance the pure planner clock instead of sleeping.
        let lookup_at = Instant::now() + Duration::from_secs(31);
        let generation = begin_lookup(&mut driver.planner, &key, lookup_at)?;
        assert_ne!(generation, old_generation);
        assert!(
            driver
                .planner
                .on_lookup(
                    &key,
                    old_generation,
                    Ok(Lookup::Found(pr.clone())),
                    Instant::now()
                )
                .is_none()
        );
        let change = driver
            .planner
            .on_lookup(
                &key,
                generation,
                Ok(Lookup::Found(pr.clone())),
                Instant::now(),
            )
            .ok_or("same PR must reappear after auth recovery")?;
        driver.apply_change(&change);
        assert_eq!(driver.service.pull_request(row.id).as_deref(), Some(&pr));
        // Rejected credentials hide the same projection, too.
        driver.change_auth(AuthState::Rejected);
        assert!(driver.service.pull_request(row.id).is_none());
        kernel.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn auth_error_during_a_pending_check_rechecks_before_accepting_ready() -> TestResult {
        let (_home, kernel, mut driver, row, token) = driver_fixture().await?;
        let key = driver.worktree_branch[&row.id].clone();
        driver.apply_change(&fleet_github::poller::Change {
            key: key.clone(),
            pull_request: Some(test_pr()),
        });
        let generation = begin_lookup(&mut driver.planner, &key, Instant::now())?;
        // Reproduce an auth check that observed Ready, followed by a request
        // discovering logout before the check's completion reaches the loop.
        driver.auth_in_flight = true;
        driver.in_flight = 1;
        *token.0.lock() = fleet_github::StaticToken(None);
        driver
            .handle_result(Completed::Sweep {
                items: vec![(key, generation)],
                results: vec![Err(GithubError::NotAuthenticated)],
            })
            .await;
        driver
            .handle_result(Completed::Auth(AuthState::Ready))
            .await;
        let checked = tokio::time::timeout(Duration::from_secs(5), driver.results_rx.recv())
            .await?
            .ok_or("expected fresh auth check")?;
        assert!(matches!(checked, Completed::Auth(AuthState::NoToken)));
        driver.handle_result(checked).await;
        assert_eq!(driver.service.status().auth, GithubAuth::NoToken);
        assert!(driver.service.pull_request(row.id).is_none());
        kernel.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn following_a_branch_preserves_upstream_and_the_no_pr_safety_sweep() -> TestResult {
        let (_home, kernel, mut driver, mut row, _token) = driver_fixture().await?;
        let status = WorktreeStatus {
            branch: Some("new".into()),
            upstream: Some("origin/new".into()),
            ..Default::default()
        };
        // Status arrives before follow_branch persists and announces the row.
        driver
            .handle_event(&EventBody::WorktreeStatus {
                id: row.id,
                project: row.project_id,
                status,
            })
            .await;
        row.branch = "new".into();
        driver
            .handle_event(&EventBody::WorktreeUpserted(row.clone()))
            .await;
        let key = driver.worktree_branch[&row.id].clone();
        assert_eq!(key.branch, "new");
        assert_eq!(driver.branch_worktrees[&key].upstream_count, 1);
        let now = Instant::now();
        let generation = begin_lookup(&mut driver.planner, &key, now)?;
        driver
            .planner
            .on_lookup(&key, generation, Ok(Lookup::NoPr), now);
        let later = now + Duration::from_mins(70);
        let mut swept = false;
        for _ in 0..4 {
            match driver
                .planner
                .next_work(later, |_, _| fleet_github::Pace::Normal)
            {
                Some(Work::Gate {
                    repo,
                    page,
                    generation,
                }) => driver.planner.on_gate(
                    &repo,
                    page,
                    generation,
                    Ok(fleet_github::GatePage {
                        not_modified: false,
                        prs: Vec::new(),
                        has_next: false,
                    }),
                    later,
                ),
                Some(Work::Sweep { items, .. }) => {
                    swept = items.iter().any(|(candidate, _)| candidate == &key);
                    break;
                }
                _ => break,
            }
        }
        assert!(
            swept,
            "a pushed branch without a PR retains its hourly safety sweep"
        );
        kernel.shutdown().await;
        Ok(())
    }

    #[test]
    fn branch_uses_observed_state_and_never_guesses_a_detached_head() {
        let detached = WorktreeStatus {
            branch: None,
            ..WorktreeStatus::default()
        };
        let rebasing = WorktreeStatus {
            branch: None,
            rebasing: Some("feature/rebase".into()),
            ..WorktreeStatus::default()
        };
        assert_eq!(checked_out_branch("row-branch", None), Some("row-branch"));
        assert_eq!(checked_out_branch("row-branch", Some(&detached)), None);
        assert_eq!(
            checked_out_branch("row-branch", Some(&rebasing)),
            Some("feature/rebase")
        );
        assert_eq!(checked_out_branch("(detached)", None), None);
    }

    #[test]
    fn changed_row_branch_discards_status_observed_for_the_old_branch() {
        let status = WorktreeStatus {
            branch: Some("observed-branch".into()),
            ..WorktreeStatus::default()
        };
        assert_eq!(
            status_for_row_branch("old-branch", "new-branch", Some(&status)),
            None
        );
        assert_eq!(
            status_for_row_branch("old-branch", "observed-branch", Some(&status)),
            Some(status)
        );
        let detached = WorktreeStatus::default();
        assert_eq!(
            status_for_row_branch("same", "same", Some(&detached)),
            Some(detached)
        );
    }

    #[test]
    fn branch_members_deduplicate_and_upstream_evidence_is_aggregated() {
        let first = WorktreeId::new();
        let second = WorktreeId::new();
        let mut branch = BranchTrack {
            worktrees: HashSet::new(),
            upstream_count: 0,
            pull_request: None,
        };

        let first_member = branch.add_member(first, false);
        assert!(first_member.inserted);
        assert!(first_member.first_member);
        assert!(!first_member.evidence_changed);
        assert!(!first_member.evidence);

        let second_member = branch.add_member(second, true);
        assert!(second_member.inserted);
        assert!(!second_member.first_member);
        assert!(second_member.evidence_changed);
        assert!(second_member.evidence);

        let duplicate = branch.add_member(second, true);
        assert!(!duplicate.inserted);
        assert!(!duplicate.first_member);
        assert!(!duplicate.evidence_changed);
        assert_eq!(branch.worktrees.len(), 2);
        assert_eq!(branch.upstream_count, 1);
    }

    #[test]
    fn detects_push_evidence_only_when_upstream_appears_or_ahead_clears() {
        let before = WorktreeStatus {
            ahead: 2,
            ..WorktreeStatus::default()
        };
        let pushed = WorktreeStatus {
            upstream: Some("origin/feature".into()),
            ahead: 0,
            ..WorktreeStatus::default()
        };
        let still_ahead = WorktreeStatus {
            upstream: Some("origin/feature".into()),
            ahead: 1,
            ..WorktreeStatus::default()
        };
        assert!(local_push_signal(None, Some(&pushed)));
        assert!(local_push_signal(Some(&before), Some(&pushed)));
        assert!(!local_push_signal(Some(&still_ahead), Some(&still_ahead)));
        assert!(!local_push_signal(Some(&before), None));
    }

    #[test]
    fn empty_planner_and_no_tracked_branch_arm_no_timer() {
        let planner = Planner::new(PlannerConfig::default());
        let checked_at = Instant::now();
        let expected_refresh = checked_at.checked_add(AUTH_REFRESH_INTERVAL);
        assert_eq!(planner.next_wake(), None);
        assert_eq!(
            auth_refresh_deadline(Some(AuthState::Ready), 0, checked_at),
            None
        );
        assert_eq!(
            auth_refresh_deadline(Some(AuthState::Ready), 2, checked_at),
            expected_refresh
        );
        assert_eq!(
            auth_refresh_deadline(Some(AuthState::Ready), 2, checked_at),
            expected_refresh
        );
        assert!(auth_refresh_deadline(Some(AuthState::NoToken), 0, checked_at).is_some());
    }

    #[tokio::test]
    async fn local_project_origin_is_reread_after_the_remote_changes() {
        let directory = match tempfile::tempdir() {
            Ok(directory) => directory,
            Err(error) => panic!("create temporary repository: {error}"),
        };
        let git = GitRunner::new(fleet_git::RunnerConfig::default());
        let initialized = git
            .run(
                GitCall::new(["init", "-q"])
                    .cwd(directory.path())
                    .check(false),
            )
            .await;
        assert!(initialized.is_ok_and(|output| output.code == 0));

        let first_url = "https://github.com/example/first.git";
        let added = git
            .run(
                GitCall::new(["remote", "add", "origin", first_url])
                    .cwd(directory.path())
                    .check(false),
            )
            .await;
        assert!(added.is_ok_and(|output| output.code == 0));
        let first = resolve_local_repo(&git, directory.path()).await;
        assert!(matches!(first, Some(repo) if repo.owner == "example" && repo.name == "first"));

        let second_url = "git@github.com:example/second.git";
        let changed = git
            .run(
                GitCall::new(["remote", "set-url", "origin", second_url])
                    .cwd(directory.path())
                    .check(false),
            )
            .await;
        assert!(changed.is_ok_and(|output| output.code == 0));
        let second = resolve_local_repo(&git, directory.path()).await;
        assert!(matches!(second, Some(repo) if repo.owner == "example" && repo.name == "second"));
    }
}
