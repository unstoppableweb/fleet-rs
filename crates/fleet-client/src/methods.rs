//! Typed convenience methods: one per method in the request catalog.
//!
//! Each returns the specific payload and maps a response variant the method
//! never produces to [`ClientError::UnexpectedResponse`].

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::canopy::{
    CanopyAccount, CanopySignInResult, CanopySignInStarted, CanopySignedOut, CanopyWebLink,
};
use fleet_core::commands::SessionCommands;
use fleet_core::event::{Decision, Item, TurnInput};
use fleet_core::group::{GroupColor, GroupPosition, TopBlock, WorktreeGroup};
use fleet_core::mcp_servers::{
    McpServerConfig, McpServerEntry, McpServerName, McpSignInResult, McpSignInStarted,
    McpSignOutResult,
};
use fleet_core::model::{
    Delegation, DelegationDeliveryOutcome, InterruptionCause, Project, ProjectSource, Session,
    WorktreeCandidate, WorktreeReuse,
};
use fleet_core::order::Place;
use fleet_core::plugins::{
    MarketplacePreview, PluginEntry, PluginPatch, PluginSelection, PluginSource, PluginUpdate,
    PluginUsage, SessionPluginsInfo, SkillRef,
};
use fleet_core::remote::{MessagingChange, RemoteControl, RemoteMessaging, RemotePairingLink};
use fleet_core::setting_sources::SettingSources;
use fleet_core::{
    Change, EndpointId, OperationId, ProjectId, RequestId, SessionId, Slug, TurnId,
    WorktreeGroupId, WorktreeId,
};
use fleet_protocol::response::SessionCreateReceipt;
use fleet_protocol::{
    AttachOutcome, AttachResult, BlobChunk, ClaudeSettingSources, CreateSession, DaemonStatus,
    DelegationRow, HarnessInfo, MAX_ATTACH_PATHS, MAX_PAGE, McpSecretSlotId, McpSecretValue, Page,
    PageRequest, RequestBody, RequestMeta, ResponseBody, ResumeOutcome, SessionDetail,
    SessionFilter, StagedAttachment, StopScope, WorktreeBase, WorktreeEntry, WorktreeGroupEntry,
};

use crate::client::Client;
use crate::error::{ClientError, Result};

/// `path` made absolute against this process's working directory (no
/// filesystem access, `..` is kept). Left as is if the working directory is
/// unavailable; the daemon then refuses it as relative.
fn absolute(path: PathBuf) -> PathBuf {
    std::path::absolute(&path).unwrap_or(path)
}

#[cfg(windows)]
pub(crate) fn check_client_path(path: &std::path::Path) -> Result<()> {
    fleet_core::check_local_path(path, false, false).map_err(|e| ClientError::io(e.to_string(), e))
}

#[cfg(windows)]
fn check_abs(path: PathBuf) -> Result<PathBuf> {
    check_client_path(&path)?;
    Ok(absolute(path))
}

/// Parameters of `add_project`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddProject {
    /// Where the repository comes from.
    pub source: ProjectSource,
    /// Display name; `None` = derived from the source.
    pub name: Option<CompactString>,
    /// Default branch; `None` = detected from the source.
    pub default_branch: Option<CompactString>,
    /// Return as soon as the project is registered (state `preparing`) and
    /// let the daemon create the mirror afterwards, announcing the outcome
    /// with `project_upserted` events. Off: return once the mirror exists.
    pub background: bool,
    /// A local clone of the repository to build the mirror from instead of
    /// downloading it (see [`AddProject::seeded_from`]).
    pub seed_from: Option<PathBuf>,
}

impl AddProject {
    /// A project from `source` with everything else defaulted.
    #[must_use]
    pub const fn new(source: ProjectSource) -> Self {
        Self {
            source,
            name: None,
            default_branch: None,
            background: false,
            seed_from: None,
        }
    }

    /// Builds the mirror from `clone`, a local clone of the same repository
    /// (a `Remote` source only), instead of downloading it: its objects are
    /// hard-linked and its upstream branches become the mirror's, then the
    /// mirror points at the URL again for later fetches. The clone is only
    /// read, and becomes the project's local repository. If it cannot be
    /// used, the daemon clones from the URL and says so in the project's
    /// `preparing` state. A daemon whose manifest lacks the
    /// `add_project.seed_from` feature (see [`Client::can_seed_projects`])
    /// ignores this and clones from the URL.
    #[must_use]
    pub fn seeded_from(mut self, clone: impl Into<PathBuf>) -> Self {
        self.seed_from = Some(clone.into());
        self
    }

    /// Returns before the mirror exists (see [`AddProject::background`]).
    #[must_use]
    pub const fn in_background(mut self) -> Self {
        self.background = true;
        self
    }

    /// A project mirrored from a local repository.
    #[must_use]
    pub fn local(path: impl Into<PathBuf>) -> Self {
        Self::new(ProjectSource::Local { path: path.into() })
    }

    /// A project cloned from a remote URL.
    #[must_use]
    pub fn remote(url: impl Into<String>) -> Self {
        Self::new(ProjectSource::Remote { url: url.into() })
    }

    /// Sets the display name.
    #[must_use]
    pub fn name(mut self, name: impl Into<CompactString>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Sets the default branch.
    #[must_use]
    pub fn default_branch(mut self, branch: impl Into<CompactString>) -> Self {
        self.default_branch = Some(branch.into());
        self
    }
}

/// What `compact_session` answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactStarted {
    /// The compaction's turn.
    pub turn: TurnId,
    /// It waits for the running turn to end.
    pub queued: bool,
    /// The caller is the compacted session's own agent: a queued compaction
    /// starts only when the caller's own turn ends, so it must not wait.
    pub own_session: bool,
}

/// The kind of result returned by a harness compaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactResult {
    /// The compaction has its own turn.
    Turn(CompactStarted),
    /// The compaction is a thread-level request.
    Thread(fleet_protocol::response::CompactThreadResult),
}

/// Where a send is on a connection that understands queued replies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnSubmission {
    /// The adapter accepted the turn or steer.
    Started(TurnId),
    Replayed(TurnId, fleet_protocol::response::TurnReplay),
    Held(TurnId),
    /// The request is in the tree's slot queue and has not started a turn.
    Queued {
        /// The turn ID reserved for this send.
        turn: TurnId,
        /// One-based queue position when the daemon answered.
        queue_position: u32,
    },
}

/// Parameters of `create_worktree`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateWorktree {
    /// Owning project.
    pub project: ProjectId,
    /// Slug; `None` = generated.
    pub slug: Option<Slug>,
    /// Ref to branch from; `None` = the project's default branch.
    pub base_ref: Option<CompactString>,
    /// Branch name; `None` = derived from the slug.
    pub branch: Option<CompactString>,
    /// Group to put it in (an id or a label; a new label creates the group).
    /// Refused locally with [`ClientError::Unsupported`] by a daemon without
    /// `worktree.groups`, which would ignore it.
    pub group: Option<String>,
}

/// Parameters of `update_worktree_group`; `None` leaves a setting alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateWorktreeGroup {
    /// The project.
    pub project: ProjectId,
    /// Group id or label; a label no group has creates the group (unless
    /// `label` renames).
    pub group: String,
    /// New label.
    pub label: Option<String>,
    /// New color.
    pub color: Option<GroupColor>,
    /// New retain-when-empty flag.
    pub retain: Option<bool>,
}

impl UpdateWorktreeGroup {
    /// An update of `group` in `project` that changes nothing yet.
    #[must_use]
    pub fn new(project: ProjectId, group: impl Into<String>) -> Self {
        Self {
            project,
            group: group.into(),
            label: None,
            color: None,
            retain: None,
        }
    }
}

/// Parameters of `reuse_worktree`, matching its request fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReuseWorktree {
    /// Owning project.
    pub project: ProjectId,
    /// Worktree to take over; `None` picks the most recently recycled one.
    pub worktree: Option<WorktreeId>,
    /// Ref to branch from; `None` uses the project's default branch.
    pub base_ref: Option<CompactString>,
    /// New branch; `None` asks the daemon to generate one.
    pub branch: Option<CompactString>,
    /// Label for the new task's worktree.
    pub label: Option<String>,
    /// With no named worktree and no recyclable worktree, create a new one.
    pub create_if_none: bool,
    /// Take a named worktree even if it is not recyclable or has uncommitted work.
    pub force: bool,
}

impl ReuseWorktree {
    /// A reuse request for `project` with every option left at its default.
    #[must_use]
    pub const fn new(project: ProjectId) -> Self {
        Self {
            project,
            worktree: None,
            base_ref: None,
            branch: None,
            label: None,
            create_if_none: false,
            force: false,
        }
    }
}

impl CreateWorktree {
    /// A worktree of `project` with everything else defaulted.
    #[must_use]
    pub const fn new(project: ProjectId) -> Self {
        Self {
            project,
            slug: None,
            base_ref: None,
            branch: None,
            group: None,
        }
    }

    /// Puts the new worktree in a group (an id or a label).
    #[must_use]
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Sets the slug.
    #[must_use]
    pub fn slug(mut self, slug: Slug) -> Self {
        self.slug = Some(slug);
        self
    }

    /// Sets the base ref.
    #[must_use]
    pub fn base_ref(mut self, base_ref: impl Into<CompactString>) -> Self {
        self.base_ref = Some(base_ref.into());
        self
    }

    /// Sets the branch name.
    #[must_use]
    pub fn branch(mut self, branch: impl Into<CompactString>) -> Self {
        self.branch = Some(branch.into());
        self
    }
}

/// Sends `$body`, expects a response matching `$pat`, and evaluates to
/// `Ok($out)`; any other variant is [`ClientError::UnexpectedResponse`].
/// (A macro because a closure returning the unmatched `ResponseBody` as its
/// error would trip `result_large_err`.)
macro_rules! expect {
    ($client:expr, $body:expr, $pat:pat => $out:expr) => {{
        let body = $body;
        let method = body.method();
        match $client.request(body).await? {
            $pat => Ok($out),
            other => Err(ClientError::unexpected(method, &other)),
        }
    }};
}

impl Client {
    async fn acknowledged(&self, body: RequestBody) -> Result<()> {
        expect!(self, body, ResponseBody::Ok => ())
    }

    // -- daemon ---------------------------------------------------------------

    /// Liveness probe.
    pub async fn ping(&self) -> Result<()> {
        expect!(self, RequestBody::Ping, ResponseBody::Pong => ())
    }

    /// Daemon identity, uptime and counters.
    pub async fn daemon_status(&self) -> Result<DaemonStatus> {
        expect!(self, RequestBody::DaemonStatus, ResponseBody::DaemonStatus(status) => status)
    }

    /// Asks the daemon to shut down gracefully. It acknowledges first, then
    /// says `Goodbye`; see [`Client::shutdown_and_wait`] to also wait for the
    /// process to exit.
    pub async fn shutdown(&self) -> Result<()> {
        self.acknowledged(RequestBody::Shutdown).await
    }

    /// Shuts the daemon down and waits (up to `timeout`) for its process to
    /// exit, so a following start finds the data root free. On Windows,
    /// generic-stream connections without a server process handle return
    /// `ErrorKind::Unsupported` without sending `Shutdown`; call `shutdown()`.
    pub async fn shutdown_and_wait(&self, timeout: Duration) -> Result<()> {
        #[cfg(windows)]
        {
            self.shutdown_and_wait_windows(timeout).await
        }
        #[cfg(not(windows))]
        {
            let pid = self.daemon().pid;
            self.shutdown().await?;
            crate::process::wait_for_exit(pid, timeout).await
        }
    }

    #[cfg(windows)]
    async fn shutdown_and_wait_windows(&self, timeout: Duration) -> Result<()> {
        let Some(handle) = self.server_process() else {
            return Err(ClientError::io(
                "wait for daemon exit",
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "use shutdown(), this connection has no process handle",
                ),
            ));
        };
        let deadline = tokio::time::Instant::now() + timeout;
        match tokio::time::timeout_at(deadline, self.shutdown()).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                if crate::process::is_handle_exited(handle) {
                    return Ok(());
                }
                return Err(ClientError::Timeout {
                    method: "shutdown",
                    after: timeout,
                });
            }
        }
        tokio::select! {
            res = crate::process::wait_for_exit_handle_until(handle, deadline, timeout) => {
                return res;
            }
            _ = self.closed() => {}
        }
        crate::process::wait_for_exit_handle_until(handle, deadline, timeout).await
    }

    // -- projects -------------------------------------------------------------

    /// One page of projects.
    pub async fn list_projects(&self, page: PageRequest) -> Result<Page<Project>> {
        expect!(self, RequestBody::ListProjects { page }, ResponseBody::Projects(page) => page)
    }

    /// Every project (follows the page cursors).
    pub async fn all_projects(&self) -> Result<Vec<Project>> {
        collect_pages(|page| self.list_projects(page)).await
    }

    /// Registers a repository and creates its mirror. The repository is not
    /// scanned for existing worktrees: [`Client::discover_worktrees`] does
    /// that, on request.
    pub async fn add_project(&self, project: AddProject) -> Result<Project> {
        let AddProject {
            mut source,
            name,
            default_branch,
            background,
            seed_from,
        } = project;
        if let ProjectSource::Local { path } = &mut source {
            // The daemon refuses relative paths (its working directory is
            // not the caller's): resolve against ours.
            #[cfg(windows)]
            check_client_path(path)?;
            *path = absolute(std::mem::take(path));
        }
        #[cfg(windows)]
        if let Some(p) = &seed_from {
            check_client_path(p)?;
        }
        let body = RequestBody::AddProject {
            name,
            source,
            default_branch,
            background,
            seed_from: seed_from.map(absolute),
        };
        let method = body.method();
        match self.request(body).await? {
            ResponseBody::Project(project) => Ok(project),
            // Daemons from before scanning became on-demand attached what
            // they found; it is not wanted here.
            ResponseBody::ProjectAdded(added) => Ok(added.project),
            other => Err(ClientError::unexpected(method, &other)),
        }
    }

    /// Whether the daemon builds a mirror from [`AddProject::seeded_from`]
    /// (an older one clones from the URL and says nothing).
    #[must_use]
    pub fn can_seed_projects(&self) -> bool {
        self.manifest()
            .has_feature(fleet_protocol::handshake::feature::ADD_PROJECT_SEED_FROM)
    }

    /// Tries again to create the mirror of a project whose preparation
    /// failed. Returns the project (state `preparing`) at once.
    pub async fn retry_project(&self, id: ProjectId) -> Result<Project> {
        self.retry_project_with(id, None).await
    }

    /// [`Client::retry_project`], first replacing the project's default
    /// branch (an empty string = detect it), for a project that failed
    /// because the branch it was added with does not exist. A daemon whose
    /// manifest lacks the `retry_project.default_branch` feature (see
    /// [`Client::can_retry_with_branch`]) ignores the branch and fails the
    /// same way again.
    pub async fn retry_project_with(
        &self,
        id: ProjectId,
        default_branch: Option<CompactString>,
    ) -> Result<Project> {
        expect!(self, RequestBody::RetryProject { id, default_branch }, ResponseBody::Project(project) => project)
    }

    /// Whether the daemon honours the branch of [`Client::retry_project_with`].
    #[must_use]
    pub fn can_retry_with_branch(&self) -> bool {
        self.manifest()
            .has_feature(fleet_protocol::handshake::feature::RETRY_PROJECT_DEFAULT_BRANCH)
    }

    /// Sets the project's local repository, the user's checkout whose worktrees
    /// can be attached. `None` clears it unless `reuse` is present, in which case
    /// only the policy changes. `reuse` replaces the full worktree-reuse policy
    /// and requires `worktree.reuse`. Relative paths resolve against this
    /// process's working directory.
    pub async fn update_project(
        &self,
        id: ProjectId,
        local_repo: Option<PathBuf>,
        reuse: Option<WorktreeReuse>,
    ) -> Result<Project> {
        #[cfg(windows)]
        if let Some(p) = &local_repo {
            check_client_path(p)?;
        }
        let local_repo = local_repo.map(absolute);
        expect!(self, RequestBody::UpdateProject { id, local_repo, source: None, allow_unrelated_history: false, reuse }, ResponseBody::Project(project) => project)
    }

    /// Switches a ready project to a git URL of the same repository, keeping
    /// its local checkout, worktrees, sessions and settings. An older daemon
    /// is refused locally: it would silently ignore the new field.
    pub async fn set_project_source(&self, id: ProjectId, source: String) -> Result<Project> {
        self.set_project_source_with_reuse(id, source, None).await
    }

    /// Switches a project's source and optionally replaces its worktree-reuse
    /// policy in the same update. The source and reuse fields are independently
    /// manifest-gated so an older daemon cannot silently ignore either one.
    pub async fn set_project_source_with_reuse(
        &self,
        id: ProjectId,
        source: String,
        reuse: Option<WorktreeReuse>,
    ) -> Result<Project> {
        self.set_project_source_with_options(id, source, reuse, false)
            .await
    }

    /// Switches a source, optionally accepting unrelated history. Existing
    /// worktree branches retain their history. `reuse` replaces the policy
    /// in the same update when present.
    pub async fn set_project_source_with_options(
        &self,
        id: ProjectId,
        source: String,
        reuse: Option<WorktreeReuse>,
        allow_unrelated_history: bool,
    ) -> Result<Project> {
        if !self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::UPDATE_PROJECT_SOURCE)
        {
            return Err(ClientError::Daemon(fleet_protocol::ProtoError::new(
                fleet_protocol::ErrorCode::Unsupported,
                "the daemon is too old to change a project source; it works after the person restarts Fleet",
            )));
        }
        expect!(self, RequestBody::UpdateProject { id, local_repo: None, source: Some(source), allow_unrelated_history, reuse }, ResponseBody::Project(project) => project)
    }

    /// Removes a project; `force` (the person only) also removes one whose
    /// mirror has work that no known remote branch has.
    pub async fn remove_project(&self, id: ProjectId, force: bool) -> Result<()> {
        self.acknowledged(RequestBody::RemoveProject { id, force })
            .await
    }

    // -- worktrees ------------------------------------------------------------

    /// One page of worktrees, optionally of one project.
    pub async fn list_worktrees(
        &self,
        project: Option<ProjectId>,
        page: PageRequest,
    ) -> Result<Page<WorktreeEntry>> {
        expect!(self, RequestBody::ListWorktrees { project, page, pinned: false }, ResponseBody::Worktrees(page) => page)
    }

    /// Every worktree, optionally of one project.
    pub async fn all_worktrees(&self, project: Option<ProjectId>) -> Result<Vec<WorktreeEntry>> {
        collect_pages(|page| self.list_worktrees(project, page)).await
    }

    /// Creates a worktree. Returns once the row exists (state `Creating`);
    /// the checkout finishes asynchronously, announced by worktree events.
    pub async fn create_worktree(&self, params: CreateWorktree) -> Result<WorktreeEntry> {
        let CreateWorktree {
            project,
            slug,
            base_ref,
            branch,
            group,
        } = params;
        expect!(self, RequestBody::CreateWorktree {
                project,
                slug,
                base_ref,
                branch,
                group,
            }, ResponseBody::Worktree(entry) => entry)
    }

    /// Marks a ready fleet-owned worktree recyclable, or clears that mark.
    /// `force` stops its sessions and allows uncommitted work to be discarded.
    pub async fn recycle_worktree(
        &self,
        id: WorktreeId,
        recyclable: bool,
        force: bool,
    ) -> Result<WorktreeEntry> {
        expect!(self, RequestBody::RecycleWorktree { id, recyclable, force }, ResponseBody::Worktree(entry) => entry)
    }

    /// Takes over a recycled checkout. The response arrives when the new row
    /// is `Ready`; its id and branch are new while its path and slug are kept.
    pub async fn reuse_worktree(&self, params: ReuseWorktree) -> Result<WorktreeEntry> {
        let ReuseWorktree {
            project,
            worktree,
            base_ref,
            branch,
            label,
            create_if_none,
            force,
        } = params;
        expect!(self, RequestBody::ReuseWorktree {
            project,
            worktree,
            base_ref,
            branch,
            label,
            create_if_none,
            force,
        }, ResponseBody::Worktree(entry) => entry)
    }

    /// Reads the daemon's advisory inventory of fleet-owned worktree paths.
    pub async fn worktree_hints(
        &self,
        project: Option<ProjectId>,
    ) -> Result<fleet_protocol::response::WorktreeHints> {
        expect!(self, RequestBody::WorktreeHints { project }, ResponseBody::WorktreeHints(hints) => hints)
    }

    /// Removes a worktree; `force` also removes one with uncommitted changes
    /// or live sessions.
    pub async fn remove_worktree(&self, id: WorktreeId, force: bool) -> Result<Option<String>> {
        let meta = RequestMeta {
            include_removal_warning: true,
            ..RequestMeta::default()
        };
        let body = RequestBody::RemoveWorktree { id, force };
        match self.request_with(meta, body).await? {
            ResponseBody::Ok => Ok(None),
            ResponseBody::RemovalWarning(text) => Ok(Some(text)),
            other => Err(ClientError::unexpected("remove_worktree", &other)),
        }
    }

    /// Scans the project's local repository for existing worktrees (the
    /// explicit, on-demand scan), flagging those already tracked.
    pub async fn discover_worktrees(&self, project: ProjectId) -> Result<Vec<WorktreeCandidate>> {
        expect!(self, RequestBody::DiscoverWorktrees { project }, ResponseBody::WorktreeCandidates(list) => list)
    }

    /// Attaches an existing worktree of the user's repository (idempotent per
    /// canonical path). A relative path is resolved against this process's
    /// working directory.
    pub async fn attach_worktree(
        &self,
        project: ProjectId,
        path: impl Into<PathBuf>,
        slug: Option<Slug>,
    ) -> Result<WorktreeEntry> {
        #[cfg(windows)]
        let path = check_abs(path.into())?;
        #[cfg(not(windows))]
        let path = absolute(path.into());
        expect!(self, RequestBody::AttachWorktree { project, path, slug }, ResponseBody::Worktree(entry) => entry)
    }

    /// Attaches several existing worktrees of the user's repository (what to
    /// do with the results of [`Client::discover_worktrees`]). The result has
    /// one entry per path, in order; a path the daemon refuses fails on its
    /// own, not the others. Relative paths are resolved against this
    /// process's working directory. More than [`MAX_ATTACH_PATHS`] paths are
    /// sent as several requests, one after the other.
    ///
    /// # Errors
    ///
    /// The request itself failed (unknown project, lost connection); results
    /// of the chunks sent before that are dropped.
    pub async fn attach_worktrees(
        &self,
        project: ProjectId,
        paths: impl IntoIterator<Item = PathBuf>,
    ) -> Result<Vec<AttachResult>> {
        #[cfg(windows)]
        let (paths, done) = {
            use fleet_protocol::{ErrorCode::InvalidRequest as Inv, ProtoError as Pe};
            let (mut v, mut s) = (Vec::new(), Vec::new());
            let fail = |e: ClientError| AttachOutcome::Failed(Pe::new(Inv, e.to_string()));
            for path in paths {
                match check_abs(path.clone()) {
                    Ok(p) => (v.push(p), s.push(None)).0,
                    Err(e) => s.push(Some(AttachResult {
                        path: PathBuf::new(),
                        outcome: fail(e),
                    })),
                }
            }
            if v.is_empty() {
                return Ok(s.into_iter().flatten().collect());
            }
            (v, move |o: Vec<AttachResult>| {
                let mut it = o.into_iter();
                Vec::from_iter(s.into_iter().filter_map(|x| x.or_else(|| it.next())))
            })
        };
        #[cfg(not(windows))]
        let paths: Vec<PathBuf> = paths.into_iter().map(absolute).collect();
        #[cfg(not(windows))]
        let done = |o| o;
        let mut out = Vec::with_capacity(paths.len());
        if !self.manifest().serves_method("attach_worktrees") {
            // A daemon from before bulk attach: one request per path. Its
            // `attach_worktree` is idempotent but cannot say whether the
            // worktree was already tracked, so look at what is tracked first;
            // a path (or a checkout) named twice settles once.
            let mut tracked: HashSet<PathBuf> = self
                .all_worktrees(Some(project))
                .await?
                .into_iter()
                .filter(|e| e.worktree.origin.is_attached())
                .map(|e| e.worktree.path)
                .collect();
            let mut settled: HashMap<PathBuf, WorktreeEntry> = HashMap::new();
            for path in paths {
                let outcome = if let Some(entry) = settled.get(&path) {
                    AttachOutcome::AlreadyAttached(entry.clone())
                } else {
                    match self.attach_worktree(project, &path, None).await {
                        Ok(entry) => {
                            let was_tracked = !tracked.insert(entry.worktree.path.clone());
                            settled.insert(path.clone(), entry.clone());
                            if was_tracked {
                                AttachOutcome::AlreadyAttached(entry)
                            } else {
                                AttachOutcome::Attached(entry)
                            }
                        }
                        Err(ClientError::Daemon(error)) => AttachOutcome::Failed(error),
                        Err(other) => return Err(other),
                    }
                };
                out.push(AttachResult { path, outcome });
            }
            return Ok(done(out));
        }
        for chunk in paths.chunks(MAX_ATTACH_PATHS) {
            let paths = chunk.to_vec();
            let body = RequestBody::AttachWorktrees { project, paths };
            let results: Result<Vec<AttachResult>> =
                expect!(self, body, ResponseBody::WorktreesAttached(results) => results);
            out.extend(results?);
        }
        Ok(done(out))
    }

    /// Stops tracking an attached worktree (never touches its files); `force`
    /// stops live sessions in it instead of refusing.
    pub async fn detach_worktree(&self, id: WorktreeId, force: bool) -> Result<()> {
        self.acknowledged(RequestBody::DetachWorktree { id, force })
            .await
    }

    /// Sets (`Change::Set`, text the daemon trims; empty clears), clears
    /// (`Change::Reset`) or leaves (`Change::Keep`) a worktree's display
    /// label, and returns the updated row. A label is fleet metadata only, so
    /// it works for attached worktrees as well. A daemon from before the
    /// method answers [`ClientError::Unsupported`] without sending anything.
    pub async fn update_worktree(
        &self,
        id: WorktreeId,
        label: Change<String>,
    ) -> Result<WorktreeEntry> {
        expect!(self, RequestBody::UpdateWorktree { id, label, pinned: None }, ResponseBody::Worktree(entry) => entry)
    }

    /// Refuses locally, with an `Unsupported` error that says "pinning is not
    /// supported by this daemon", when the daemon lacks the `pins` feature:
    /// it would ignore a pin and the `pinned` filters. Nothing is sent.
    pub fn require_pins(&self) -> Result<()> {
        if self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::PINS)
        {
            return Ok(());
        }
        Err(ClientError::Daemon(fleet_protocol::ProtoError::new(
            fleet_protocol::ErrorCode::Unsupported,
            "pinning is not supported by this daemon, which is too old; it works after the person restarts Fleet",
        )))
    }

    /// Pins (`true`) or unpins (`false`) a worktree; returns the updated row.
    /// Setting what is already there changes nothing. Refused locally by a
    /// daemon without `pins` ([`Client::require_pins`]).
    pub async fn set_worktree_pinned(&self, id: WorktreeId, pinned: bool) -> Result<WorktreeEntry> {
        self.require_pins()?;
        expect!(self, RequestBody::UpdateWorktree { id, label: Change::Keep, pinned: Some(pinned) }, ResponseBody::Worktree(entry) => entry)
    }

    /// One page of the pinned worktrees (of every project, or of one), in
    /// user order. Refused locally by a daemon without `pins`.
    pub async fn list_pinned_worktrees(
        &self,
        project: Option<ProjectId>,
        page: PageRequest,
    ) -> Result<Page<WorktreeEntry>> {
        self.require_pins()?;
        expect!(self, RequestBody::ListWorktrees { project, page, pinned: true }, ResponseBody::Worktrees(page) => page)
    }

    /// Every pinned worktree, optionally of one project.
    pub async fn pinned_worktrees(&self, project: Option<ProjectId>) -> Result<Vec<WorktreeEntry>> {
        collect_pages(|page| self.list_pinned_worktrees(project, page)).await
    }

    /// A project's worktree groups in nav order, each with its number of
    /// worktrees. Requires `worktree.groups` ([`ClientError::Unsupported`]
    /// locally otherwise, as for every group method).
    pub async fn list_worktree_groups(
        &self,
        project: ProjectId,
    ) -> Result<Vec<WorktreeGroupEntry>> {
        expect!(self, RequestBody::ListWorktreeGroups { project }, ResponseBody::WorktreeGroups(groups) => groups)
    }

    /// Puts `worktree` in `group` (an id or a label; a new label creates
    /// the group), or takes it out of every group with `None`, optionally
    /// placing it next to an anchor in the same step. Returns the updated
    /// row.
    pub async fn set_worktree_group(
        &self,
        worktree: WorktreeId,
        group: Option<String>,
        position: Option<GroupPosition>,
    ) -> Result<WorktreeEntry> {
        expect!(self, RequestBody::SetWorktreeGroup { worktree, group, position }, ResponseBody::Worktree(entry) => entry)
    }

    /// Changes (or creates) a group; returns it as it is afterwards.
    pub async fn update_worktree_group(
        &self,
        params: UpdateWorktreeGroup,
    ) -> Result<WorktreeGroup> {
        let UpdateWorktreeGroup {
            project,
            group,
            label,
            color,
            retain,
        } = params;
        expect!(self, RequestBody::UpdateWorktreeGroup { project, group, label, color, retain }, ResponseBody::WorktreeGroup(group) => group)
    }

    /// Deletes a group; with `ungroup`, takes its worktrees out of it first
    /// instead of refusing a non-empty group.
    pub async fn remove_worktree_group(
        &self,
        project: ProjectId,
        group: String,
        ungroup: bool,
    ) -> Result<()> {
        self.acknowledged(RequestBody::RemoveWorktreeGroup {
            project,
            group,
            ungroup,
        })
        .await
    }

    /// Moves `group` just `place` `anchor` (another group, or an ungrouped
    /// worktree, of the same project).
    pub async fn move_worktree_group(
        &self,
        group: WorktreeGroupId,
        anchor: TopBlock,
        place: Place,
    ) -> Result<()> {
        self.acknowledged(RequestBody::MoveWorktreeGroup {
            group,
            anchor,
            place,
        })
        .await
    }

    /// Reads the tracked override and effective diff base. Requires `worktree.base_branch`.
    pub async fn get_worktree_base(&self, id: WorktreeId) -> Result<WorktreeBase> {
        expect!(self, RequestBody::GetWorktreeBase { id }, ResponseBody::WorktreeBase(base) => base)
    }

    /// Tracks an existing ref, or restores the project default with `None`.
    /// Returns the tracked and effective base. Requires `worktree.base_branch`.
    pub async fn set_worktree_base(
        &self,
        id: WorktreeId,
        base_branch: Option<CompactString>,
    ) -> Result<WorktreeBase> {
        expect!(self, RequestBody::SetWorktreeBase { id, base_branch }, ResponseBody::WorktreeBase(base) => base)
    }

    /// Re-scans git status now; results arrive as `WorktreeStatus` events.
    pub async fn refresh_worktree_status(&self, ids: Vec<WorktreeId>) -> Result<()> {
        self.acknowledged(RequestBody::RefreshWorktreeStatus { ids })
            .await
    }

    // -- sessions -------------------------------------------------------------

    /// One page of sessions matching `filter`.
    pub async fn list_sessions(
        &self,
        filter: SessionFilter,
        page: PageRequest,
    ) -> Result<Page<Session>> {
        if filter.pinned {
            self.require_pins()?;
        }
        expect!(self, RequestBody::ListSessions { filter, page }, ResponseBody::Sessions(page) => page)
    }

    /// Every session matching `filter`.
    pub async fn all_sessions(&self, filter: SessionFilter) -> Result<Vec<Session>> {
        collect_pages(|page| self.list_sessions(filter.clone(), page)).await
    }

    /// Fetches one session.
    pub async fn get_session(&self, id: SessionId) -> Result<Session> {
        expect!(self, RequestBody::GetSession { id }, ResponseBody::Session(session) => session)
    }

    /// Fetches one session with what only a live session knows: its pending
    /// approval requests and the capabilities its harness reported.
    ///
    /// # Errors
    ///
    /// [`ClientError::Unsupported`] (nothing sent) from a daemon that predates
    /// the method; [`Client::get_session_detail_or_row`] falls back.
    pub async fn get_session_detail(&self, id: SessionId) -> Result<SessionDetail> {
        expect!(self, RequestBody::GetSessionDetail { id }, ResponseBody::SessionDetail(detail) => *detail)
    }

    /// Native session totals and a page of durable turn reports.
    pub async fn session_usage(
        &self,
        session: SessionId,
        page: PageRequest,
    ) -> Result<fleet_protocol::SessionUsage> {
        expect!(self, RequestBody::GetSessionUsage { session, page }, ResponseBody::SessionUsage(usage) => usage)
    }

    /// [`Client::get_session_detail`], or the bare row (no pending
    /// approvals, no capabilities) from a daemon that predates it. The `bool`
    /// says whether the detail is real: `false` means the approvals list is
    /// *unknown*, not empty.
    pub async fn get_session_detail_or_row(&self, id: SessionId) -> Result<(SessionDetail, bool)> {
        match self.get_session_detail(id).await {
            Ok(detail) => Ok((detail, true)),
            Err(ClientError::Unsupported { .. }) => Ok((
                SessionDetail {
                    session: self.get_session(id).await?,
                    pending_approvals: Vec::new(),
                    capabilities: None,
                    plugins: None,
                    stale_legacy_owner: false,
                    fork_commit_unconfirmed: false,
                    dispatch_blocked: None,
                    dispatch_unconfirmed: None,
                    dispatch_repair: None,
                    last_turn_user_item: None,
                    last_turn_hosted_message_id: None,
                    running_turn_user_item: None,
                    running_turn_hosted_message_id: None,
                    background_command: false,
                },
                false,
            )),
            Err(e) => Err(e),
        }
    }

    /// The harness drivers the daemon runs, with their agents and static
    /// capabilities.
    pub async fn list_harnesses(&self) -> Result<Vec<HarnessInfo>> {
        expect!(self, RequestBody::ListHarnesses, ResponseBody::Harnesses(harnesses) => harnesses)
    }

    /// Where Claude Code sessions read settings, memory (`CLAUDE.md`) and
    /// skills from: the sources in force, where they come from, and what
    /// `config.toml` says. A daemon from before the method answers
    /// [`ClientError::Unsupported`] without anything being sent.
    pub async fn claude_setting_sources(&self) -> Result<ClaudeSettingSources> {
        expect!(self, RequestBody::GetClaudeSettingSources, ResponseBody::ClaudeSettingSources(info) => info)
    }

    /// The agent limits: each one's value, where it comes from (stored,
    /// `config.toml`, default), its bounds and when a change applies. A
    /// daemon from before the method answers [`ClientError::Unsupported`]
    /// without anything being sent.
    pub async fn limits(&self) -> Result<fleet_protocol::LimitsInfo> {
        expect!(self, RequestBody::GetLimits, ResponseBody::Limits(info) => info)
    }

    /// Changes agent limits in the daemon, all or nothing, and returns what
    /// is now in force. The daemon checks each value against its bounds and
    /// refuses the request, naming them, for one outside. Live limits apply to the next admission or check; the session
    /// caps at the daemon's next start. A daemon from before the method
    /// answers [`ClientError::Unsupported`] without anything being sent.
    pub async fn set_limits(
        &self,
        changes: impl IntoIterator<Item = fleet_core::limits::LimitSetting>,
    ) -> Result<fleet_protocol::LimitsInfo> {
        let changes = changes
            .into_iter()
            .map(|setting| fleet_protocol::LimitChange {
                key: setting.key().as_str().into(),
                value: setting.value(),
            })
            .collect();
        expect!(self, RequestBody::SetLimits { changes }, ResponseBody::Limits(info) => info)
    }

    /// What the daemon does at start with the sessions the last shutdown
    /// interrupted (feature `sessions.interrupted`).
    pub async fn on_restart(&self) -> Result<fleet_protocol::OnRestartInfo> {
        expect!(self, RequestBody::GetOnRestart, ResponseBody::OnRestart(info) => info)
    }

    /// Stores the choice of what the daemon does at start with interrupted
    /// sessions (`None` forgets it: the default applies). It applies at the
    /// next start.
    pub async fn set_on_restart(
        &self,
        on_restart: Option<fleet_core::model::OnRestart>,
    ) -> Result<fleet_protocol::OnRestartInfo> {
        expect!(self, RequestBody::SetOnRestart { on_restart }, ResponseBody::OnRestart(info) => info)
    }

    /// Resumes interrupted sessions: `Some(ids)`, or every one with `None`
    /// (the daemon refuses an empty selection, so a selection emptied by live
    /// updates never turns into "all"). Mid-turn ones get one continuation
    /// turn when `continue_turns`. `cause` limits the selection to records
    /// with that cause; it needs `sessions.usage_limited`. The client refuses
    /// to send a cause without that feature.
    pub async fn resume_interrupted(
        &self,
        sessions: Option<Vec<SessionId>>,
        continue_turns: bool,
        cause: Option<InterruptionCause>,
    ) -> Result<fleet_protocol::InterruptedOutcome> {
        let all = sessions.is_none();
        let sessions = sessions.unwrap_or_default();
        expect!(self, RequestBody::ResumeInterrupted { sessions, all, continue_turns, cause }, ResponseBody::InterruptedOutcome(o) => o)
    }

    /// Clears the interrupted record of `Some(ids)`, or of every one with
    /// `None`, without resuming them (an empty selection is refused). `cause`
    /// limits the selection to records with that cause; it needs
    /// `sessions.usage_limited`. The client refuses to send a cause without
    /// that feature.
    pub async fn dismiss_interrupted(
        &self,
        sessions: Option<Vec<SessionId>>,
        cause: Option<InterruptionCause>,
    ) -> Result<fleet_protocol::InterruptedOutcome> {
        let all = sessions.is_none();
        let sessions = sessions.unwrap_or_default();
        expect!(self, RequestBody::DismissInterrupted { sessions, all, cause }, ResponseBody::InterruptedOutcome(o) => o)
    }

    /// Whether a turn that fails on a usage or rate limit gets a resume
    /// scheduled. A daemon without the method answers
    /// [`ClientError::Unsupported`] without anything being sent.
    pub async fn usage_resume(&self) -> Result<fleet_protocol::UsageResumeInfo> {
        expect!(self, RequestBody::GetUsageResume, ResponseBody::UsageResume(info) => info)
    }

    /// Stores that choice (`None` forgets it: the default, on, applies).
    pub async fn set_usage_resume(
        &self,
        enabled: Option<bool>,
    ) -> Result<fleet_protocol::UsageResumeInfo> {
        expect!(self, RequestBody::SetUsageResume { enabled }, ResponseBody::UsageResume(info) => info)
    }

    /// Schedules `input` to be sent to `session` at `due_at` (checked by the
    /// daemon: in the future, at most 366 days ahead). A daemon without the
    /// `scheduled_sends` feature answers [`ClientError::Unsupported`]
    /// without anything being sent. `every_s` requires recurring-send support.
    pub async fn schedule_send(
        &self,
        session: SessionId,
        input: fleet_core::event::TurnInput,
        options: fleet_protocol::request::SendOptions,
        due_at: fleet_core::Timestamp,
        every_s: Option<u64>,
    ) -> Result<fleet_core::scheduled::ScheduledSend> {
        expect!(self, RequestBody::ScheduleSend { session, input, options, due_at, every_s }, ResponseBody::ScheduledSend(send) => *send)
    }

    /// Scheduled sends, soonest due first: one session's or every one, in
    /// the given states (empty: every state).
    pub async fn list_scheduled_sends(
        &self,
        session: Option<SessionId>,
        states: Vec<fleet_core::scheduled::ScheduledState>,
        page: PageRequest,
    ) -> Result<Page<fleet_core::scheduled::ScheduledSend>> {
        expect!(self, RequestBody::ListScheduledSends { session, states, page }, ResponseBody::ScheduledSends(page) => page)
    }

    /// One scheduled send.
    pub async fn get_scheduled_send(
        &self,
        id: fleet_core::ScheduledSendId,
    ) -> Result<fleet_core::scheduled::ScheduledSend> {
        expect!(self, RequestBody::GetScheduledSend { id }, ResponseBody::ScheduledSend(send) => *send)
    }

    /// Moves a pending scheduled send and/or replaces its text; with
    /// `expected_revision`, only if it is still at that revision.
    pub async fn update_scheduled_send(
        &self,
        id: fleet_core::ScheduledSendId,
        due_at: Option<fleet_core::Timestamp>,
        text: Option<String>,
        expected_revision: Option<u64>,
    ) -> Result<fleet_core::scheduled::ScheduledSend> {
        expect!(self, RequestBody::UpdateScheduledSend { id, due_at, text, expected_revision }, ResponseBody::ScheduledSend(send) => *send)
    }

    /// Cancels a pending scheduled send.
    pub async fn cancel_scheduled_send(
        &self,
        id: fleet_core::ScheduledSendId,
    ) -> Result<fleet_core::scheduled::ScheduledSend> {
        expect!(self, RequestBody::CancelScheduledSend { id }, ResponseBody::ScheduledSend(send) => *send)
    }

    /// The saved account-proxy (`CLIProxyAPI`) connection with its last check,
    /// or `None` when there is none. A daemon from before the method answers
    /// [`ClientError::Unsupported`] without anything being sent.
    pub async fn get_account_proxy(&self) -> Result<Option<fleet_protocol::AccountProxy>> {
        expect!(self, RequestBody::GetAccountProxy, ResponseBody::AccountProxy(proxy) => proxy)
    }

    /// Checks the proxy at `url` (with the key `key` names) and saves it only
    /// when the check is ok; the result carries the check and, when saved,
    /// the connection. A failed check is an `Ok` result with `check.ok`
    /// false, not an error. A daemon from before the method answers
    /// [`ClientError::Unsupported`] without anything being sent.
    pub async fn set_account_proxy(
        &self,
        url: impl Into<String>,
        key: Option<fleet_core::endpoint::SecretRef>,
    ) -> Result<fleet_protocol::AccountProxyResult> {
        let url = url.into();
        expect!(self, RequestBody::SetAccountProxy { url, key }, ResponseBody::AccountProxyResult(result) => result)
    }

    /// Re-checks the saved account proxy and refreshes its models. A daemon
    /// from before the method answers [`ClientError::Unsupported`] without
    /// anything being sent.
    pub async fn test_account_proxy(&self) -> Result<fleet_protocol::AccountProxyResult> {
        expect!(self, RequestBody::TestAccountProxy, ResponseBody::AccountProxyResult(result) => result)
    }

    /// Forgets the saved account proxy. A daemon from before the method
    /// answers [`ClientError::Unsupported`] without anything being sent.
    pub async fn remove_account_proxy(&self) -> Result<()> {
        self.acknowledged(RequestBody::RemoveAccountProxy).await
    }

    /// Starts fleet-owned OAuth. The client decides whether to open the URL.
    /// Pre-attempt discovery, registration and listener failures are daemon
    /// errors with safe, credential-free messages.
    pub async fn start_mcp_sign_in(&self, name: McpServerName) -> Result<McpSignInStarted> {
        expect!(self, RequestBody::StartMcpSignIn { name }, ResponseBody::McpSignInStarted(started) => started)
    }

    /// Waits for a sign-in to finish, bounded by the daemon's ten-minute expiry.
    /// This long poll uses the attempt deadline instead of the request timeout.
    pub async fn wait_mcp_sign_in(
        &self,
        attempt: fleet_core::McpSignInId,
    ) -> Result<McpSignInResult> {
        let client = self.with_timeout(None);
        expect!(client, RequestBody::WaitMcpSignIn { attempt }, ResponseBody::McpSignInResult(result) => result)
    }

    /// Completes a sign-in using the callback URL pasted by the person.
    /// Invalid callbacks return `InvalidRequest` without consuming the attempt.
    pub async fn finish_mcp_sign_in(
        &self,
        attempt: fleet_core::McpSignInId,
        callback_url: String,
    ) -> Result<McpSignInResult> {
        expect!(self, RequestBody::FinishMcpSignIn { attempt, callback_url }, ResponseBody::McpSignInResult(result) => result)
    }

    /// Cancels a pending sign-in attempt.
    pub async fn cancel_mcp_sign_in(&self, attempt: fleet_core::McpSignInId) -> Result<()> {
        self.acknowledged(RequestBody::CancelMcpSignIn { attempt })
            .await
    }

    /// Deletes the local grant, then attempts provider revocation.
    pub async fn mcp_sign_out(&self, name: McpServerName) -> Result<McpSignOutResult> {
        expect!(self, RequestBody::McpSignOut { name }, ResponseBody::McpSignOutResult(result) => result)
    }

    /// Reads the Canopy account from memory without making a network request.
    pub async fn get_canopy_account(&self) -> Result<CanopyAccount> {
        expect!(self, RequestBody::GetCanopyAccount, ResponseBody::CanopyAccount(account) => account)
    }

    /// Refreshes the Canopy account and entitlements from the network.
    pub async fn refresh_canopy_account(&self) -> Result<CanopyAccount> {
        expect!(self, RequestBody::RefreshCanopyAccount, ResponseBody::CanopyAccount(account) => account)
    }

    /// Sets the Canopy turn-signal preference and returns the updated account.
    /// The daemon manifest gates this method.
    pub async fn set_canopy_telemetry(&self, turn_signal: bool) -> Result<CanopyAccount> {
        expect!(self, RequestBody::SetCanopyTelemetry { turn_signal }, ResponseBody::CanopyAccount(account) => account)
    }

    /// Sets the Canopy telemetry-ingest preference and returns the updated
    /// account. The daemon manifest gates this method.
    pub async fn set_canopy_ingest(&self, ingest: bool) -> Result<CanopyAccount> {
        expect!(self, RequestBody::SetCanopyIngest { ingest }, ResponseBody::CanopyAccount(account) => account)
    }

    /// Starts a Canopy sign-in. The client decides whether to open the URL.
    pub async fn start_canopy_sign_in(&self) -> Result<CanopySignInStarted> {
        expect!(self, RequestBody::StartCanopySignIn, ResponseBody::CanopySignInStarted(started) => started)
    }

    /// Waits for a sign-in to finish, bounded by the attempt's expiry.
    /// This long poll uses the attempt deadline instead of the request timeout.
    pub async fn wait_canopy_sign_in(
        &self,
        attempt: fleet_core::CanopySignInId,
    ) -> Result<CanopySignInResult> {
        let client = self.with_timeout(None);
        expect!(client, RequestBody::WaitCanopySignIn { attempt }, ResponseBody::CanopySignInResult(result) => result)
    }

    /// Completes a sign-in using the callback URL pasted by the person.
    /// Invalid callbacks return `InvalidRequest` without consuming the attempt.
    pub async fn finish_canopy_sign_in(
        &self,
        attempt: fleet_core::CanopySignInId,
        callback_url: String,
    ) -> Result<CanopySignInResult> {
        expect!(self, RequestBody::FinishCanopySignIn { attempt, callback_url }, ResponseBody::CanopySignInResult(result) => result)
    }

    /// Cancels a pending sign-in attempt.
    pub async fn cancel_canopy_sign_in(&self, attempt: fleet_core::CanopySignInId) -> Result<()> {
        self.acknowledged(RequestBody::CancelCanopySignIn { attempt })
            .await
    }

    /// Signs out locally, then attempts provider revocation. `force` signs out
    /// even when a locked OS keychain hides the stored key.
    pub async fn canopy_sign_out(&self, force: bool) -> Result<CanopySignedOut> {
        let options = force.then_some(fleet_core::canopy::CanopySignOutOptions { force });
        expect!(self, RequestBody::CanopySignOut(options), ResponseBody::CanopySignedOut(result) => result)
    }

    /// Mints a single-use Canopy web URL for an absolute site path.
    ///
    /// The path must start with one `/`, not `//`. The URL is returned only
    /// to this caller and its `Debug` output is redacted.
    pub async fn open_canopy_web(&self, path: String) -> Result<CanopyWebLink> {
        if !path.starts_with('/') || path.starts_with("//") {
            return Err(ClientError::Protocol(
                "Canopy web path must start with one `/` and must not start with `//`".into(),
            ));
        }
        expect!(
            self,
            RequestBody::OpenCanopyWeb { path },
            ResponseBody::CanopyWebLink(link) => link
        )
    }

    pub async fn get_remote_messaging(&self) -> Result<RemoteMessaging> {
        expect!(self, RequestBody::GetRemoteMessaging, ResponseBody::RemoteMessaging(settings) => settings)
    }

    /// For channel worktree and model, `Change::Keep` leaves the value in place,
    /// `Change::Reset` clears it and `Change::Set` supplies a value.
    pub async fn set_remote_messaging(&self, change: MessagingChange) -> Result<RemoteMessaging> {
        expect!(self, RequestBody::SetRemoteMessaging(change), ResponseBody::RemoteMessaging(settings) => settings)
    }

    /// Reads Remote Control state from memory.
    pub async fn get_remote_control(&self) -> Result<RemoteControl> {
        expect!(
            self,
            RequestBody::GetRemoteControl,
            ResponseBody::RemoteControl(remote) => remote
        )
    }

    /// Enables or disables Remote Control and optionally changes its name.
    pub async fn set_remote_control(
        &self,
        enabled: Option<bool>,
        name: Option<String>,
    ) -> Result<RemoteControl> {
        expect!(
            self,
            RequestBody::SetRemoteControl { enabled, name },
            ResponseBody::RemoteControl(remote) => remote
        )
    }

    /// Opens a ten-minute pairing link. The link carries a secret.
    pub async fn open_remote_pairing(&self) -> Result<RemotePairingLink> {
        expect!(self, RequestBody::OpenRemotePairing, ResponseBody::RemotePairingLink(link) => link)
    }

    /// Closes the pairing link, if open.
    pub async fn close_remote_pairing(&self) -> Result<()> {
        expect!(self, RequestBody::CloseRemotePairing, ResponseBody::Ok => ())
    }

    /// Approves or declines a pending code pairing request.
    pub async fn decide_remote_pairing(
        &self,
        request: String,
        approve: bool,
    ) -> Result<RemoteControl> {
        expect!(
            self,
            RequestBody::DecideRemotePairing { request, approve },
            ResponseBody::RemoteControl(remote) => remote
        )
    }

    /// Removes a paired Remote Control device.
    pub async fn remove_remote_device(&self, device: String) -> Result<RemoteControl> {
        expect!(
            self,
            RequestBody::RemoveRemoteDevice { device },
            ResponseBody::RemoteControl(remote) => remote
        )
    }

    /// Disconnects a Remote Control session.
    pub async fn disconnect_remote_session(&self, session: String) -> Result<RemoteControl> {
        expect!(
            self,
            RequestBody::DisconnectRemoteSession { session },
            ResponseBody::RemoteControl(remote) => remote
        )
    }

    /// Every managed MCP server in the daemon catalog.
    pub async fn list_mcp_servers(&self) -> Result<Vec<McpServerEntry>> {
        expect!(self, RequestBody::ListMcpServers, ResponseBody::McpServers(entries) => entries)
    }

    /// Reads one managed MCP server. A daemon without this method answers
    /// [`ClientError::Unsupported`] without sending the request.
    pub async fn get_mcp_server(&self, name: McpServerName) -> Result<McpServerEntry> {
        expect!(self, RequestBody::GetMcpServer { name }, ResponseBody::McpServer(entry) => entry)
    }

    /// Creates or replaces a managed MCP server. `expected_revision: None`
    /// requires that the name not exist; `Some(revision)` replaces only that
    /// revision.
    pub async fn put_mcp_server(
        &self,
        config: McpServerConfig,
        expected_revision: Option<u64>,
    ) -> Result<McpServerEntry> {
        expect!(self, RequestBody::PutMcpServer { config, expected_revision }, ResponseBody::McpServer(entry) => entry)
    }

    /// Deletes a managed MCP server and its stored secret values.
    pub async fn remove_mcp_server(&self, name: McpServerName) -> Result<()> {
        self.acknowledged(RequestBody::RemoveMcpServer { name })
            .await
    }

    /// Sets a managed MCP server secret slot, provided its revision is still
    /// `expected_revision`. Secret values are redacted from Debug output.
    pub async fn set_mcp_server_secret(
        &self,
        name: McpServerName,
        slot: McpSecretSlotId,
        value: impl Into<McpSecretValue>,
        expected_revision: u64,
    ) -> Result<McpServerEntry> {
        let value = value.into();
        expect!(self, RequestBody::SetMcpServerSecret { name, slot, value, expected_revision }, ResponseBody::McpServer(entry) => entry)
    }

    /// Clears a managed MCP server secret slot, provided its revision is still
    /// `expected_revision`.
    pub async fn clear_mcp_server_secret(
        &self,
        name: McpServerName,
        slot: McpSecretSlotId,
        expected_revision: u64,
    ) -> Result<McpServerEntry> {
        expect!(self, RequestBody::ClearMcpServerSecret { name, slot, expected_revision }, ResponseBody::McpServer(entry) => entry)
    }

    /// Stores the Claude setting sources in the daemon (`None`: forgets the
    /// stored choice, so `config.toml` applies again) and returns what is now
    /// in force. Claude processes started afterwards get them; running ones
    /// keep theirs until they next start. A daemon from before the method
    /// answers [`ClientError::Unsupported`] without anything being sent.
    pub async fn set_claude_setting_sources(
        &self,
        sources: Option<SettingSources>,
    ) -> Result<ClaudeSettingSources> {
        expect!(self, RequestBody::SetClaudeSettingSources { sources }, ResponseBody::ClaudeSettingSources(info) => info)
    }

    /// Every endpoint profile (stored and from `config.toml`).
    pub async fn list_endpoints(&self) -> Result<Vec<fleet_protocol::EndpointInfo>> {
        expect!(self, RequestBody::ListEndpoints, ResponseBody::Endpoints(endpoints) => endpoints)
    }

    /// Creates or updates a stored endpoint profile (the daemon validates it).
    pub async fn put_endpoint(
        &self,
        profile: fleet_core::EndpointProfile,
    ) -> Result<fleet_protocol::EndpointInfo> {
        expect!(self, RequestBody::PutEndpoint { profile }, ResponseBody::Endpoint(info) => info)
    }

    /// Deletes a stored endpoint profile.
    pub async fn remove_endpoint(&self, id: fleet_core::EndpointId) -> Result<()> {
        expect!(self, RequestBody::RemoveEndpoint { id }, ResponseBody::Ok => ())
    }

    /// Sends one cheap request through the profile's resolved route.
    pub async fn test_endpoint(
        &self,
        id: fleet_core::EndpointId,
    ) -> Result<fleet_protocol::EndpointTest> {
        expect!(self, RequestBody::TestEndpoint { id }, ResponseBody::EndpointTest(test) => test)
    }

    /// Live gateway-route statistics of a session (`None` when it has no live
    /// route): requests, rejections, attribution, and for an account proxy
    /// the accounts that served it.
    pub async fn session_route(
        &self,
        id: SessionId,
    ) -> Result<Option<fleet_protocol::SessionRoute>> {
        expect!(self, RequestBody::GetSessionRoute { id }, ResponseBody::SessionRoute(route) => route)
    }

    // -- plugins ----------------------------------------------------------------

    pub const APPROVAL_COPY_NOTICE: &str = "The running Fleet daemon is older than this command and cannot list switched-off copies. They show after the person restarts Fleet.";

    pub fn approval_copy_notice(&self) -> Option<&'static str> {
        use fleet_protocol::handshake::feature::EXTENSION_COPIES;
        (!self.manifest().has_feature(EXTENSION_COPIES)).then_some(Self::APPROVAL_COPY_NOTICE)
    }

    pub async fn extension_approvals(
        &self,
        after: Option<fleet_core::plugins::ApprovalCursor>,
    ) -> Result<fleet_core::plugins::ApprovalPage> {
        use fleet_protocol::handshake::feature::EXTENSION_APPROVAL_SNAPSHOT;
        let snapshot = self.manifest().has_feature(EXTENSION_APPROVAL_SNAPSHOT);
        if !snapshot && after.is_some() {
            return Err(ClientError::ApprovalSnapshotUnsupported);
        }
        let mut page = expect!(self, RequestBody::ListExtensionApprovals { after }, ResponseBody::ExtensionApprovals(page) => page)?;
        if !snapshot && page.next.is_some() {
            return Err(ClientError::ApprovalSnapshotUnsupported);
        }
        if self.approval_copy_notice().is_some() {
            page.session_totals = None;
            for row in &mut page.rows {
                row.session_copies = None;
            }
        }
        Ok(page)
    }

    pub async fn edit_extension_approval(
        &self,
        key: fleet_core::plugins::ApprovalKey,
        action: fleet_core::plugins::ApprovalAction,
    ) -> Result<String> {
        use fleet_core::plugins::{ApprovalAction::Disable, ApprovalScope::Project};
        let removing = matches!((key.scope, action), (Project(_), Disable));
        let notice = self.approval_copy_notice().filter(|_| removing);
        expect!(self, RequestBody::EditExtensionApproval { key, action }, ResponseBody::ExtensionApprovalEdited(message) => notice.map_or(message, str::to_owned))
    }

    /// The plugin catalog with each plugin's inventory.
    pub async fn list_plugins(&self) -> Result<Vec<PluginEntry>> {
        expect!(self, RequestBody::ListPlugins, ResponseBody::Plugins(plugins) => plugins)
    }

    /// Ingests a plugin (any layout) from a directory or git URL.
    pub async fn add_plugin(&self, source: PluginSource) -> Result<PluginEntry> {
        expect!(self, RequestBody::AddPlugin { source }, ResponseBody::Plugin(plugin) => plugin)
    }

    /// Removes a plugin from the catalog and every stored selection.
    pub async fn remove_plugin(&self, name: impl Into<CompactString>) -> Result<()> {
        self.remove_plugin_with_lists(name.into(), false).await
    }

    pub async fn remove_plugin_with_lists(
        &self,
        name: CompactString,
        delete_lists: bool,
    ) -> Result<()> {
        self.acknowledged(RequestBody::RemovePlugin { name, delete_lists })
            .await
    }

    /// Ingests every plugin of a marketplace repository.
    pub async fn add_marketplace(&self, source: PluginSource) -> Result<Vec<PluginEntry>> {
        expect!(self, RequestBody::AddMarketplace { source, only: Vec::new() }, ResponseBody::Plugins(plugins) => plugins)
    }

    /// Ingests only the plugins of a marketplace repository whose manifest
    /// names are in `only` (what the user kept ticked after
    /// [`Client::preview_marketplace`]). An empty `only` adds every plugin,
    /// like [`Client::add_marketplace`].
    ///
    /// # Errors
    ///
    /// [`ClientError::Unsupported`] (nothing sent) when `only` is not empty
    /// and the daemon predates `preview_marketplace`: it would ignore the
    /// filter and add everything. A name the source does not hold is the
    /// daemon's `InvalidRequest`, and nothing is added.
    pub async fn add_marketplace_only(
        &self,
        source: PluginSource,
        only: Vec<CompactString>,
    ) -> Result<Vec<PluginEntry>> {
        if !only.is_empty() && !self.manifest().serves_method("preview_marketplace") {
            return Err(ClientError::Unsupported {
                method: "preview_marketplace",
            });
        }
        expect!(self, RequestBody::AddMarketplace { source, only }, ResponseBody::Plugins(plugins) => plugins)
    }

    /// Reads a marketplace source and reports what [`Client::add_marketplace`]
    /// would add, storing nothing: each plugin with its inventory and effect
    /// on the catalog, and the directories that were not readable as plugins.
    /// A repository source is cloned and the clone discarded, so a preview
    /// followed by an add fetches twice.
    pub async fn preview_marketplace(&self, source: PluginSource) -> Result<MarketplacePreview> {
        expect!(self, RequestBody::PreviewMarketplace { source }, ResponseBody::MarketplacePreview(preview) => preview)
    }

    /// Re-reads a catalog plugin from the source it was added from. The
    /// result says whether its content changed.
    ///
    /// A daemon that predates `update_plugin` is asked to add the recorded
    /// source again (the same effect, minus the check that the source still
    /// provides the same name).
    pub async fn update_plugin(&self, name: impl Into<CompactString>) -> Result<PluginUpdate> {
        let name = name.into();
        if self.manifest().serves_method("update_plugin") {
            return expect!(self, RequestBody::UpdatePlugin { name }, ResponseBody::PluginUpdated(update) => update);
        }
        let catalog = self.list_plugins().await?;
        let Some(before) = catalog.into_iter().find(|p| p.name == name) else {
            return Err(ClientError::Daemon(fleet_protocol::ProtoError::not_found(
                format!("plugin `{name}`"),
            )));
        };
        let plugin = self.add_plugin(before.source.clone()).await?;
        let changed = plugin.root != before.root;
        Ok(PluginUpdate { plugin, changed })
    }

    /// Where each catalog plugin is selected (only plugins that are selected
    /// somewhere are listed).
    pub async fn plugin_usage(&self) -> Result<Vec<PluginUsage>> {
        expect!(self, RequestBody::ListPluginUsage, ResponseBody::PluginUsage(usage) => usage)
    }

    /// A session's plugin selection and whether its harness has applied it.
    pub async fn session_plugins(&self, session: SessionId) -> Result<SessionPluginsInfo> {
        expect!(self, RequestBody::GetSessionPlugins { session }, ResponseBody::SessionPlugins(info) => info)
    }

    /// A session's skills and commands (what its composer's `/` menu lists),
    /// with its plugin selection laid over the harness's own list.
    pub async fn session_commands(&self, session: SessionId) -> Result<SessionCommands> {
        expect!(self, RequestBody::GetSessionCommands { session }, ResponseBody::SessionCommands(set) => set)
    }

    /// Replaces a session's plugin selection; applied at its next turn.
    pub async fn set_session_plugins(
        &self,
        session: SessionId,
        enabled_plugins: Vec<CompactString>,
        disabled_skills: Vec<SkillRef>,
    ) -> Result<SessionPluginsInfo> {
        expect!(
            self,
            RequestBody::SetSessionPlugins { session, enabled_plugins, disabled_skills, mcp_servers: None },
            ResponseBody::SessionPlugins(info) => info
        )
    }

    /// Replaces plugins and optionally managed servers; absent keeps the stored servers.
    pub async fn set_session_plugins_with_mcp(
        &self,
        session: SessionId,
        enabled_plugins: Vec<CompactString>,
        disabled_skills: Vec<SkillRef>,
        mcp_servers: Option<Vec<CompactString>>,
    ) -> Result<SessionPluginsInfo> {
        expect!(self, RequestBody::SetSessionPlugins { session, enabled_plugins, disabled_skills, mcp_servers }, ResponseBody::SessionPlugins(info) => info)
    }

    /// Stored selections enabling a managed server, with bounded session ids.
    pub async fn list_mcp_server_usage(
        &self,
        name: fleet_core::mcp_servers::McpServerName,
    ) -> Result<fleet_core::mcp_servers::McpServerUsage> {
        expect!(self, RequestBody::ListMcpServerUsage { name }, ResponseBody::McpServerUsage(usage) => usage)
    }

    /// Changes a session's plugin selection incrementally; applied at its
    /// next turn.
    pub async fn update_session_plugins(
        &self,
        session: SessionId,
        patch: PluginPatch,
    ) -> Result<SessionPluginsInfo> {
        expect!(self, RequestBody::UpdateSessionPlugins { session, patch }, ResponseBody::SessionPlugins(info) => info)
    }

    /// A project's default plugin selection.
    pub async fn project_plugins(&self, project: ProjectId) -> Result<PluginSelection> {
        expect!(self, RequestBody::GetProjectPlugins { project }, ResponseBody::ProjectPlugins(reply) => reply.selection)
    }

    /// Replaces a project's default plugin selection.
    pub async fn set_project_plugins(
        &self,
        project: ProjectId,
        selection: PluginSelection,
    ) -> Result<PluginSelection> {
        let mcp_servers = Some(selection.mcp_servers.clone());
        self.set_project_plugins_with_mcp(project, selection, mcp_servers)
            .await
    }

    /// Replaces project plugins, optionally replacing managed server choices.
    pub async fn set_project_plugins_with_mcp(
        &self,
        project: ProjectId,
        mut selection: PluginSelection,
        mcp_servers: Option<Vec<CompactString>>,
    ) -> Result<PluginSelection> {
        selection.extensions.clear();
        expect!(self, RequestBody::SetProjectPlugins { project, selection, mcp_servers }, ResponseBody::ProjectPlugins(reply) => reply.selection)
    }

    /// Changes a project's default plugin selection incrementally.
    pub async fn update_project_plugins(
        &self,
        project: ProjectId,
        patch: PluginPatch,
    ) -> Result<PluginSelection> {
        Ok(self.patch_project_plugins(project, patch).await?.selection)
    }

    pub async fn patch_project_plugins(
        &self,
        project: ProjectId,
        patch: PluginPatch,
    ) -> Result<fleet_protocol::response::ProjectPluginsReply> {
        let removing = patch.disabled_extensions().next().is_some();
        let mut reply = expect!(self, RequestBody::UpdateProjectPlugins { project, patch }, ResponseBody::ProjectPlugins(reply) => reply)?;
        if removing && let Some(notice) = self.approval_copy_notice() {
            reply.copies = notice.into();
        }
        Ok(reply)
    }

    /// Creates a session (and starts its first turn if
    /// `initial_prompt` is set).
    pub async fn create_session(&self, params: CreateSession) -> Result<Session> {
        expect!(self, RequestBody::CreateSession(params), ResponseBody::Session(session) => session)
    }

    /// Creates a session and returns its initial prompt submission result.
    pub async fn create_session_with_turn(
        &self,
        params: CreateSession,
    ) -> Result<SessionCreateReceipt> {
        expect!(self, RequestBody::CreateSessionWithTurn(params), ResponseBody::SessionCreated(receipt) => receipt)
    }

    /// Starts a turn. Input with attachments needs a daemon that takes them
    /// ([`Client::can_attach`]); an older one answers
    /// [`ClientError::Unsupported`] without anything being sent, because it
    /// would drop the files and send the text.
    pub async fn send_turn(&self, session: SessionId, input: TurnInput) -> Result<TurnId> {
        self.send_turn_with_options(
            session,
            input,
            fleet_protocol::request::SendOptions::default(),
        )
        .await
    }

    /// Atomically checks `if_state`, then starts a turn or steers the active one.
    /// Returns the new or steered turn id. Older daemons refuse these options locally.
    pub async fn send_turn_with_options(
        &self,
        session: SessionId,
        input: TurnInput,
        options: fleet_protocol::request::SendOptions,
    ) -> Result<TurnId> {
        self.check_attachments(&input, "send_turn")?;
        expect!(self, RequestBody::SendTurn { session, input, options, if_busy: fleet_protocol::request::SendTurnIfBusy::Queue, source_label: None }, ResponseBody::TurnStarted { turn } => turn)
    }

    /// Sends a turn with a caller-supplied key, or generates one when omitted.
    /// Use on a connection that opted into [`ConnectOptions::queued_turn_replies`](crate::ConnectOptions::queued_turn_replies).
    /// `source_label` is what the sending program calls itself (shown as
    /// "Sent from <label>"; display text only, and an older daemon ignores
    /// it).
    pub async fn submit_turn(
        &self,
        session: SessionId,
        input: TurnInput,
        options: fleet_protocol::request::SendOptions,
        if_busy: fleet_protocol::request::SendTurnIfBusy,
        mut meta: RequestMeta,
        source_label: Option<CompactString>,
    ) -> Result<TurnSubmission> {
        self.check_attachments(&input, "send_turn")?;
        let hold = (meta.next_turn || meta.hold_if_busy) && meta.idempotency_key.is_none();
        if hold {
            meta.delegate_fallback_key
                .get_or_insert_with(|| TurnId::new().to_string().into());
        } else {
            meta.idempotency_key
                .get_or_insert_with(|| TurnId::new().to_string().into());
        }
        let body = RequestBody::SendTurn {
            session,
            input,
            options,
            if_busy,
            source_label,
        };
        match self.request_with(meta, body).await? {
            ResponseBody::TurnStarted { turn } => Ok(TurnSubmission::Started(turn)),
            ResponseBody::TurnReplayed { turn, state } => Ok(TurnSubmission::Replayed(turn, state)),
            ResponseBody::TurnHeld { turn, .. } if hold => Ok(TurnSubmission::Held(turn)),
            ResponseBody::TurnQueued {
                turn,
                queue_position,
            } => Ok(TurnSubmission::Queued {
                turn,
                queue_position,
            }),
            other => Err(ClientError::unexpected("send_turn", &other)),
        }
    }

    /// Injects input into the running turn (attachments as for
    /// [`Client::send_turn`]).
    pub async fn steer(&self, session: SessionId, input: TurnInput) -> Result<()> {
        self.check_attachments(&input, "steer")?;
        self.acknowledged(RequestBody::Steer {
            session,
            input,
            source_label: None,
        })
        .await
    }

    /// Whether the daemon takes files attached to a message
    /// (`TurnInput::attachments`, `stage_attachment`).
    #[must_use]
    pub fn can_attach(&self) -> bool {
        self.manifest()
            .has_feature(fleet_protocol::handshake::feature::TURN_ATTACHMENTS)
    }

    fn check_attachments(&self, input: &TurnInput, method: &'static str) -> Result<()> {
        if input.attachments.is_empty() || self.can_attach() {
            Ok(())
        } else {
            Err(ClientError::Unsupported { method })
        }
    }

    /// Uploads `data` (a pasted screenshot) for a message to `session`; the
    /// answer's `path` goes in `TurnInput::attachments`. See
    /// `RequestBody::StageAttachment`.
    pub async fn stage_attachment(
        &self,
        session: SessionId,
        name: String,
        data: Vec<u8>,
    ) -> Result<StagedAttachment> {
        expect!(self, RequestBody::StageAttachment { session, name, data }, ResponseBody::AttachmentStaged(staged) => staged)
    }

    /// Interrupts the running turn (children are not touched).
    pub async fn interrupt(&self, session: SessionId) -> Result<()> {
        self.interrupt_scoped(session, StopScope::Session).await
    }

    /// Interrupts the running turn; with [`StopScope::Tree`] also those of
    /// every descendant.
    pub async fn interrupt_scoped(&self, session: SessionId, scope: StopScope) -> Result<()> {
        self.acknowledged(RequestBody::Interrupt { session, scope })
            .await
    }

    /// Whether the daemon takes structured answers (`Decision::Answers`) and
    /// sends structured questions (`feature::APPROVAL_QUESTIONS`).
    #[must_use]
    pub fn can_answer_questions(&self) -> bool {
        self.manifest()
            .has_feature(fleet_protocol::handshake::feature::APPROVAL_QUESTIONS)
    }

    /// Answers a pending approval request. `Decision::Answers` is refused
    /// locally (`Unsupported`) by a daemon without structured questions,
    /// which could not decode it.
    pub async fn respond_approval(
        &self,
        session: SessionId,
        request: RequestId,
        decision: Decision,
    ) -> Result<()> {
        if matches!(decision, Decision::Answers { .. }) && !self.can_answer_questions() {
            return Err(ClientError::Unsupported {
                method: "respond_approval",
            });
        }
        self.acknowledged(RequestBody::RespondApproval {
            session,
            request,
            decision,
        })
        .await
    }

    /// Withdraw an unanswered plan without resuming its session.
    pub async fn dismiss_plan(&self, session: SessionId, request: RequestId) -> Result<()> {
        self.acknowledged(RequestBody::DismissPlan { session, request })
            .await
    }

    /// Start a daemon-owned job or read its private result.
    pub async fn background_job(
        &self,
        session: SessionId,
        action: fleet_protocol::request::BackgroundAction,
    ) -> Result<fleet_protocol::response::BackgroundJob> {
        expect!(self, RequestBody::BackgroundJob { session, action }, ResponseBody::BackgroundJob(job) => job)
    }

    pub async fn background_jobs(
        &self,
        session: SessionId,
    ) -> Result<Vec<fleet_protocol::response::JobSummary>> {
        let action = fleet_protocol::request::BackgroundAction::List;
        expect!(self, RequestBody::BackgroundJob { session, action }, ResponseBody::BackgroundJobs(jobs) => jobs)
    }

    /// Releases the session's harness process, keeping it resumable.
    pub async fn park_session(&self, id: SessionId) -> Result<()> {
        self.acknowledged(RequestBody::ParkSession { id }).await
    }

    /// Ends the session (its children keep running).
    pub async fn stop_session(&self, id: SessionId) -> Result<()> {
        self.stop_session_scoped(id, StopScope::Session).await
    }

    /// Ends the session; with [`StopScope::Tree`] also every descendant.
    pub async fn stop_session_scoped(&self, id: SessionId, scope: StopScope) -> Result<()> {
        self.acknowledged(RequestBody::StopSession { id, scope })
            .await
    }

    /// Reopens a `stopped` session as `parked`, so its next message resumes
    /// the native conversation. A parked or live session is left as it is.
    /// The daemon refuses (`Unsupported`, with the reason) a stopped session
    /// whose harness cannot resume or that has no native id. A daemon from
    /// before the method answers [`ClientError::Unsupported`] without
    /// sending anything.
    pub async fn resume_session(&self, id: SessionId) -> Result<ResumeOutcome> {
        self.resume_session_scoped(id, StopScope::Session).await
    }

    /// Forks a settled top-level session into a new one beside it, on a
    /// native fork of its conversation, and answers the new row. The daemon
    /// refuses (with the reason) a harness that cannot fork, a session with
    /// no history yet or one whose turn is running. A daemon from before the
    /// method answers [`ClientError::Unsupported`] without sending anything.
    pub async fn fork_session(&self, id: SessionId) -> Result<Session> {
        expect!(self, RequestBody::ForkSession { id }, ResponseBody::Session(session) => session)
    }

    /// Compacts a session's conversation in place. Turn-based harnesses
    /// return their turn and queue status. Codex returns a thread operation;
    /// `observe` waits for a thread observation without attributing it.
    /// A daemon without compaction support returns [`ClientError::Unsupported`].
    pub async fn compact_session(
        &self,
        id: SessionId,
        instructions: Option<String>,
        confirm: bool,
        observe: bool,
    ) -> Result<CompactResult> {
        match self
            .request(RequestBody::CompactSession {
                id,
                instructions,
                confirm,
                observe,
            })
            .await?
        {
            ResponseBody::CompactStarted {
                turn,
                queued,
                own_session,
            } => Ok(CompactResult::Turn(CompactStarted {
                turn,
                queued,
                own_session,
            })),
            ResponseBody::CompactThread(result) => Ok(CompactResult::Thread(result)),
            _ => Err(ClientError::Protocol(
                "unexpected response to compact_session".into(),
            )),
        }
    }

    /// [`Client::resume_session`]; with [`StopScope::Tree`] also reopens the
    /// stopped descendants (those that cannot be are listed in the outcome).
    pub async fn resume_session_scoped(
        &self,
        id: SessionId,
        scope: StopScope,
    ) -> Result<ResumeOutcome> {
        expect!(self, RequestBody::ResumeSession { id, scope }, ResponseBody::Resumed(outcome) => outcome)
    }

    /// One page of a session's transcript, oldest first.
    pub async fn transcript(&self, session: SessionId, page: PageRequest) -> Result<Page<Item>> {
        expect!(self, RequestBody::GetTranscript { session, page, before: None }, ResponseBody::Transcript(page) => page)
    }

    /// One page of a session's transcript, **backward**: the newest `limit`
    /// items older than `before` (`None` = from the newest), ascending
    /// within the page. `next` is the cursor for the next older page.
    pub async fn transcript_before(
        &self,
        session: SessionId,
        before: Option<String>,
        limit: u32,
    ) -> Result<Page<Item>> {
        let before = Some(before.unwrap_or_default());
        expect!(self, RequestBody::GetTranscript {
                session,
                page: PageRequest::first(limit),
                before,
            }, ResponseBody::Transcript(page) => page)
    }

    /// Renames a session, closes/reopens its tab (`hidden`) or moves it
    /// (`tab_order`). Closing a live session stops it; reopening does not
    /// restart it. Returns the updated session.
    pub async fn update_session(
        &self,
        id: SessionId,
        title: Option<CompactString>,
        hidden: Option<bool>,
        tab_order: Option<i64>,
    ) -> Result<Session> {
        expect!(self, RequestBody::UpdateSession {
                id,
                title,
                hidden,
                tab_order,
                focus: None,
                pinned: None,
            }, ResponseBody::Session(session) => session)
    }

    /// Pins (`true`) or unpins (`false`) a session; returns the updated row.
    /// Setting what is already there changes nothing. Refused locally by a
    /// daemon without `pins` ([`Client::require_pins`]); list the pinned
    /// sessions with `SessionFilter::pinned` after that check.
    pub async fn set_session_pinned(&self, id: SessionId, pinned: bool) -> Result<Session> {
        self.require_pins()?;
        expect!(self, RequestBody::UpdateSession {
                id,
                title: None,
                hidden: None,
                tab_order: None,
                pinned: Some(pinned),
                focus: None,
            }, ResponseBody::Session(session) => session)
    }

    /// Turns Focus Mode on or off (`Session.focus`). The daemon refuses `on`
    /// with `Unsupported` and a reason for a session that cannot use
    /// `fleet_send_focused_response`. A daemon without `session.focus` would
    /// ignore the field, so this fails with [`ClientError::Unsupported`]
    /// before it sends anything. Returns the updated session.
    pub async fn set_session_focus(&self, id: SessionId, on: bool) -> Result<Session> {
        if !self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_FOCUS)
        {
            return Err(ClientError::Unsupported {
                method: "update_session",
            });
        }
        expect!(self, RequestBody::UpdateSession {
                id,
                title: None,
                hidden: None,
                tab_order: None,
                focus: Some(on),
                pinned: None,
            }, ResponseBody::Session(session) => session)
    }

    /// Changes a session's model, reasoning effort, permission mode or speed.
    /// A speed (`None` = keep) applies with the next turn; Codex alone offers
    /// it, with ultrafast requiring account/model catalog support.
    /// For the model and effort, [`Change::Keep`] leaves it alone,
    /// [`Change::Set`] sets it and [`Change::Reset`] goes back to the
    /// default; they reach the harness before the session's next turn (a
    /// running turn is never touched). A `permission_mode` (`None` = keep)
    /// reaches a live harness at once when it can switch in place, else the
    /// session restarts in it before its next turn. Returns the updated
    /// session.
    ///
    /// A daemon from before the method answers [`ClientError::Unsupported`]
    /// without sending anything, and so does one without the
    /// [`SESSION_SETTINGS_PERMISSION_MODE`](fleet_protocol::handshake::feature::SESSION_SETTINGS_PERMISSION_MODE)
    /// feature when a mode is given (it would silently ignore it). A speed
    /// similarly requires [`SESSION_SPEED`](fleet_protocol::handshake::feature::SESSION_SPEED).
    pub async fn update_session_settings(
        &self,
        id: SessionId,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        permission_mode: Option<fleet_core::model::PermissionMode>,
        speed: Option<fleet_core::SessionSpeed>,
    ) -> Result<Session> {
        if permission_mode.is_some()
            && !self
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSION_SETTINGS_PERMISSION_MODE)
        {
            return Err(ClientError::Unsupported {
                method: "update_session_settings.permission_mode",
            });
        }
        expect!(self, RequestBody::UpdateSessionSettings {
                id,
                model,
                reasoning_effort,
                permission_mode,
                speed,
                handoff: None,
            }, ResponseBody::Session(session) => session)
    }

    /// Queues or cancels a harness handoff (`update_session_settings` with
    /// `handoff`): with `queue`, `model` and `reasoning_effort` are the new
    /// harness's, and the next turn of a person or an agent applies it. Refused locally
    /// with [`ClientError::Unsupported`] when the daemon does not list
    /// `session.handoff` (an older daemon would apply the model to the
    /// current harness).
    pub async fn queue_handoff(
        &self,
        id: SessionId,
        handoff: fleet_protocol::HandoffChange,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
    ) -> Result<Session> {
        expect!(self, RequestBody::UpdateSessionSettings {
                id,
                model,
                reasoning_effort,
                permission_mode: None,
                speed: None,
                handoff: Some(handoff),
            }, ResponseBody::Session(session) => session)
    }

    /// Saves exactly the orphaned model choice revision that resume reported.
    pub async fn reaffirm_model_choice(
        &self,
        id: SessionId,
        revision: RequestId,
    ) -> Result<Session> {
        expect!(self, RequestBody::ReaffirmModelChoice { id, revision }, ResponseBody::Session(session) => session)
    }

    /// Changes an existing conversation's authentication. `None` explicitly
    /// selects native authentication. A live idle session is parked; its
    /// next message resumes the same native conversation with this choice.
    pub async fn update_session_endpoint(
        &self,
        id: SessionId,
        endpoint: Option<EndpointId>,
    ) -> Result<Session> {
        if !self
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_ENDPOINT)
        {
            return Err(ClientError::Unsupported {
                method: "update_session_endpoint",
            });
        }
        expect!(self, RequestBody::UpdateSessionEndpoint { id, endpoint }, ResponseBody::Session(session) => session)
    }

    /// Confirms a saved ACP binding without opening a session. The daemon
    /// accepts this only from the person that owns it.
    pub async fn repair_acp_binding(&self, id: SessionId) -> Result<Session> {
        expect!(self, RequestBody::RepairAcpBinding { id }, ResponseBody::Session(session) => session)
    }

    /// Returns one page of the verified owner's ACP lifecycle fences.
    pub async fn acp_fences(
        &self,
        after: Option<OperationId>,
    ) -> Result<fleet_protocol::response::AcpFencePage> {
        expect!(self, RequestBody::AcpFences { after, retry: None }, ResponseBody::AcpFences(page) => page)
    }

    /// Rechecks a rowless close or retries a provably unsent fork discard on its recorded route.
    pub async fn retry_acp_fence(&self, attempt: OperationId) -> Result<()> {
        self.acknowledged(RequestBody::AcpFences {
            after: None,
            retry: Some(attempt),
        })
        .await
    }

    /// Sets the tab order of a worktree: the listed top-level sessions get
    /// positions `0..n` in the order given (at most 1024).
    pub async fn reorder_tabs(&self, worktree: WorktreeId, sessions: Vec<SessionId>) -> Result<()> {
        self.acknowledged(RequestBody::ReorderTabs { worktree, sessions })
            .await
    }

    /// Moves `project` just `place` `anchor` in the user's project order.
    /// Changes arrive as `project_upserted` events.
    pub async fn move_project(
        &self,
        project: ProjectId,
        anchor: ProjectId,
        place: Place,
    ) -> Result<()> {
        self.acknowledged(RequestBody::MoveProject {
            project,
            anchor,
            place,
        })
        .await
    }

    /// Moves `worktree` just `place` `anchor`, a worktree of the same
    /// project. Changes arrive as `worktree_upserted` events.
    pub async fn move_worktree(
        &self,
        worktree: WorktreeId,
        anchor: WorktreeId,
        place: Place,
    ) -> Result<()> {
        self.acknowledged(RequestBody::MoveWorktree {
            worktree,
            anchor,
            place,
        })
        .await
    }

    /// Moves `session` (and so its delegate subtree) just `place` `anchor`,
    /// a sibling: a top-level session of the same worktree, or a delegate of
    /// the same parent. Changes arrive as `session_upserted` events.
    pub async fn move_session(
        &self,
        session: SessionId,
        anchor: SessionId,
        place: Place,
    ) -> Result<()> {
        self.acknowledged(RequestBody::MoveSession {
            session,
            anchor,
            place,
        })
        .await
    }

    /// The open (not closed) tabs of a worktree in tab order: its top-level,
    /// non-hidden sessions.
    pub async fn list_tabs(&self, worktree: WorktreeId) -> Result<Vec<Session>> {
        self.all_sessions(SessionFilter {
            worktree: Some(worktree),
            top_level: true,
            ..SessionFilter::default()
        })
        .await
    }

    /// One page of the delegations `parent` started (queued, running and
    /// settled), in creation order.
    pub async fn list_delegations(
        &self,
        parent: SessionId,
        page: PageRequest,
    ) -> Result<Page<Delegation>> {
        self.list_delegation_rows(parent, page)
            .await
            .map(|page| page.map_items(|row| row.delegation))
    }

    /// One page of delegations with any read-time diagnostics.
    pub async fn list_delegation_rows(
        &self,
        parent: SessionId,
        page: PageRequest,
    ) -> Result<Page<DelegationRow>> {
        expect!(self, RequestBody::ListDelegations { parent, page }, ResponseBody::Delegations(page) => page)
    }

    /// One page of the delegations waiting for admission across the daemon
    /// (`waiting_on` set) or with no sign of work (`silent` set), by child id.
    /// Only for a daemon that advertises `delegation.waiting_on`.
    pub async fn list_queued_delegations(&self, page: PageRequest) -> Result<Page<Delegation>> {
        expect!(self, RequestBody::ListQueuedDelegations { page }, ResponseBody::Delegations(page) => page.map_items(|row| row.delegation))
    }

    /// Every delegation waiting for admission or with no sign of work across the daemon.
    pub async fn all_queued_delegations(&self) -> Result<Vec<Delegation>> {
        collect_pages(|page| self.list_queued_delegations(page)).await
    }

    /// Every delegation `parent` started.
    pub async fn all_delegations(&self, parent: SessionId) -> Result<Vec<Delegation>> {
        collect_pages(|page| self.list_delegations(parent, page)).await
    }

    /// Every delegation `parent` started with any read-time diagnostics.
    pub async fn all_delegation_rows(&self, parent: SessionId) -> Result<Vec<DelegationRow>> {
        collect_pages(|page| self.list_delegation_rows(parent, page)).await
    }

    /// One page of inspection-only delivery outcomes under `parent`.
    pub async fn list_delegation_delivery(
        &self,
        parent: SessionId,
        page: PageRequest,
    ) -> Result<Page<DelegationDeliveryOutcome>> {
        expect!(self, RequestBody::ListDelegationDelivery { parent, page }, ResponseBody::DelegationDelivery(page) => page)
    }

    /// Every recorded inspection-only delivery outcome under `parent`.
    pub async fn all_delegation_delivery(
        &self,
        parent: SessionId,
    ) -> Result<Vec<DelegationDeliveryOutcome>> {
        collect_pages(|page| self.list_delegation_delivery(parent, page)).await
    }

    /// Reads part of a blob (a tool output kept out of its item): about
    /// `limit` bytes from `offset` as text; follow `next` for the rest.
    pub async fn blob_chunk(&self, blob: &str, offset: u64, limit: u32) -> Result<BlobChunk> {
        expect!(self, RequestBody::GetBlob {
                blob: blob.to_owned(),
                offset,
                limit,
            }, ResponseBody::Blob(chunk) => chunk)
    }

    /// A session's whole transcript.
    pub async fn all_transcript(&self, session: SessionId) -> Result<Vec<Item>> {
        collect_pages(|page| self.transcript(session, page)).await
    }
}

/// Follows page cursors until the list ends, at the largest page size.
async fn collect_pages<T, F, Fut>(mut fetch: F) -> Result<Vec<T>>
where
    F: FnMut(PageRequest) -> Fut,
    Fut: Future<Output = Result<Page<T>>>,
{
    let mut items = Vec::new();
    let mut page = PageRequest::first(MAX_PAGE);
    loop {
        let Page { items: more, next } = fetch(page).await?;
        items.extend(more);
        match next {
            Some(after) => {
                page = PageRequest {
                    limit: MAX_PAGE,
                    after: Some(after),
                };
            }
            None => return Ok(items),
        }
    }
}
