//! End-to-end coverage for GitHub pull-request status in the daemon.
//!
//! The HTTP server below is local and records only method, path, and body.
//! It never reads or stores request headers, so GitHub credentials cannot
//! enter the test records.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "integration tests: setup failures should identify their fixture"
)]

use crate::test_tempdir as tempfile;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fleet_core::model::{Project, ProjectSource, WorktreeState, WorktreeStatus};
use fleet_core::pull_request::{MergeQueuePhase, PullRequest, PullRequestState};
use fleet_core::{ProjectId, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_github::{StaticToken, Token, TokenSource};
use fleet_proc::Supervisor;
use fleet_protocol::event::SubscriptionFilter;
use fleet_protocol::page::PageRequest;
use fleet_protocol::{EventBody, GithubAuth, RequestBody, ResponseBody};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request as HttpRequest, Response as HttpResponse, StatusCode};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const GITHUB_ORIGIN: &str = "https://github.com/acme/widgets.git";
const NON_GITHUB_ORIGIN: &str = "https://example.invalid/acme/widgets.git";
const TEST_BRANCH: &str = "feature/pr-status";
const TEST_PR_NUMBER: u32 = 42;
const WAIT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrFixture {
    Open,
    Queued,
    Merged,
}

#[derive(Debug, Clone)]
struct ObservedRequest {
    method: Method,
    path: String,
    body: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RequestCounts {
    rest: usize,
    graphql: usize,
    other: usize,
}

impl RequestCounts {
    fn at_least(self, minimum: Self) -> bool {
        self.rest >= minimum.rest && self.graphql >= minimum.graphql
    }
}

#[expect(
    clippy::print_stdout,
    reason = "the integration task asks for exact local stub request counts"
)]
fn report_counts(scenario: &str, counts: RequestCounts) {
    println!(
        "GitHub stub {scenario}: REST={} GraphQL={} other={}",
        counts.rest, counts.graphql, counts.other
    );
}

struct StubState {
    pr: Mutex<PrFixture>,
    requests: Mutex<Vec<ObservedRequest>>,
    request_added: Notify,
    block_response: std::sync::atomic::AtomicBool,
    release_response: Notify,
}

/// Local HTTP endpoint configured as the GitHub API and GraphQL host.
struct GithubStub {
    base_url: String,
    state: Arc<StubState>,
    stop: CancellationToken,
}

impl GithubStub {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local GitHub stub");
        let address = listener.local_addr().expect("local stub address");
        let state = Arc::new(StubState {
            pr: Mutex::new(PrFixture::Open),
            requests: Mutex::new(Vec::new()),
            request_added: Notify::new(),
            block_response: std::sync::atomic::AtomicBool::new(false),
            release_response: Notify::new(),
        });
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let task_state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    biased;
                    () = task_stop.cancelled() => break,
                    accepted = listener.accept() => accepted,
                };
                let Ok((stream, _)) = accepted else {
                    break;
                };
                let state = Arc::clone(&task_state);
                tokio::spawn(async move {
                    let service = service_fn(move |request: HttpRequest<Incoming>| {
                        let state = Arc::clone(&state);
                        async move {
                            let method = request.method().clone();
                            let path = request.uri().path_and_query().map_or_else(
                                || request.uri().path().to_owned(),
                                |v| v.as_str().to_owned(),
                            );
                            // Authorization and every other header are deliberately not read.
                            let body = request.into_body().collect().await?.to_bytes();
                            state.requests.lock().push(ObservedRequest {
                                method: method.clone(),
                                path: path.clone(),
                                body: body.to_vec(),
                            });
                            state.request_added.notify_waiters();

                            if state
                                .block_response
                                .load(std::sync::atomic::Ordering::Relaxed)
                            {
                                state.release_response.notified().await;
                            }
                            let pr = *state.pr.lock();
                            let response = if method == Method::GET && path.starts_with("/repos/") {
                                rest_gate_response(pr)
                            } else if method == Method::POST && path == "/graphql" {
                                graphql_response(pr)
                            } else {
                                json!({"message": "unexpected local stub route"})
                            };
                            let response = HttpResponse::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(response.to_string())))
                                .expect("build local GitHub response");
                            Ok::<_, hyper::Error>(response)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            base_url: format!("http://{address}"),
            state,
            stop,
        }
    }

    fn config(&self) -> fleet_github::Config {
        fleet_github::Config {
            api_base: self.base_url.clone(),
            graphql_url: format!("{}/graphql", self.base_url),
            ..fleet_github::Config::default()
        }
    }

    fn set_pr(&self, pr: PrFixture) {
        *self.state.pr.lock() = pr;
    }

    fn requests(&self) -> Vec<ObservedRequest> {
        self.state.requests.lock().clone()
    }

    fn counts(&self) -> RequestCounts {
        let requests = self.state.requests.lock();
        let rest = requests
            .iter()
            .filter(|request| request.method == Method::GET && request.path.starts_with("/repos/"))
            .count();
        let graphql = requests
            .iter()
            .filter(|request| request.method == Method::POST && request.path == "/graphql")
            .count();
        RequestCounts {
            rest,
            graphql,
            other: requests.len().saturating_sub(rest + graphql),
        }
    }

    async fn wait_for_counts(&self, minimum: RequestCounts, timeout: Duration) -> TestResult {
        let wait = async {
            loop {
                let notified = self.state.request_added.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.counts().at_least(minimum) {
                    return;
                }
                notified.as_mut().await;
            }
        };
        tokio::time::timeout(timeout, wait).await.map_err(|_| {
            format!("timed out waiting for GitHub requests: {:?}", self.counts()).into()
        })
    }

    async fn wait_for_quiet(&self, quiet: Duration) {
        let mut last = self.counts();
        let mut quiet_since = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let current = self.counts();
            if current != last {
                last = current;
                quiet_since = Instant::now();
            } else if quiet_since.elapsed() >= quiet {
                return;
            }
        }
    }

    fn assert_graphql_branches(&self, branch: &str) {
        let requests = self.requests();
        let graphql: Vec<_> = requests
            .iter()
            .filter(|request| request.method == Method::POST && request.path == "/graphql")
            .collect();
        assert!(!graphql.is_empty(), "the stub should see a GraphQL sweep");
        for request in graphql {
            let body: Value =
                serde_json::from_slice(&request.body).expect("GraphQL request body is JSON");
            assert_eq!(
                body.pointer("/variables/b0_branch").and_then(Value::as_str),
                Some(branch),
                "GraphQL sweep should carry the tracked branch as a variable"
            );
        }
    }
}

impl Drop for GithubStub {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn rest_gate_response(pr: PrFixture) -> Value {
    let (state, merged_at, updated_at) = match pr {
        PrFixture::Open | PrFixture::Queued => ("open", Value::Null, "2026-11-07T12:00:00Z"),
        PrFixture::Merged => (
            "closed",
            json!("2026-11-07T12:02:00Z"),
            "2026-11-07T12:02:00Z",
        ),
    };
    json!([{
        "number": TEST_PR_NUMBER,
        "state": state,
        "merged_at": merged_at,
        "draft": false,
        "updated_at": updated_at,
        "head": {
            "ref": TEST_BRANCH,
            "repo": {"owner": {"login": "acme"}}
        }
    }])
}

fn graphql_response(pr: PrFixture) -> Value {
    let (state, updated_at, queued) = match pr {
        PrFixture::Open => ("OPEN", "2026-11-07T12:00:00Z", false),
        PrFixture::Queued => ("OPEN", "2026-11-07T12:01:00Z", true),
        PrFixture::Merged => ("MERGED", "2026-11-07T12:02:00Z", false),
    };
    let node = json!({
        "number": TEST_PR_NUMBER,
        "url": "https://github.com/acme/widgets/pull/42",
        "title": "Stub pull request",
        "state": state,
        "isDraft": false,
        "updatedAt": updated_at,
        "baseRefName": "main",
        "headRefOid": "0123456789abcdef",
        "headRepositoryOwner": {"login": "acme"},
        "author": {"login": "integration-test"},
        "body": "Local GitHub stub response.",
        "isInMergeQueue": queued,
        "mergeQueueEntry": queued.then_some(json!({
            "position": 2,
            "state": "QUEUED",
            "estimatedTimeToMerge": 120,
            "enqueuedAt": "2026-11-07T12:00:00Z"
        })),
        "commits": {
            "nodes": [{"commit": {"statusCheckRollup": {"state": "SUCCESS"}}}]
        }
    });
    let open_nodes = if pr == PrFixture::Merged {
        Vec::new()
    } else {
        vec![node.clone()]
    };
    json!({
        "data": {
            "repository": {"nameWithOwner":"acme/widgets", "pullRequest":{
                "headRefOid":"a".repeat(40), "number":42, "state":state, "title":"Live view"
            }},
            "r0": {
                "b0": {"nodes": open_nodes},
                "b0_latest": {"nodes": [node]}
            }
        }
    })
}

struct TestEnv {
    _temp: TempDir,
    source: PathBuf,
    kernel: Arc<Kernel>,
    stub: GithubStub,
}

impl TestEnv {
    async fn new(origin: &str, token: Option<&str>) -> TestResult<Self> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let source = root.join("source");
        init_local_repo(&source, origin)?;
        let stub = GithubStub::start().await;
        let paths = Paths::new(root.join("fleet-home"));
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticToken(token.map(Token::new)));
        let kernel = Kernel::open_with_github(
            paths,
            daemon_config(),
            DriverRegistry::new(),
            Supervisor::default(),
            stub.config(),
            token_source,
        )
        .await?;
        Ok(Self {
            _temp: temp,
            source,
            kernel,
            stub,
        })
    }

    async fn add_project(&self) -> TestResult<Project> {
        Ok(self
            .kernel
            .projects
            .add(
                &RequestCtx::internal(),
                None,
                ProjectSource::Local {
                    path: self.source.clone(),
                },
                None,
            )
            .await?)
    }

    async fn activate_github_origin(&self, project: ProjectId) -> TestResult {
        git(
            &self.source,
            &["remote", "set-url", "origin", GITHUB_ORIGIN],
        )?;
        let project = self.kernel.projects.get(project).await?;
        self.kernel
            .bus()
            .publish(EventBody::ProjectUpserted(project));
        Ok(())
    }

    async fn create_ready_worktree(
        &self,
        project: ProjectId,
        branch: &str,
    ) -> TestResult<WorktreeId> {
        let entry = self
            .kernel
            .worktrees
            .create(
                &RequestCtx::internal(),
                project,
                None,
                None,
                Some(branch.into()),
            )
            .await?;
        let id = entry.worktree.id;
        let deadline = Instant::now() + WAIT;
        loop {
            if matches!(
                self.kernel.worktrees.get(id).await,
                Ok(worktree) if worktree.state == WorktreeState::Ready
            ) && self.kernel.worktrees.status(id).is_some()
            {
                return Ok(id);
            }
            if Instant::now() >= deadline {
                return Err(format!("worktree {id} did not become Ready with status").into());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn subscribe(&self) -> TestResult<Subscription> {
        Ok(self
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)?)
    }
}

fn daemon_config() -> DaemonConfig {
    DaemonConfig {
        fetch_interval: Duration::from_hours(24),
        canopy_roots: Some(Vec::new()),
        ..DaemonConfig::default()
    }
}

fn init_local_repo(path: &Path, origin: &str) -> TestResult {
    std::fs::create_dir_all(path)?;
    git(path, &["init", "-q", "-b", "main"])?;
    std::fs::write(path.join("README.md"), "local GitHub integration fixture\n")?;
    git(path, &["add", "README.md"])?;
    git(path, &["commit", "-q", "-m", "initial"])?;
    git(path, &["remote", "add", "origin", origin])?;
    Ok(())
}

fn git(dir: &Path, args: &[&str]) -> TestResult<String> {
    let output = Command::new("git")
        .args([
            "-c",
            "user.name=Fleet GitHub test",
            "-c",
            "user.email=fleet-github-test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "init.defaultBranch=main",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "git {args:?} in {} failed: {}",
            dir.display(),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

async fn wait_for_pull_request(
    subscription: &mut Subscription,
    id: WorktreeId,
    timeout: Duration,
) -> TestResult<Option<PullRequest>> {
    let result = tokio::time::timeout(timeout, async {
        loop {
            match subscription.next().await {
                Some(Delivery::Event(event)) => {
                    if let EventBody::WorktreePullRequest {
                        id: event_id,
                        pull_request,
                        ..
                    } = event.body.as_ref()
                        && *event_id == id
                    {
                        return Ok(pull_request.as_deref().cloned());
                    }
                }
                Some(Delivery::Lagged) => return Err("event subscription lagged".to_owned()),
                Some(Delivery::Deltas { .. }) => {}
                None => return Err("event subscription closed".to_owned()),
            }
        }
    })
    .await
    .map_err(|_| format!("timed out waiting for pull-request event for {id}"))?;
    result.map_err(Into::into)
}

async fn assert_no_pull_request_event(
    subscription: &mut Subscription,
    duration: Duration,
) -> TestResult {
    let deadline = Instant::now() + duration;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(());
        }
        match tokio::time::timeout(remaining, subscription.next()).await {
            Err(_) => return Ok(()),
            Ok(Some(Delivery::Event(event)))
                if matches!(event.body.as_ref(), EventBody::WorktreePullRequest { .. }) =>
            {
                return Err("unexpected WorktreePullRequest event".into());
            }
            Ok(Some(Delivery::Lagged)) => return Err("event subscription lagged".into()),
            Ok(Some(_)) => {}
            Ok(None) => return Err("event subscription closed".into()),
        }
    }
}

async fn wait_for_listed_pull_request(
    kernel: &Kernel,
    project: ProjectId,
    id: WorktreeId,
    timeout: Duration,
) -> TestResult<PullRequest> {
    let deadline = Instant::now() + timeout;
    loop {
        let page = kernel
            .worktrees
            .list(Some(project), PageRequest::first(20))
            .await?;
        if let Some(pull_request) = page
            .items
            .iter()
            .find(|entry| entry.worktree.id == id)
            .and_then(|entry| entry.pull_request.clone())
        {
            return Ok(*pull_request);
        }
        if Instant::now() >= deadline {
            return Err(format!("worktree {id} listing has no cached pull request").into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_github_auth(
    kernel: &Kernel,
    auth: GithubAuth,
) -> TestResult<fleet_protocol::GithubStatus> {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(github) = kernel.status(0, 0).await?.github
            && github.auth == auth
        {
            return Ok(github);
        }
        if Instant::now() >= deadline {
            return Err(format!("daemon GitHub auth did not become {auth:?}").into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn request_status_refresh(kernel: &Kernel, id: WorktreeId) -> TestResult {
    let response = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::RefreshWorktreeStatus { ids: vec![id] },
        )
        .await?;
    assert_eq!(response, ResponseBody::Ok);
    Ok(())
}

fn publish_push_signal(
    kernel: &Kernel,
    id: WorktreeId,
    project: ProjectId,
    mut status: WorktreeStatus,
) {
    assert_eq!(status.branch.as_deref(), Some(TEST_BRANCH));
    status.upstream = Some("origin/feature/pr-status".into());
    status.ahead = 1;
    kernel.bus().publish(EventBody::WorktreeStatus {
        id,
        project,
        status: status.clone(),
    });
    status.ahead = 0;
    kernel.bus().publish(EventBody::WorktreeStatus {
        id,
        project,
        status,
    });
}

fn publish_status(kernel: &Kernel, id: WorktreeId, project: ProjectId, status: WorktreeStatus) {
    kernel.bus().publish(EventBody::WorktreeStatus {
        id,
        project,
        status,
    });
}

async fn main_lifecycle() -> TestResult {
    let env = TestEnv::new(NON_GITHUB_ORIGIN, Some("synthetic-github-token")).await?;
    let mut events = env.subscribe()?;
    let project = env.add_project().await?.id;
    let id = env.create_ready_worktree(project, TEST_BRANCH).await?;

    let mut upstream_status = env
        .kernel
        .worktrees
        .status(id)
        .expect("ready worktree has status");
    assert_eq!(upstream_status.branch.as_deref(), Some(TEST_BRANCH));
    upstream_status.upstream = Some("origin/feature/pr-status".into());
    upstream_status.ahead = 1;
    publish_status(&env.kernel, id, project, upstream_status.clone());
    assert_eq!(
        env.stub.counts(),
        RequestCounts {
            rest: 0,
            graphql: 0,
            other: 0,
        },
        "a non-GitHub origin should not start polling"
    );
    env.activate_github_origin(project).await?;

    let initial = wait_for_pull_request(&mut events, id, WAIT)
        .await
        .map_err(|error| {
            format!(
                "{error}; requests={:?}; github={:?}",
                env.stub.counts(),
                env.kernel.deps.github.status()
            )
        })?
        .expect("initial pull request should be present");
    assert_eq!(initial.number, TEST_PR_NUMBER);
    assert_eq!(initial.state, PullRequestState::Open);
    let listed = wait_for_listed_pull_request(&env.kernel, project, id, WAIT).await?;
    assert_eq!(
        listed, initial,
        "list_worktrees should include cached PR data"
    );
    assert_no_pull_request_event(&mut events, Duration::from_millis(300)).await?;
    env.stub.wait_for_quiet(Duration::from_millis(300)).await;

    let settled_counts = env.stub.counts();
    assert!(
        settled_counts.rest >= 1,
        "bootstrap should query the REST gate"
    );
    assert!(
        settled_counts.graphql >= 1,
        "bootstrap should sweep the branch"
    );
    assert_eq!(
        settled_counts.other, 0,
        "all stub calls should be REST or GraphQL"
    );
    env.stub.assert_graphql_branches(TEST_BRANCH);

    // A refresh inside the planner's freshness window must be a no-op.
    request_status_refresh(&env.kernel, id).await?;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(env.stub.counts(), settled_counts);
    assert_no_pull_request_event(&mut events, Duration::from_millis(100)).await?;

    tokio::time::sleep(Duration::from_secs(31)).await;
    request_status_refresh(&env.kernel, id).await?;
    env.stub
        .wait_for_counts(
            RequestCounts {
                rest: settled_counts.rest,
                graphql: settled_counts.graphql + 1,
                other: 0,
            },
            WAIT,
        )
        .await?;
    assert_no_pull_request_event(&mut events, Duration::from_millis(300)).await?;
    let unchanged = wait_for_listed_pull_request(&env.kernel, project, id, WAIT).await?;
    assert_eq!(
        unchanged, initial,
        "an unchanged lookup must keep cached state"
    );

    env.stub.set_pr(PrFixture::Queued);
    let before_queue = env.stub.counts();
    let mut queue_status = upstream_status.clone();
    queue_status.ahead = 0;
    publish_status(&env.kernel, id, project, queue_status);
    env.stub
        .wait_for_counts(
            RequestCounts {
                rest: before_queue.rest,
                graphql: before_queue.graphql + 1,
                other: 0,
            },
            WAIT,
        )
        .await?;
    let queued = wait_for_pull_request(&mut events, id, WAIT)
        .await?
        .expect("queued pull request should remain present");
    assert_eq!(queued.state, PullRequestState::Open);
    let queue = queued
        .merge_queue
        .expect("queued pull request should include its merge-queue entry");
    assert_eq!(queue.position, Some(2));
    assert_eq!(queue.phase, MergeQueuePhase::Queued);
    assert_eq!(queue.eta_secs, Some(120));
    assert!(queue.enqueued_at.is_some());
    let listed = wait_for_listed_pull_request(&env.kernel, project, id, WAIT).await?;
    assert_eq!(listed, queued);
    assert_no_pull_request_event(&mut events, Duration::from_millis(300)).await?;

    tokio::time::sleep(Duration::from_secs(31)).await;
    env.stub.set_pr(PrFixture::Merged);
    let before_merged = env.stub.counts();
    publish_push_signal(&env.kernel, id, project, upstream_status.clone());
    env.stub
        .wait_for_counts(
            RequestCounts {
                rest: before_merged.rest,
                graphql: before_merged.graphql + 1,
                other: 0,
            },
            WAIT,
        )
        .await?;
    let merged = wait_for_pull_request(&mut events, id, WAIT)
        .await?
        .expect("merged pull request should remain present");
    assert_eq!(merged.state, PullRequestState::Merged);
    assert_eq!(merged.merge_queue, None);
    let listed = wait_for_listed_pull_request(&env.kernel, project, id, WAIT).await?;
    assert_eq!(listed, merged);
    assert_no_pull_request_event(&mut events, Duration::from_millis(300)).await?;

    let before_removal = env.stub.counts();
    env.kernel.worktrees.remove(id, true).await?;
    let removed = wait_for_pull_request(&mut events, id, WAIT).await?;
    assert!(
        removed.is_none(),
        "removal should clear its cached pull request once"
    );
    assert_no_pull_request_event(&mut events, Duration::from_millis(300)).await?;
    publish_push_signal(&env.kernel, id, project, upstream_status);
    tokio::time::sleep(Duration::from_millis(700)).await;
    let after_removal = env.stub.counts();
    assert_eq!(
        after_removal, before_removal,
        "removed worktrees must not produce further GitHub requests"
    );
    assert_eq!(after_removal.rest, settled_counts.rest);
    assert_eq!(after_removal.graphql, settled_counts.graphql + 3);
    assert_eq!(after_removal.other, 0);
    env.stub.assert_graphql_branches(TEST_BRANCH);
    report_counts("pr_lifecycle_settled", settled_counts);
    report_counts("pr_lifecycle_final", after_removal);
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn github_pr_view_checks_membership_at_admission() -> TestResult {
    use fleet_daemon::ctx::Caller;
    use fleet_protocol::{ErrorCode, response::GithubRead};

    let env = TestEnv::new(NON_GITHUB_ORIGIN, Some("local-fixture")).await?;
    let mut events = env.subscribe()?;
    let project = env.add_project().await?.id;
    let worktree = env.create_ready_worktree(project, TEST_BRANCH).await?;
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Person;
    let request = RequestBody::GithubPrView {
        repo: "ACME/widgets".into(),
        number: 42,
        fields: vec!["title".into()],
    };
    #[cfg(windows)]
    {
        use fleet_daemon::ctx::{Evidence, ProcessIdentity, SessionCaller};
        let pid = std::process::id();
        let mut session = ctx.clone();
        session.caller = Caller::Session(SessionCaller {
            session: Some(fleet_core::SessionId::new()),
            harness: Some(ProcessIdentity {
                pid,
                start_time: fleet_proc::process_start_time(pid).expect("test process"),
            }),
            evidence: Evidence::Both,
        });
        let error = env
            .kernel
            .handle(&session, request.clone())
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthorized);
        assert!(error.message.contains("Windows sessions are refused"));
    }
    let read = || env.kernel.handle(&ctx, request.clone());
    assert_eq!(
        read().await.expect_err("untracked").code,
        ErrorCode::NotFound
    );
    assert_eq!(env.stub.counts().graphql, 0);
    env.activate_github_origin(project).await?;
    wait_for_pull_request(&mut events, worktree, WAIT)
        .await?
        .ok_or("missing PR")?;
    let ResponseBody::GithubRead(GithubRead::View { fields }) = read().await? else {
        return Err("expected live data".into());
    };
    assert_eq!(
        Value::Object(fields),
        json!({"title":"Live view","headRefOid":"a".repeat(40)})
    );
    let mut target = env.stub.counts();
    target.graphql += 1;
    env.stub
        .state
        .block_response
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let change = async {
        env.stub.wait_for_counts(target, WAIT).await?;
        git(
            &env.source,
            &["remote", "set-url", "origin", NON_GITHUB_ORIGIN],
        )?;
        env.stub.state.release_response.notify_one();
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (response, changed) = tokio::join!(read(), change);
    changed?;
    assert!(matches!(
        response?,
        ResponseBody::GithubRead(GithubRead::View { .. })
    ));
    assert_eq!(env.stub.counts().graphql, target.graphql);
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracked_worktree_pr_is_listed_and_emits_only_on_change() -> TestResult {
    tokio::time::timeout(Duration::from_secs(120), Box::pin(main_lifecycle()))
        .await
        .map_err(|_| "PR lifecycle exceeded its 120-second test budget")??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_refresh_returns_while_github_is_blocked_and_the_queue_is_full() -> TestResult {
    let env = TestEnv::new(NON_GITHUB_ORIGIN, Some("synthetic-github-token")).await?;
    let project = env.add_project().await?.id;
    let id = env.create_ready_worktree(project, TEST_BRANCH).await?;
    env.stub
        .state
        .block_response
        .store(true, std::sync::atomic::Ordering::Relaxed);
    env.activate_github_origin(project).await?;
    env.stub
        .wait_for_counts(
            RequestCounts {
                rest: 1,
                graphql: 0,
                other: 0,
            },
            WAIT,
        )
        .await?;

    // A held gate delays lookup dispatch, but never the command loop.
    // Refresh hints still return immediately even if their queue fills.
    for _ in 0..100 {
        env.kernel.deps.github.refresh(&[id]);
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        request_status_refresh(&env.kernel, id),
    )
    .await??;
    assert_eq!(
        env.stub.counts(),
        RequestCounts {
            rest: 1,
            graphql: 0,
            other: 0
        }
    );
    env.stub
        .state
        .block_response
        .store(false, std::sync::atomic::Ordering::Relaxed);
    env.stub.state.release_response.notify_one();
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_github_token_sends_no_requests_and_disables_tracking() -> TestResult {
    let env = TestEnv::new(GITHUB_ORIGIN, None).await?;
    let mut events = env.subscribe()?;
    let project = env.add_project().await?.id;
    let _id = env.create_ready_worktree(project, TEST_BRANCH).await?;

    let status = wait_for_github_auth(&env.kernel, GithubAuth::NoToken).await?;
    assert_eq!(status.tracked, 0, "without a token no branches are tracked");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_no_pull_request_event(&mut events, Duration::from_millis(100)).await?;
    assert_eq!(
        env.stub.counts(),
        RequestCounts {
            rest: 0,
            graphql: 0,
            other: 0,
        }
    );
    report_counts("no_token", env.stub.counts());
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_github_local_project_stays_idle() -> TestResult {
    let env = TestEnv::new(NON_GITHUB_ORIGIN, Some("synthetic-github-token")).await?;
    let mut events = env.subscribe()?;
    let project = env.add_project().await?.id;
    let _id = env.create_ready_worktree(project, TEST_BRANCH).await?;

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_no_pull_request_event(&mut events, Duration::from_millis(100)).await?;
    assert_eq!(
        env.stub.counts(),
        RequestCounts {
            rest: 0,
            graphql: 0,
            other: 0,
        }
    );
    report_counts("non_github_project", env.stub.counts());
    env.kernel.shutdown().await;
    Ok(())
}

#[cfg(unix)]
mod wire_compatibility {
    use std::time::Duration;

    use fleet_core::pull_request::PullRequest;
    use fleet_core::{ProjectId, Timestamp, WorktreeId};
    use fleet_daemon::server::{Server, ServerOptions};
    use fleet_protocol::handshake::feature;
    use fleet_protocol::{
        Auth, ClientCodec, ClientInfo, ClientKind, ClientMessage, Codec, EventBody, EventEnvelope,
        GoodbyeReason, Hello, Proof, ProtocolRange, Request, RequestBody, ResponseBody,
        ServerMessage, SubscriptionFilter, SubscriptionId, Welcome, auth_proof,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use tokio::net::UnixStream;
    use tokio_util::codec::Framed;

    use super::{GithubStub, TestResult, daemon_config, tempfile};
    use fleet_daemon::{DriverRegistry, Kernel, Paths};
    use fleet_github::{StaticToken, TokenSource};
    use fleet_proc::Supervisor;
    use std::sync::Arc;

    const WIRE_WAIT: Duration = Duration::from_secs(10);

    struct WireClient {
        io: Framed<UnixStream, ClientCodec>,
        next_id: u64,
        _welcome: Welcome,
    }

    impl WireClient {
        async fn connect(paths: &Paths, features: Vec<compact_str::CompactString>) -> Self {
            let stream = UnixStream::connect(&paths.socket)
                .await
                .expect("connect to daemon server");
            let codec = Codec::MessagePack;
            let mut io = Framed::new(stream, ClientCodec::new(codec));
            io.send(ClientMessage::Hello(Hello {
                protocol: ProtocolRange::CURRENT,
                codec,
                client: ClientInfo {
                    kind: ClientKind::Cli,
                    name: "github-feature-test".into(),
                    version: "0".into(),
                },
                features,
                client_nonce: None,
                session: None,
            }))
            .await
            .expect("send Hello");
            let Some(ServerMessage::Challenge(challenge)) = recv(&mut io).await else {
                panic!("expected handshake Challenge");
            };
            // This is the throwaway daemon transport token generated by
            // Server::bind in the temporary test home, not a GitHub token.
            let token = std::fs::read_to_string(&paths.token)
                .expect("server writes its temporary transport token");
            let proof = Proof(auth_proof(
                token.trim().as_bytes(),
                challenge.nonce.as_bytes(),
            ));
            io.send(ClientMessage::Auth(Auth {
                proof,
                session: None,
                remote: None,
            }))
            .await
            .expect("send Auth");
            let Some(ServerMessage::Welcome(welcome)) = recv(&mut io).await else {
                panic!("expected handshake Welcome");
            };
            Self {
                io,
                next_id: 1,
                _welcome: welcome,
            }
        }

        async fn subscribe(&mut self) -> SubscriptionId {
            let id = self.next_id;
            self.next_id += 1;
            self.io
                .send(ClientMessage::Request(Request::new(
                    id,
                    RequestBody::Subscribe {
                        filter: SubscriptionFilter::default(),
                        after: None,
                    },
                )))
                .await
                .expect("send Subscribe");
            match recv(&mut self.io).await {
                Some(ServerMessage::Response(response)) if response.id == id => {
                    match response.result.expect("Subscribe succeeds") {
                        ResponseBody::Subscribed { sub, .. } => sub,
                        other => panic!("unexpected Subscribe response: {other:?}"),
                    }
                }
                Some(other) => panic!("unexpected message before Subscribe response: {other:?}"),
                None => panic!("connection closed before Subscribe response"),
            }
        }

        async fn next_event(&mut self) -> EventEnvelope {
            match recv(&mut self.io).await {
                Some(ServerMessage::Event(event)) => event,
                Some(ServerMessage::Goodbye {
                    reason: GoodbyeReason::Shutdown,
                }) => panic!("daemon shut down before marker event"),
                Some(other) => panic!("unexpected message while waiting for event: {other:?}"),
                None => panic!("connection closed while waiting for event"),
            }
        }
    }

    async fn recv(io: &mut Framed<UnixStream, ClientCodec>) -> Option<ServerMessage> {
        match tokio::time::timeout(WIRE_WAIT, io.next())
            .await
            .expect("timed out waiting for daemon message")
        {
            Some(Ok(Ok(message))) => Some(message),
            Some(Ok(Err(error))) => panic!("undecodable daemon message: {error}"),
            None | Some(Err(_)) => None,
        }
    }

    fn feature_pr() -> PullRequest {
        PullRequest {
            number: 42,
            url: "https://github.com/acme/widgets/pull/42".into(),
            title: "Compatibility fixture".into(),
            state: fleet_core::pull_request::PullRequestState::Open,
            merge_queue: None,
            checks: None,
            body_preview: String::new(),
            author: Some("fixture".into()),
            updated_at: Timestamp(1_000_000),
            base_ref: "main".into(),
        }
    }

    async fn run() -> TestResult {
        let home = tempfile::tempdir()?;
        let paths = Paths::new(home.path());
        let stub = GithubStub::start().await;
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticToken(None));
        let kernel = Kernel::open_with_github(
            paths.clone(),
            daemon_config(),
            DriverRegistry::new(),
            Supervisor::default(),
            stub.config(),
            token_source,
        )
        .await?;
        let server = Server::bind(Arc::clone(&kernel), ServerOptions::default()).await?;
        let stop = server.stop_token();
        let server_task = tokio::spawn(server.run());

        let mut old_client = WireClient::connect(&paths, Vec::new()).await;
        let mut opted_client = WireClient::connect(
            &paths,
            vec![
                feature::WORKTREE_PULL_REQUEST.into(),
                feature::SCHEDULED_SENDS.into(),
            ],
        )
        .await;
        let old_sub = old_client.subscribe().await;
        let opted_sub = opted_client.subscribe().await;
        let project = ProjectId::new();
        let worktree = WorktreeId::new();
        kernel.bus().publish(EventBody::WorktreePullRequest {
            id: worktree,
            project,
            pull_request: Some(Box::new(feature_pr())),
        });
        let scheduled = fleet_core::scheduled::ScheduledSend {
            id: fleet_core::ScheduledSendId::new(),
            session: fleet_core::SessionId::new(),
            project: Some(project),
            input: fleet_core::event::TurnInput::text("later"),
            options: fleet_core::model::SendOptions::default(),
            due_at: Timestamp(2_000_000),
            every_s: None,
            last_occurrence: None,
            created_by: fleet_core::scheduled::ScheduledBy::Client {
                client: "fleet".into(),
            },
            state: fleet_core::scheduled::ScheduledState::Pending,
            turn: None,
            error: None,
            created_at: Timestamp(1_000_000),
            updated_at: Timestamp(1_000_000),
            revision: 1,
            by_person: false,
            client: None,
            creator: None,
        };
        let scheduled_id = scheduled.id;
        kernel
            .bus()
            .publish(EventBody::ScheduledSendUpserted(Box::new(scheduled)));
        // This last event proves the old client advanced past the filtered
        // events without an arbitrary sleep or a negative receive timeout.
        kernel
            .bus()
            .publish(EventBody::ProjectRemoved { id: project });

        let opted_first = opted_client.next_event().await;
        assert_eq!(opted_first.sub, opted_sub);
        assert!(matches!(
            opted_first.body,
            EventBody::WorktreePullRequest { id, .. } if id == worktree
        ));
        let opted_scheduled = opted_client.next_event().await;
        assert!(matches!(
            opted_scheduled.body,
            EventBody::ScheduledSendUpserted(ref s) if s.id == scheduled_id
        ));
        let opted_marker = opted_client.next_event().await;
        assert_eq!(opted_marker.sub, opted_sub);
        assert!(matches!(
            opted_marker.body,
            EventBody::ProjectRemoved { id } if id == project
        ));

        let old_marker = old_client.next_event().await;
        assert_eq!(old_marker.sub, old_sub);
        assert!(matches!(
            old_marker.body,
            EventBody::ProjectRemoved { id } if id == project
        ));
        assert_eq!(
            stub.counts(),
            super::RequestCounts {
                rest: 0,
                graphql: 0,
                other: 0,
            }
        );
        super::report_counts("hello_feature_compatibility", stub.counts());

        drop(old_client);
        drop(opted_client);
        stop.cancel();
        tokio::time::timeout(WIRE_WAIT, server_task)
            .await
            .expect("daemon server should stop")
            .expect("daemon server task should not panic")?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn worktree_pr_event_requires_the_hello_feature() -> TestResult {
        run().await
    }
}
