//! Real loop + broker tests: the stub holds lookups while local events arrive.

use bytes::Bytes;
use fleet_core::Timestamp;
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use super::*;

pub(crate) struct SlowGithub {
    url: String,
    started: Arc<Semaphore>,
    release: Arc<Semaphore>,
    accept: JoinHandle<()>,
}

impl Drop for SlowGithub {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

impl SlowGithub {
    pub(crate) async fn start() -> TestResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let started = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let request_started = Arc::clone(&started);
        let request_release = Arc::clone(&release);
        let accept = tokio::spawn(async move {
            // Aborting the accept task also drops/cancels its connections.
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { return; };
                        let started = Arc::clone(&request_started);
                        let release = Arc::clone(&request_release);
                        connections.spawn(async move {
                            let service = service_fn(move |request: Request<Incoming>| {
                                let started = Arc::clone(&started);
                                let release = Arc::clone(&release);
                                async move {
                                    let graphql = request.method() == Method::POST;
                                    let lookup = graphql || request.uri().query().is_some_and(|query| query.starts_with("head="));
                                    // Never retain Authorization or other headers.
                                    let _ = request.into_body().collect().await?;
                                    if lookup {
                                        started.add_permits(1);
                                        let Ok(permit) = release.acquire().await else {
                                            return Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::new())));
                                        };
                                        permit.forget();
                                    }
                                    let body = if graphql {
                                        let pr = json!({
                                            "number": 99, "url": "https://github.com/acme/widgets/pull/99",
                                            "title": "Late old-branch answer", "state": "OPEN", "isDraft": false,
                                            "updatedAt": "2026-11-07T12:00:00Z", "baseRefName": "main", "headRefOid": "0123456789abcdef",
                                            "headRepositoryOwner": {"login": "acme"}, "author": {"login": "fixture"}, "body": "", "commits": {"nodes": []},
                                            "isInMergeQueue": false, "mergeQueueEntry": null,
                                        });
                                        json!({"data": {
                                            "repository": {"nameWithOwner":"acme/widgets", "pullRequest":{
                                                "number":99, "headRefOid":"a".repeat(40), "title":"Live view"
                                            }},
                                            "r0": {"b0": {"nodes": [pr.clone()]}, "b0_latest": {"nodes": [pr]}},
                                            "rateLimit": {"cost": 1, "limit": 5000, "remaining": 4321, "resetAt": "2099-01-01T00:00:00Z"},
                                        }})
                                    } else {
                                        json!([])
                                    };
                                    let mut response = Response::new(Full::new(Bytes::from(body.to_string())));
                                    if !graphql {
                                        let headers = response.headers_mut();
                                        headers.insert("x-ratelimit-limit", hyper::header::HeaderValue::from_static("5000"));
                                        headers.insert("x-ratelimit-remaining", hyper::header::HeaderValue::from_static("4999"));
                                        let reset = (Timestamp::now().as_millis() / 1000 + 3600).to_string();
                                        if let Ok(reset) = reset.parse() { headers.insert("x-ratelimit-reset", reset); }
                                    }
                                    Ok::<_, hyper::Error>(response)
                                }
                            });
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service).await;
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            url,
            started,
            release,
            accept,
        })
    }

    pub(crate) fn config(&self) -> fleet_github::Config {
        fleet_github::Config {
            api_base: self.url.clone(),
            graphql_url: format!("{}/graphql", self.url),
            ..Default::default()
        }
    }

    pub(crate) fn allow_view(&self, kernel: &crate::Kernel) {
        kernel.deps.github.track_repo(
            ProjectId::new(),
            None,
            Some(&RepoId::new("acme", "widgets")),
        );
        self.release.add_permits(1);
    }

    async fn sweep_started(&self) -> TestResult {
        tokio::time::timeout(Duration::from_secs(5), self.started.acquire())
            .await??
            .forget();
        Ok(())
    }
}

#[tokio::test]
async fn github_pr_view_shares_one_index_refresh() -> TestResult {
    let (_home, kernel, _token) = test_kernel(fleet_github::Config::default(), None).await?;
    let service = &kernel.deps.github;
    let available = service.inner.commands_tx.capacity();
    let widgets = RepoId::new("acme", "widgets");
    let other = RepoId::new("acme", "other");
    let mut first = Box::pin(service.check_tracked(&widgets));
    let mut second = Box::pin(service.check_tracked(&other));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(service.inner.commands_tx.capacity(), available - 1);
    let replies = async { tokio::join!(first, second) };
    let (first, second) = tokio::time::timeout(Duration::from_secs(5), replies).await?;
    for result in [first, second] {
        assert!(matches!(result, Err(error) if error.code == fleet_protocol::ErrorCode::NotFound));
    }
    kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn github_pr_view_before_project_indexing() -> TestResult {
    let stub = SlowGithub::start().await?;
    let (home, kernel, token) = test_kernel(stub.config(), None).await?;
    until(|| token.1.load(std::sync::atomic::Ordering::Relaxed) > 0).await?;
    let project = test_project(
        home.path(),
        ProjectSource::Remote {
            url: "https://github.com/acme/widgets.git".into(),
        },
    )?;
    kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertProject(project))
        .await?;
    assert_eq!(kernel.deps.github.status().auth, GithubAuth::NoToken);
    *token.0.lock() = fleet_github::StaticToken(Some(fleet_github::Token::new("fixture")));
    stub.release.add_permits(1);
    let mut ctx = crate::ctx::RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let request = fleet_protocol::RequestBody::GithubPrView {
        repo: "acme/widgets".into(),
        number: 99,
        fields: vec!["title".into()],
    };
    #[cfg(windows)]
    {
        use crate::ctx::{Caller, Evidence, ProcessIdentity, SessionCaller};
        let pid = std::process::id();
        let mut session = ctx.clone();
        session.caller = Caller::Session(SessionCaller {
            session: Some(fleet_core::SessionId::new()),
            harness: Some(ProcessIdentity {
                pid,
                start_time: fleet_proc::process_start_time(pid).ok_or("missing test process")?,
            }),
            evidence: Evidence::Both,
        });
        let denied = kernel.handle(&session, request.clone()).await;
        assert!(
            matches!(denied, Err(error) if error.code == fleet_protocol::ErrorCode::Unauthorized
            && error.message.contains("Windows sessions are refused"))
        );
    }
    let reply = kernel.handle(&ctx, request).await?;
    assert!(matches!(reply, fleet_protocol::ResponseBody::GithubRead(
        fleet_protocol::response::GithubRead::View { fields }) if fields["title"] == "Live view"));
    let index = &kernel.deps.github.inner.projection;
    assert!(
        index
            .read()
            .repositories
            .contains_key(&RepoId::new("acme", "widgets"))
    );
    kernel.shutdown().await;
    Ok(())
}

async fn until(mut condition: impl FnMut() -> bool) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    Ok(())
}

async fn cleared(events: &mut Subscription, id: WorktreeId) -> TestResult {
    let event = tokio::time::timeout(Duration::from_secs(5), events.next()).await?;
    assert!(
        matches!(event, Some(Delivery::Event(event)) if matches!(event.body.as_ref(),
        EventBody::WorktreePullRequest { id: changed, pull_request: None, .. } if *changed == id))
    );
    Ok(())
}

fn launch(
    mut driver: Driver,
    row: &Worktree,
) -> TestResult<(JoinHandle<()>, mpsc::Sender<Command>)> {
    let key = driver.worktree_branch[&row.id].clone();
    // Seed the displayed cache without a 30-second refresh-freshness wait.
    driver.apply_change(&fleet_github::poller::Change {
        key: key.clone(),
        pull_request: Some(test_pr()),
    });
    let generation = begin_lookup(&mut driver.planner, &key, Instant::now())?;
    driver.start_work(Work::Sweep {
        lane: Lane::Background,
        items: vec![(key, generation)],
    });
    let (commands, rx) = mpsc::channel(COMMAND_CAPACITY);
    driver.commands_rx = rx;
    let subscription = driver.subscribe().ok_or("subscribe driver")?;
    Ok((tokio::spawn(driver.run_loop(subscription)), commands))
}

#[tokio::test]
async fn branch_switch_clears_pr_while_sweep_is_held_and_discards_the_late_answer() -> TestResult {
    let stub = SlowGithub::start().await?;
    let (_home, kernel, driver, row, _token) = driver_fixture_with_config(stub.config()).await?;
    let (task, _commands) = launch(driver, &row)?;
    stub.sweep_started().await?;
    let mut events = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)?;
    kernel.bus().publish(EventBody::WorktreeStatus {
        id: row.id,
        project: row.project_id,
        status: WorktreeStatus {
            branch: Some("new".into()),
            upstream: Some("origin/new".into()),
            ..Default::default()
        },
    });
    // Ignore the status payload itself before asserting the immediate clearing event.
    let _ = events.next().await;
    cleared(&mut events, row.id).await?;
    assert!(kernel.deps.github.pull_request(row.id).is_none());
    // The newly tracked repository gate can finish while GraphQL is held.
    until(|| kernel.deps.github.status().core.is_some()).await?;
    stub.release.add_permits(1);
    // This projection is refreshed when the delayed sweep result is handled.
    until(|| {
        kernel
            .deps
            .github
            .status()
            .graphql
            .is_some_and(|quota| quota.remaining == 4321)
    })
    .await?;
    assert!(kernel.deps.github.pull_request(row.id).is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), events.next())
            .await
            .is_err()
    );
    kernel.shutdown().await;
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    Ok(())
}

#[tokio::test]
async fn auth_loss_is_applied_while_sweep_is_held_and_late_response_stays_hidden() -> TestResult {
    let stub = SlowGithub::start().await?;
    let (_home, kernel, driver, row, token) = driver_fixture_with_config(stub.config()).await?;
    let completed = driver.results_tx.clone();
    let github = driver.service.inner.github.clone();
    let (task, _commands) = launch(driver, &row)?;
    stub.sweep_started().await?;
    let mut events = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)?;
    *token.0.lock() = fleet_github::StaticToken(None);
    // Deliver the same credential-check completion as the periodic auth task,
    // rather than waiting ten minutes for its next deadline.
    completed.send(Completed::Auth(github.auth().await)).await?;
    cleared(&mut events, row.id).await?;
    assert_eq!(kernel.deps.github.status().auth, GithubAuth::NoToken);
    assert!(kernel.deps.github.pull_request(row.id).is_none());
    // Auth loss retires the completion inbox and cancels the held request.
    tokio::time::timeout(Duration::from_secs(5), completed.closed()).await?;
    stub.release.add_permits(1);
    assert!(kernel.deps.github.pull_request(row.id).is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), events.next())
            .await
            .is_err()
    );
    kernel.shutdown().await;
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_recovery_releases_both_held_lookup_slots() -> TestResult {
    let stub = SlowGithub::start().await?;
    let (_home, kernel, mut driver, row, token) = driver_fixture_with_config(stub.config()).await?;
    let mut second = row.clone();
    second.id = WorktreeId::new();
    second.branch = "other".into();
    driver.upsert_worktree(second, None);
    let keys: Vec<_> = driver.worktree_branch.values().cloned().collect();
    assert_eq!(keys.len(), MAX_IN_FLIGHT);

    // Backdate only the pure planner so its normal 30s sweep spacing is
    // already satisfied at recovery; the test never waits that interval.
    let started_at = Instant::now()
        .checked_sub(Duration::from_secs(31))
        .ok_or("planner clock cannot be backdated")?;
    driver.planner = Planner::new(PlannerConfig::default());
    for key in &keys {
        driver
            .planner
            .track(key.clone(), Evidence { upstream: true }, started_at);
    }
    begin_lookup(&mut driver.planner, &keys[0], started_at)?;
    for key in &keys {
        let generation = driver.planner.generation(key).ok_or("missing generation")?;
        driver
            .planner
            .on_lookup(key, generation, Ok(Lookup::ForeignOnly), started_at);
    }
    for _ in 0..MAX_IN_FLIGHT {
        let work = driver
            .planner
            .next_work(started_at, |_, _| fleet_github::Pace::Normal)
            .ok_or("expected owned lookup")?;
        assert!(matches!(work, Work::LookupOwned { .. }));
        driver.start_work(work);
        stub.sweep_started().await?;
    }
    assert_eq!(driver.in_flight, MAX_IN_FLIGHT);
    let old_inbox = driver.results_tx.clone();

    *token.0.lock() = fleet_github::StaticToken(None);
    let auth = driver.service.inner.github.auth().await;
    assert_eq!(auth, AuthState::NoToken);
    driver.change_auth(auth);
    assert_eq!(driver.in_flight, 0);
    assert!(driver.tasks.is_empty());
    assert!(old_inbox.is_closed());

    *token.0.lock() =
        fleet_github::StaticToken(Some(fleet_github::Token::new("synthetic-review-token")));
    let auth = driver.service.inner.github.auth().await;
    assert_eq!(auth, AuthState::Ready);
    driver.change_auth(auth);
    let (_commands, rx) = mpsc::channel(COMMAND_CAPACITY);
    driver.commands_rx = rx;
    let subscription = driver.subscribe().ok_or("subscribe driver")?;
    let task = tokio::spawn(driver.run_loop(subscription));
    // Neither old REST response is released. A fresh GraphQL lookup must
    // still reach the stub promptly after the repository gate completes.
    stub.sweep_started().await?;
    assert_eq!(kernel.deps.github.status().auth, GithubAuth::Ready);
    kernel.shutdown().await;
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    Ok(())
}

#[tokio::test]
async fn shutdown_aborts_an_unreleased_sweep() -> TestResult {
    let stub = SlowGithub::start().await?;
    let (_home, kernel, driver, row, _token) = driver_fixture_with_config(stub.config()).await?;
    let (task, _commands) = launch(driver, &row)?;
    stub.sweep_started().await?;
    kernel.shutdown().await;
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    Ok(())
}
