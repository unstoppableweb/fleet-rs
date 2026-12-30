use super::*;
use crate::DaemonConfig;
use fleet_proc::{OrphanRegistry, SupervisorConfig};
use std::path::Path;

impl Registry {
    fn start(
        &mut self,
        argv: Vec<String>,
        authorize: impl FnOnce(CancellationToken) -> ServiceResult<Launch> + Send + 'static,
    ) -> ServiceResult<Key> {
        self.start_observed(argv, authorize, oneshot::channel().0)
    }
}

struct Rig {
    home: crate::test_tempdir::TempDir,
    pool: Pool,
    revoked: CancellationToken,
    owner: Owner,
}

impl Rig {
    fn new() -> Self {
        let home = crate::test_tempdir::tempdir_in("/tmp").unwrap();
        let orphans = OrphanRegistry::in_run_dir(home.path()).unwrap();
        let supervisor = Supervisor::with_config(SupervisorConfig {
            orphans: Some(orphans),
            ..SupervisorConfig::default()
        });
        Self {
            home,
            pool: Pool::new(supervisor, &CancellationToken::new()),
            revoked: CancellationToken::new(),
            owner: (SessionId::new(), 1),
        }
    }

    fn open(&self) -> Registry {
        self.pool.open(self.owner, &self.revoked)
    }

    fn start(&self, jobs: &mut Registry, argv: &[&str]) -> ServiceResult<Key> {
        let cwd = self.home.path().to_owned();
        jobs.start(args(argv), move |_| Ok(Launch::legacy(cwd)))
    }

    async fn blocked(&self, jobs: &mut Registry) -> Key {
        let fifo = self.home.path().join("gate");
        make_fifo(&fifo).await;
        let key = self.start(jobs, &["cat", "gate"]).unwrap();
        assert!(matches!(event(jobs).await, Event::Started(ref id) if id == &key));
        assert_eq!(self.pool.supervisor.live_count(), 1);
        assert_eq!(self.pool.slots.available_permits(), 63);
        let orphans = self.pool.supervisor.orphan_registry().unwrap();
        orphans.flush().await;
        let records = OrphanRegistry::open(orphans.path()).unwrap().inherited();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].program, "/usr/bin/env");
        assert_eq!(records[0].label, "background job");
        assert_eq!(
            records[0].start_time,
            fleet_proc::process_start_time(records[0].pid)
        );
        assert!(records[0].start_time.is_some());
        key
    }

    fn drained(&self) {
        let supervisor = &self.pool.supervisor;
        assert_eq!(supervisor.live_count(), 0);
        assert_eq!(supervisor.orphan_registry().unwrap().live_len(), 0);
        assert_eq!(self.pool.slots.available_permits(), 64);
    }
}

async fn make_fifo(path: &Path) {
    let status = tokio::process::Command::new("/usr/bin/mkfifo")
        .arg(path)
        .status()
        .await
        .unwrap();
    assert!(status.success());
}

fn args(argv: &[&str]) -> Vec<String> {
    argv.iter().map(|arg| (*arg).to_owned()).collect()
}

async fn event(jobs: &mut Registry) -> Event {
    timeout(Duration::from_secs(10), jobs.next()).await.unwrap()
}

#[tokio::test]
async fn legacy_list_keeps_running_jobs_and_newest_results() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    for n in 0..16 {
        jobs.results.push_back((
            Key {
                owner: rig.owner,
                id: format!("result-{n}"),
            },
            Output {
                expires: Instant::now() + RETENTION + Duration::from_secs(n),
                agent: false,
                pending: None,
                status: Status::Exit(ExitKind::Success),
                stdout: String::new(),
                stderr: String::new(),
                stdout_cut: false,
                stderr_cut: false,
            },
        ));
    }
    for (start, end) in [(0, 5), (5, 21)] {
        jobs.active.extend((start..end).map(|n| Slot {
            key: Key {
                owner: rig.owner,
                id: format!("running-{n}"),
            },
            stop: CancellationToken::new(),
            agent: Some(false),
            started: None,
            worker: tokio::spawn(std::future::pending()),
        }));
        let listed: Vec<_> = jobs
            .legacy_jobs(Some(OPEN_LIMIT + RESULT_LIMIT))
            .map(|(key, found)| (key.id.clone(), job_status(found)))
            .collect();
        let running: Vec<_> = (0..end)
            .map(|n| (format!("running-{n}"), JobStatus::Running))
            .collect();
        assert!(listed.starts_with(&running), "{listed:?}");
        if end == 5 {
            let results: Vec<_> = (1..16)
                .rev()
                .map(|n| (format!("result-{n}"), JobStatus::Exited(0)))
                .collect();
            assert_eq!(listed[5..], results);
        } else {
            assert_eq!(listed, running);
        }
    }
}

#[tokio::test]
async fn legacy_reads_omit_a_failed_start_notice_while_the_worker_waits() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let key = Key {
        owner: rig.owner,
        id: "no-start-notice".into(),
    };
    let (notice, started) = oneshot::channel();
    let (release, wait) = oneshot::channel::<()>();
    jobs.active.push(Slot {
        key: key.clone(),
        stop: CancellationToken::new(),
        agent: None,
        started: Some(started),
        worker: tokio::spawn(async move {
            let _ = wait.await;
            Err(failed())
        }),
    });
    drop(notice);
    assert!(futures::poll!(std::pin::pin!(Registry::change(&mut jobs.active))).is_pending());
    let listed = jobs.legacy_jobs(Some(OPEN_LIMIT + RESULT_LIMIT)).count();
    let fetched = jobs.legacy_snapshot(&key).ok().map(|job| job.status);
    release.send(()).unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Failed(..)));
    assert_eq!((listed, fetched), (0, None));
}

#[tokio::test]
async fn private_tails_survive_reap_without_trace_output() {
    let rig = Rig::new();
    let log = rig.home.path().join("log");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(std::fs::File::create(&log).unwrap())
        .finish();
    crate::test_tempdir::keep_log_lines();
    let capture = tracing::subscriber::set_default(subscriber);
    tracing::debug!(target: "fleet_proc::stderr", "capture-ready");
    let mut jobs = rig.open();
    let script = "printf '%131072sstdout-end' x; \
                  printf '%131072s' y >&2; printf '\\nprivate-end' >&2; exit 7";
    let key = rig.start(&mut jobs, &["sh", "-c", script]).unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    let Event::Finished(done, Status::Exit(ExitKind::Code(7)), false) = event(&mut jobs).await
    else {
        panic!("missing exit status")
    };
    assert_eq!(key, done);
    rig.drained();
    let Some(Lookup::Complete(output)) = jobs.lookup(&key) else {
        panic!("missing output")
    };
    assert!(output.stdout_cut && output.stderr_cut);
    assert_eq!(output.stdout.len(), 4096);
    assert!(output.stdout.ends_with("stdout-end"));
    assert!(output.stderr.ends_with("private-end"));
    assert!(!format!("{output:?}").contains("private-end"));
    drop(capture);
    let text = std::fs::read_to_string(log).unwrap();
    assert!(text.contains("capture-ready"));
    assert!(!text.contains("private-end"), "job output in trace");
    assert_eq!(output.stderr.len(), 4096);
}

#[tokio::test]
async fn output_hides_session_credentials_also_at_the_cut() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let id = SessionId::new();
    let value = format!("{id}.{}", "ab".repeat(32));
    // The cut keeps the last 35 characters of the first value.
    let pad = " ".repeat(TAIL - 35 - 1 - value.len());
    let text = format!("{value} {value}{pad}");
    let script = "printf %s \"$1\"; printf %s \"$1\" >&2";
    let argv = ["sh", "-c", script, "sh", &text];
    let key = rig.start(&mut jobs, &argv).unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    assert!(matches!(event(&mut jobs).await, Event::Finished(..)));
    let Some(Lookup::Complete(output)) = jobs.lookup(&key) else {
        panic!("missing output")
    };
    let shown = format!(" {id}.[redacted]{pad}");
    assert!(output.stdout == shown && output.stderr == shown);
    assert!(output.stdout_cut && output.stderr_cut);

    let key = start_agent(&rig, &mut jobs, &argv);
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    assert!(matches!(event(&mut jobs).await, Event::Finished(..)));
    let reply = jobs.agent_snapshot(&key, false).unwrap();
    assert_eq!(reply.status, JobStatus::Exited(0));
    assert!(reply.stdout == shown && reply.stderr == shown);
    assert!(reply.stdout_cut && reply.stderr_cut);
    rig.drained();
}

#[tokio::test]
async fn child_gets_only_the_fixed_path() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let key = rig.start(&mut jobs, &["env"]).unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    assert!(matches!(
        event(&mut jobs).await,
        Event::Finished(_, Status::Exit(ExitKind::Success), false)
    ));
    let Some(Lookup::Complete(output)) = jobs.lookup(&key) else {
        panic!("missing environment")
    };
    assert_eq!(output.stdout.trim(), "PATH=/usr/bin:/bin");
    rig.drained();
}

#[tokio::test]
async fn agent_job_uses_caller_context_without_granting_fleet_access() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let cwd = rig.home.path().join("subdir");
    std::fs::create_dir(&cwd).unwrap();
    std::fs::write(cwd.join("input"), b"job-data").unwrap();
    let config = DaemonConfig {
        agent_env: vec![("PROBE".into(), Some("owner value".into()))],
        ..DaemonConfig::default()
    };
    let launch = Launch::agent(
        cwd,
        &config,
        Some(":rel:/bin::.:/usr/bin:"),
        Duration::from_hours(4),
    )
    .unwrap();
    let script = r#"test "${FLEET_SESSION_CREDENTIAL+x}${ALIAS+x}" = '' &&
        test "$FLEET_BACKGROUND_JOB" = 1 && test "$PROBE" = 'owner value' &&
        test "$PATH" = '/bin:/usr/bin' && test "$1" = 'literal $PROBE' &&
        ! read -r line && cat input"#;
    let key = jobs
        .start(
            args(&["sh", "-c", script, "probe", "literal $PROBE"]),
            move |_| Ok(launch),
        )
        .unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    assert!(matches!(
        event(&mut jobs).await,
        Event::Finished(_, Status::Exit(ExitKind::Success), true)
    ));
    let result = jobs.agent_snapshot(&key, false).unwrap();
    assert_eq!(result.stdout, "job-data");
    rig.drained();
}

#[test]
fn agent_job_rejects_invalid_context() {
    let rig = Rig::new();
    let cwd = rig.home.path().to_owned();
    let config = DaemonConfig::default();
    for duration in [Duration::ZERO, Duration::from_secs(14_401)] {
        assert!(Launch::agent(cwd.clone(), &config, None, duration).is_err());
    }
    for path in [
        "/bin\0",
        "::.",
        "relative",
        "",
        &format!("/{}", "x".repeat(16_384)),
    ] {
        assert!(Launch::agent(cwd.clone(), &config, Some(path), LIFETIME).is_err());
    }
    let mut jobs = rig.open();
    assert!(rig.start(&mut jobs, &["FOO=1", "make", "test"]).is_err());
}

#[tokio::test]
async fn agent_job_exports_only_the_permitted_environment() {
    use fleet_core::endpoint::EndpointApi;
    use fleet_gateway::{Gateway, NoCredential, RouteSpec};
    use fleet_harness::{ToolCallCtx, ToolDef, ToolHost, ToolOutput};

    struct Host;
    #[async_trait::async_trait]
    impl ToolHost for Host {
        fn tools(&self) -> Vec<ToolDef> {
            Vec::new()
        }
        async fn call(&self, _: ToolCallCtx, _: &str, _: serde_json::Value) -> ToolOutput {
            unreachable!()
        }
    }
    let rig = Rig::new();
    let mut jobs = rig.open();
    let session = rig.owner.0;
    let credentials = crate::credentials::Credentials::new();
    let (credential, _guard) = credentials.issue(session);
    let routes = crate::broker::ToolRoutes::default();
    routes.set_endpoint("http://127.0.0.1:1/mcp");
    let tools = routes.grant(session, Arc::new(Host)).unwrap();
    let gateway = Gateway::bind_loopback(fleet_gateway::GatewayConfig::default())
        .await
        .unwrap();
    let spec = || {
        RouteSpec::new(
            session,
            EndpointApi::OpenAiResponses,
            "https://example.invalid",
            Arc::new(NoCredential),
        )
    };
    let model = gateway.register(spec()).unwrap();
    let mcp = gateway.register(spec().mcp_profile()).unwrap();
    let issued = [
        (
            fleet_core::session_credential::SESSION_CREDENTIAL_ENV,
            credential.to_env_value(),
        ),
        ("FLEET_TOOL_BEARER", tools.bearer),
        (
            fleet_harness::endpoint::CODEX_KEY_ENV,
            model.token().to_owned(),
        ),
        ("FLEET_MCP_BEARER", mcp.token().to_owned()),
        ("FLEET_SOCKET_TOKEN", crate::server::new_token()),
        ("FLEET_HTTP_TOKEN", crate::server::new_token()),
    ];
    let path = "/open/bin:/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin";
    let mut config = DaemonConfig {
        agent_env: vec![
            ("PATH".into(), Some(path.into())),
            ("HOME".into(), Some("/owner".into())),
            ("PROBE".into(), Some("kept".into())),
        ],
        ..DaemonConfig::default()
    };
    config.agent_env.extend(
        issued
            .iter()
            .map(|(name, value)| (String::from(*name), Some(value.clone()))),
    );
    let launch = Launch::agent(rig.home.path().to_owned(), &config, None, LIFETIME).unwrap();
    let key = jobs
        .start(args(&["env", "FOO=1", "/usr/bin/env"]), move |_| Ok(launch))
        .unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    assert!(matches!(
        event(&mut jobs).await,
        Event::Finished(_, Status::Exit(ExitKind::Success), true)
    ));
    let result = jobs.agent_snapshot(&key, false).unwrap();
    assert!(!result.stdout_cut && result.stderr.is_empty());
    for (_, value) in issued {
        assert!(!result.stdout.contains(&value));
    }
    for expected in [
        "FOO=1",
        "FLEET_BACKGROUND_JOB=1",
        "HOME=/owner",
        "PROBE=kept",
        &format!("PATH={path}"),
    ] {
        assert!(result.stdout.lines().any(|line| line == expected));
    }
    assert!(result.stdout.lines().all(|line| {
        let name = line.split_once('=').unwrap().0;
        fleet_proc::SAFE_ENV_ALLOWLIST.contains(&name)
            || matches!(name, "PROBE" | "FOO" | "FLEET_BACKGROUND_JOB")
    }));
    gateway.shutdown().await;
    rig.drained();
}

#[tokio::test]
async fn agent_job_returns_status_until_exit_and_stops_only_the_selected_job() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let other = rig.blocked(&mut jobs).await;
    let launch = Launch::agent(
        rig.home.path().to_owned(),
        &DaemonConfig::default(),
        None,
        LIFETIME,
    )
    .unwrap();
    let script = "printf 'out'; printf 'err' >&2; : > ready; exec /bin/cat gate";
    let key = jobs
        .start(args(&["/bin/sh", "-c", script]), move |_| Ok(launch))
        .unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    timeout(Duration::from_secs(10), async {
        while !rig.home.path().join("ready").exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let job = jobs.agent_snapshot(&key, false).unwrap();
    assert_eq!(job.status, JobStatus::Running);
    assert!(job.stdout.is_empty() && job.stderr.is_empty());
    assert!(jobs.agent_snapshot(&other, true).is_err());
    assert!(jobs.legacy_snapshot(&key).is_err());
    assert_eq!(jobs.legacy_jobs(None).count(), 1);
    jobs.agent_snapshot(&key, true).unwrap();
    jobs.agent_snapshot(&key, true).unwrap();
    assert!(matches!(
        event(&mut jobs).await,
        Event::Finished(_, Status::Stopped, true)
    ));
    let job = jobs.agent_snapshot(&key, true).unwrap();
    assert_eq!(job.status, JobStatus::Stopped);
    assert_eq!(jobs.legacy_jobs(None).count(), 1);
    assert_eq!((job.stdout.as_str(), job.stderr.as_str()), ("out", "err"));
    assert!(matches!(jobs.lookup(&other), Some(Lookup::Running)));
    jobs.cancel();
    assert!(matches!(event(&mut jobs).await, Event::Closed));
    rig.drained();
}

fn start_agent(rig: &Rig, jobs: &mut Registry, argv: &[&str]) -> Key {
    let cwd = rig.home.path().to_owned();
    let launch = Launch::agent(cwd, &DaemonConfig::default(), None, LIFETIME).unwrap();
    jobs.start(args(argv), move |_| Ok(launch)).unwrap()
}

#[tokio::test]
async fn completed_worker_still_reports_spawn_before_exit() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let key = start_agent(&rig, &mut jobs, &["/bin/sh", "-c", "exit 7"]);
    timeout(Duration::from_secs(10), async {
        while !jobs.active[0].worker.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(id) if id == key));
    assert!(
        matches!(event(&mut jobs).await, Event::Finished(id, Status::Exit(ExitKind::Code(7)), true) if id == key)
    );
    assert_eq!(
        jobs.agent_snapshot(&key, true).unwrap().status,
        JobStatus::Exited(7)
    );
    rig.drained();
}

#[tokio::test]
async fn timeout_reaps_before_releasing_capacity() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let key = rig.blocked(&mut jobs).await;
    let launch = Launch::agent(
        rig.home.path().to_owned(),
        &DaemonConfig::default(),
        None,
        Duration::from_hours(4),
    )
    .unwrap();
    let long = jobs
        .start(args(&["/bin/cat", "gate"]), move |_| Ok(launch))
        .unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    assert!(matches!(jobs.lookup(&key), Some(Lookup::Running)));
    tokio::select! {
        biased;
        _ = jobs.next() => panic!("blocked job completed"),
        () = tokio::task::yield_now() => {}
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1801)).await;
    tokio::time::resume();
    let Event::Finished(done, Status::TimedOut, false) = event(&mut jobs).await else {
        panic!("missing timeout")
    };
    assert_eq!(key, done);
    tokio::time::pause();
    tokio::time::advance(Duration::from_hours(1)).await;
    tokio::time::resume();
    assert_eq!(
        jobs.agent_snapshot(&long, false).unwrap().status,
        JobStatus::Running
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_hours(3)).await;
    tokio::time::resume();
    assert!(
        matches!(event(&mut jobs).await, Event::Finished(id, Status::TimedOut, true) if id == long)
    );
    assert_eq!(
        jobs.agent_snapshot(&long, true).unwrap().status,
        JobStatus::TimedOut
    );
    rig.drained();
}

#[tokio::test]
async fn exit_observation_outlives_the_worker() {
    for lost in [true, false] {
        let rig = Rig::new();
        let mut jobs = rig.open();
        let store = recorded_pool(&rig).await;
        jobs.store = Some(store.clone());
        let (release, delay) = oneshot::channel();
        *rig.pool.reap_pause.lock() = Some(delay);
        make_fifo(&rig.home.path().join("gate")).await;
        let key = start_agent(&rig, &mut jobs, &["/bin/cat", "gate"]);
        assert!(matches!(event(&mut jobs).await, Event::Started(_)));
        let pid = rig.pool.owners.lock()[&rig.owner.0].jobs[&key].pid.unwrap();
        let start = fleet_proc::process_start_time(pid).unwrap();
        if lost {
            jobs.active[0].worker.abort();
            assert!(matches!(event(&mut jobs).await, Event::Failed(..)));
            let error = jobs.agent_snapshot(&key, false).unwrap_err();
            let code = serde_json::to_value(error.code).unwrap();
            assert_eq!(code, "started_cleanup_pending");
        } else {
            jobs.agent_snapshot(&key, true).unwrap();
            assert!(matches!(event(&mut jobs).await, Event::Unconfirmed));
        }
        assert_eq!(rig.pool.slots.available_permits(), 63);
        assert_eq!(jobs.slots.available_permits(), 3);
        assert!(rig.pool.blocking_job(rig.owner.0).is_some());
        let delete = || store.write(fleet_store::WriteCmd::DeleteSession(rig.owner.0));
        let refusal = delete().await.unwrap_err().to_string();
        assert!(refusal.contains(&key.id), "{refusal}");
        release.send(()).unwrap();
        let all = jobs.slots.acquire_many(4);
        drop(timeout(Duration::from_secs(5), all).await.unwrap().unwrap());
        assert_eq!(rig.pool.slots.available_permits(), 64);
        assert!(rig.pool.blocking_job(rig.owner.0).is_none());
        let rows = || store.read(|conn| fleet_store::kv::entries_with_prefix(conn, "agent-job:"));
        let result = timeout(Duration::from_secs(5), async {
            loop {
                let data = rows().await.unwrap();
                let value: serde_json::Value = serde_json::from_slice(&data[0].1).unwrap();
                if value["state"] == "finished" {
                    break value;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(result["cause"], if lost { "error" } else { "stopped" });
        assert_eq!(result["pid"], pid);
        assert_eq!(result["start"], start);
        delete().await.unwrap();
        let retry = |state: &str| {
            let data = json!({"state": state});
            let command = fleet_store::WriteCmd::AgentJob(rig.owner.0, key.id.clone(), data);
            store.write(command)
        };
        assert_eq!(retry("finished").await.unwrap().rows, 0);
        assert!(retry("intent").await.is_err());
        assert!(!recorded(&store).await);
        if !lost {
            let job = jobs.agent_snapshot(&key, false).unwrap();
            assert_eq!(job.status, JobStatus::Stopped);
        }
    }
}

#[tokio::test]
async fn a_worker_lost_after_the_stop_signal_keeps_the_cause() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let store = recorded_pool(&rig).await;
    jobs.store = Some(store.clone());
    let script = "trap ': > stopping' TERM; : > ready; while :; do /bin/sleep 0.05; done";
    let key = start_agent(&rig, &mut jobs, &["/bin/sh", "-c", script]);
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    let seen = async |name| {
        while !rig.home.path().join(name).exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let limit = Duration::from_secs(5);
    timeout(limit, seen("ready")).await.unwrap();
    jobs.agent_snapshot(&key, true).unwrap();
    timeout(limit, seen("stopping")).await.unwrap();
    jobs.active[0].worker.abort();
    assert!(matches!(event(&mut jobs).await, Event::Failed(..)));
    timeout(limit, rig.pool.drain()).await.unwrap();
    let rows = store.read(|conn| fleet_store::kv::entries_with_prefix(conn, "agent-job:"));
    let data: serde_json::Value = serde_json::from_slice(&rows.await.unwrap()[0].1).unwrap();
    assert_eq!(data["cause"], "stopped");
}

#[tokio::test]
async fn shutdown_flushes_exit_proof_through_a_full_queue() {
    use fleet_store::{Store, StoreConfig, WriteCmd};
    let rig = Rig::new();
    let mut jobs = rig.open();
    let store = recorded_pool(&rig).await;
    jobs.store = Some(store.clone());
    let (release, delay) = oneshot::channel();
    *rig.pool.reap_pause.lock() = Some(delay);
    start_agent(&rig, &mut jobs, &["/bin/sh", "-c", "exit 0"]);
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    assert!(matches!(event(&mut jobs).await, Event::Unconfirmed));
    let (entered, mut waiting) = mpsc::channel(1);
    let (resume, paused) = std::sync::mpsc::channel();
    let paused = Mutex::new(paused);
    let pause = move || {
        entered.try_send(()).unwrap();
        paused.lock().recv_timeout(Duration::from_secs(10)).is_ok()
    };
    let blocked = store.write_if(WriteCmd::Batch(vec![]), pause);
    tokio::pin!(blocked);
    tokio::select! {
        _ = &mut blocked => panic!("writer did not pause"),
        Some(()) = waiting.recv() => {}
    }
    if store.has_room(1) {
        store.try_write_nowait(WriteCmd::Batch(vec![])).unwrap();
    }
    assert!(!store.has_room(1));
    rig.pool.close();
    release.send(()).unwrap();
    drop(jobs.slots.acquire_many(4).await.unwrap());
    let drain = rig.pool.drain();
    tokio::pin!(drain);
    let pending = futures::poll!(&mut drain).is_pending();
    resume.send(()).unwrap();
    drain.await;
    blocked.await.unwrap();
    store.clone().close().await.unwrap();
    let reopened = Store::open(rig.home.path().join("jobs.db"), StoreConfig::default()).unwrap();
    let rows = reopened
        .read(|conn| fleet_store::kv::entries_with_prefix(conn, "agent-job:"))
        .await
        .unwrap();
    let data: serde_json::Value = serde_json::from_slice(&rows[0].1).unwrap();
    assert_eq!(data["state"], "finished");
    assert!(pending);
    let delete = WriteCmd::DeleteSession(rig.owner.0);
    reopened.write(delete).await.unwrap();
}

async fn recorded_pool(rig: &Rig) -> fleet_store::Store {
    let store = fleet_store::Store::open(
        rig.home.path().join("jobs.db"),
        fleet_store::StoreConfig {
            queue_capacity: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let mut row = crate::sessions::tabs::tests::row();
    row.id = rig.owner.0;
    row.root = row.id;
    let insert = fleet_store::WriteCmd::UpsertSession(row);
    store.write(insert).await.unwrap();
    let (tx, _rx) = mpsc::channel(1);
    rig.pool.owners.lock().insert(
        rig.owner.0,
        Seat {
            reason: None,
            epoch: rig.owner.1,
            worktree: None,
            stop: rig.revoked.clone(),
            tx,
            jobs: HashMap::new(),
        },
    );
    store
}

async fn recorded_job(rig: &Rig) -> (RunningJob, fleet_store::Store, Instant) {
    let store = recorded_pool(rig).await;
    let record = Record {
        proof: OnceLock::new(),
        cause: OnceLock::new(),
        changed: Arc::default(),
        key: Key {
            owner: rig.owner,
            id: "test".into(),
        },
        program: Some("test".into()),
        pool: rig.pool.clone(),
        hooks: None,
        store: store.clone(),
    };
    record.write().await.unwrap();
    let deadline = record.start(LIFETIME, true).unwrap();
    let job = RunningJob {
        revoked: rig.revoked.clone(),
        owner_stop: CancellationToken::new(),
        record: Some(Arc::new(record)),
        delayed: false,
        permit: Some(Reservation {
            _wake: Wake(Arc::default()),
            checkout: None,
            open: Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
            global: rig.pool.slots.clone().try_acquire_owned().unwrap(),
        }),
    };
    (job, store, deadline)
}

async fn recorded(store: &fleet_store::Store) -> bool {
    store
        .read(|conn| fleet_store::kv::has_prefix(conn, "agent-job:"))
        .await
        .unwrap()
}

#[test]
fn a_record_names_only_a_program_that_is_certain() {
    for (argv, name) in [
        (&["./tools/make", "test"][..], Some("make")),
        (&["/usr/bin/env", "A=1", "/opt/make", "test"], Some("make")),
        (&["/usr/bin/env", "-u", "LANG", "make"], None),
        (&["/usr/bin/env", "--unset=LANG", "make"], None),
        // A program of the project can have this name.
        (&["./env", "make"], Some("env")),
        (&["env", "A=1", "make"], None),
    ] {
        assert_eq!(program_name(&args(argv)).as_deref(), name, "{argv:?}");
    }
}

#[tokio::test]
async fn completed_child_keeps_its_result_and_record() {
    let rig = Rig::new();
    let (job, store, _) = recorded_job(&rig).await;
    let child = rig
        .pool
        .supervisor
        .spawn(SpawnSpec::new("/bin/sh").args(["-c", "exit 7"]))
        .unwrap();
    child.wait().await.unwrap();
    job.owner_stop.cancel();
    let result = shutdown_for(&child, Ok(Status::Stopped), job.record.as_deref()).await;
    assert!(matches!(result, Ok(Status::Exit(ExitKind::Code(7)))));
    assert!(job.record.as_ref().unwrap().cause.get().is_none());
    job.finish(child, &result);
    assert!(recorded(&store).await);
    assert!(rig.pool.blocking_job(rig.owner.0).is_none());
    rig.drained();
}

#[tokio::test]
async fn first_shutdown_cause_decides_the_record() {
    for expected in [Ok(Status::Stopped), Err(stopped()), Ok(Status::TimedOut)] {
        let rig = Rig::new();
        let (job, store, _) = recorded_job(&rig).await;
        let gate = rig.home.path().join("gate");
        make_fifo(&gate).await;
        let child = rig
            .pool
            .supervisor
            .spawn(SpawnSpec::new("/bin/cat").arg(gate).stdin(StdioMode::Null))
            .unwrap();
        if expected.is_err() {
            rig.revoked.cancel();
        }
        job.owner_stop.cancel();
        let deadline = if expected == Ok(Status::TimedOut) {
            Instant::now() - Duration::from_secs(1)
        } else {
            Instant::now() + LIFETIME
        };
        let result = job.wait(&child, &rig.pool, deadline).await;
        assert!(child.try_status().is_some());
        rig.revoked.cancel();
        rig.pool.close();
        job.finish(child, &result);
        assert_eq!(result, expected);
        assert!(recorded(&store).await);
        assert!(rig.pool.blocking_job(rig.owner.0).is_none());
        rig.drained();
    }
}

#[tokio::test]
async fn unresolved_wait_stops_blocking_park_but_keeps_capacity() {
    let mut rig = Rig::new();
    rig.pool.simulate_reap_timeout = true;
    let (job, store, deadline) = recorded_job(&rig).await;
    let gate = rig.home.path().join("gate");
    make_fifo(&gate).await;
    let mut child = rig
        .pool
        .supervisor
        .spawn(SpawnSpec::new("/bin/cat").arg(&gate).stdin(StdioMode::Null))
        .unwrap();
    job.record.as_ref().unwrap().started(child.pid());
    job.owner_stop.cancel();
    let pipe = child.take_stdout().unwrap();
    let output = collect(child, pipe, deadline, job, rig.pool.clone(), true)
        .await
        .unwrap();
    assert_eq!(output.status, Status::ReapUnconfirmed);
    tokio::time::pause();
    let cutoff = deadline + Duration::from_mins(15);
    let before_cutoff = cutoff.checked_sub(Duration::from_millis(1)).unwrap();
    tokio::time::advance(before_cutoff - Instant::now()).await;
    assert!(output.expires < Instant::now());
    let owner = rig.owner.0;
    assert_eq!(rig.pool.blocking_job(owner).as_deref(), Some("test (test)"));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(rig.pool.blocking_job(owner).is_none());
    assert_eq!(rig.pool.slots.available_permits(), 63);
    assert_eq!(rig.pool.supervisor.live_count(), 1);
    let here = WorktreeId::new();
    {
        let mut replacement = rig.pool.owners.lock();
        let seat = replacement.get_mut(&owner).unwrap();
        seat.epoch += 1;
        let key = Key {
            owner: (owner, seat.epoch),
            id: "test".into(),
        };
        seat.jobs.insert(
            key,
            Claim {
                agent: true,
                program: None,
                deadline: cutoff + LIFETIME,
                pid: None,
                failed: false,
            },
        );
        seat.worktree = Some(here);
    }
    // Also the one without exit proof: its lease stays, too.
    assert_eq!(rig.pool.count_in(here), 2);
    tokio::time::resume();
    tokio::fs::write(gate, []).await.unwrap();
    let all = rig.pool.slots.acquire_many(64);
    drop(timeout(Duration::from_secs(5), all).await.unwrap().unwrap());
    rig.drained();
    assert!(recorded(&store).await);
    // Without a certain name the text has only the ID.
    assert_eq!(rig.pool.blocking_job(owner).as_deref(), Some("test"));
}

#[tokio::test]
async fn unconfirmed_job_has_no_final_output() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let (running, _store, _) = recorded_job(&rig).await;
    let record = running.record.unwrap();
    let key = Key {
        owner: rig.owner,
        id: "unconfirmed".into(),
    };
    jobs.results.push_back((
        key.clone(),
        Output {
            pending: Some(record.clone()),
            expires: Instant::now() + RETENTION,
            agent: true,
            status: Status::ReapUnconfirmed,
            stdout: "partial".into(),
            stderr: "partial".into(),
            stdout_cut: true,
            stderr_cut: true,
        },
    ));
    for stop in [false, true] {
        let job = jobs.agent_snapshot(&key, stop).unwrap();
        assert_eq!(job.status, JobStatus::ReapUnconfirmed);
        assert!(job.stdout.is_empty() && job.stderr.is_empty());
        assert!(!job.stdout_cut && !job.stderr_cut);
    }
    record.proof.set(ExitKind::Code(7)).unwrap();
    let job = jobs.agent_snapshot(&key, false).unwrap();
    assert_eq!(job.status, JobStatus::Exited(7));
    assert_eq!(job.stdout, "partial");
    assert_eq!(job.stderr, "partial");
    assert!(job.stdout_cut && job.stderr_cut);
    jobs.cancel();
    let closing = jobs.agent_snapshot(&record.key, false).unwrap();
    assert_eq!(closing.status, JobStatus::ReapUnconfirmed);
    assert!(closing.stdout.is_empty() && closing.stderr.is_empty());
    assert!(jobs.legacy_snapshot(&record.key).is_err());
    let mut foreign = record.key.clone();
    foreign.owner.1 += 1;
    assert!(jobs.agent_snapshot(&foreign, false).is_err());
}

#[tokio::test]
async fn unconfirmed_reap_outlives_close() {
    for cancel in [false, true] {
        let rig = Rig::new();
        let mut jobs = rig.open();
        jobs.store = Some(recorded_pool(&rig).await);
        jobs.pool.simulate_reap_timeout = true;
        let key = rig.blocked(&mut jobs).await;
        let claimed = || rig.pool.owners.lock()[&rig.owner.0].jobs.contains_key(&key);
        if !cancel {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(1801)).await;
            tokio::time::resume();
            let done = event(&mut jobs).await;
            assert!(matches!(done, Event::Unconfirmed));
            let job = jobs.legacy_snapshot(&key).unwrap();
            assert_eq!(job.status, JobStatus::ReapUnconfirmed);
            assert!(job.stdout.is_empty() && job.stderr.is_empty());
        }
        jobs.cancel();
        let closing = jobs.legacy_snapshot(&key).unwrap();
        assert_eq!(closing.status, JobStatus::ReapUnconfirmed);
        assert!(jobs.agent_snapshot(&key, false).is_err());
        assert!(matches!(event(&mut jobs).await, Event::Closed));
        assert!(claimed());
        jobs.renew_for_waiters().unwrap();
        let mut asked = key.clone();
        asked.owner = jobs.owner;
        let job = jobs.legacy_snapshot(&asked).unwrap();
        assert_eq!(job.status, JobStatus::ReapUnconfirmed);
        assert!(jobs.agent_snapshot(&asked, false).is_err());
        assert_eq!(rig.pool.slots.available_permits(), 63);
        let supervisor = &rig.pool.supervisor;
        assert_eq!(supervisor.live_count(), 1);
        supervisor.shutdown_all(ShutdownLadder::default()).await;
        let all = rig.pool.slots.acquire_many(64);
        drop(timeout(Duration::from_secs(5), all).await.unwrap().unwrap());
        assert!(!claimed());
        rig.drained();
    }
}

#[tokio::test]
async fn unconfirmed_reaps_hold_open_capacity_until_reaped() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    jobs.pool.simulate_reap_timeout = true;
    for index in 0..4 {
        let gate = format!("gate-{index}");
        make_fifo(&rig.home.path().join(&gate)).await;
        rig.start(&mut jobs, &["cat", &gate]).unwrap();
        assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1801)).await;
    tokio::time::resume();
    for _ in 0..4 {
        let done = event(&mut jobs).await;
        assert!(matches!(done, Event::Unconfirmed));
    }
    assert_eq!(rig.pool.supervisor.live_count(), 4);
    assert_eq!(rig.pool.slots.available_permits(), 60);
    let fifth = rig.start(&mut jobs, &["true"]);
    for index in 0..4 {
        let gate = rig.home.path().join(format!("gate-{index}"));
        tokio::fs::write(gate, []).await.unwrap();
    }
    assert_eq!(fifth, Err(full()));
    let all = rig.pool.slots.acquire_many(64);
    drop(timeout(Duration::from_secs(5), all).await.unwrap().unwrap());
    rig.start(&mut jobs, &["true"]).unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    assert!(matches!(event(&mut jobs).await, Event::Finished(..)));
    rig.drained();
}

#[tokio::test]
async fn split_utf8_and_inherited_stderr_are_cut() {
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::{UnixListener, UnixStream};

    if std::env::var_os("FLEET_TEST_HOLD_STDERR").is_some() {
        rustix::process::setsid().unwrap();
        let mut hold = UnixStream::connect("hold").await.unwrap();
        timeout(Duration::from_secs(10), hold.read_u8())
            .await
            .unwrap()
            .unwrap();
        return;
    }
    let rig = Rig::new();
    let mut jobs = rig.open();
    make_fifo(&rig.home.path().join("ready")).await;
    let mut ready = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(rig.home.path().join("ready"))
        .unwrap();
    let listener = UnixListener::bind(rig.home.path().join("hold")).unwrap();
    let exe = std::env::current_exe().unwrap();
    let script = r#"printf '\303\251%4095s' ''
FLEET_TEST_HOLD_STDERR=1 "$1" --exact sessions::jobs::tests::split_utf8_and_inherited_stderr_are_cut >/dev/null &
read -r ready <ready"#;
    let argv = ["/bin/sh", "-c", script, "sh", exe.to_str().unwrap()];
    let key = rig.start(&mut jobs, &argv).unwrap();
    assert!(matches!(event(&mut jobs).await, Event::Started(_)));
    let (mut hold, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    std::io::Write::write_all(&mut ready, b"ready\n").unwrap();
    let done = event(&mut jobs).await;
    assert!(matches!(
        done,
        Event::Finished(_, Status::Exit(ExitKind::Success), false)
    ));
    let Some(Lookup::Complete(output)) = jobs.lookup(&key) else {
        panic!("missing output")
    };
    hold.write_u8(1).await.unwrap();
    timeout(Duration::from_secs(5), hold.read_to_end(&mut Vec::new()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output.stdout, " ".repeat(4095));
    assert!(output.stdout_cut && output.stderr_cut);
    rig.drained();
}

#[tokio::test]
async fn close_revoke_and_shutdown_cancel_live_work() {
    for cause in ["close", "revoke", "shutdown"] {
        let rig = Rig::new();
        let mut jobs = rig.open();
        let key = rig.blocked(&mut jobs).await;
        match cause {
            "close" => jobs.cancel(),
            "revoke" => rig.revoked.cancel(),
            _ => rig.pool.close(),
        }
        assert!(jobs.lookup(&key).is_none());
        assert!(rig.start(&mut jobs, &["true"]).is_err());
        assert!(matches!(event(&mut jobs).await, Event::Closed));
        rig.drained();
    }
}

#[tokio::test]
async fn queued_wake_rechecks_owner_epoch_and_revocation() {
    let rig = Rig::new();
    let (session, epoch) = rig.owner;
    let (tx, _rx) = mpsc::channel(1);
    let stop = rig.revoked.clone();
    let seat = Seat {
        reason: None,
        jobs: HashMap::new(),
        epoch,
        worktree: None,
        stop,
        tx,
    };
    rig.pool.owners.lock().insert(session, seat);
    let guard = rig.pool.wake_guard(rig.owner);
    guard().await.unwrap();
    let foreign = rig.pool.wake_guard((SessionId::new(), epoch));
    assert!(foreign().await.is_err());
    rig.pool.owners.lock().get_mut(&session).unwrap().epoch += 1;
    assert!(guard().await.is_err());
    let current = rig.pool.wake_guard((session, epoch + 1));
    current().await.unwrap();
    rig.revoked.cancel();
    assert!(current().await.is_err());
}

#[tokio::test]
async fn only_the_issuing_open_can_read_a_result_until_expiry() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let mut keys = Vec::new();
    for _ in 0..17 {
        let key = rig.start(&mut jobs, &["true"]).unwrap();
        assert!(
            !jobs
                .legacy_jobs(None)
                .any(|(candidate, _)| *candidate == key)
        );
        assert!(matches!(event(&mut jobs).await, Event::Started(_)));
        assert!(matches!(event(&mut jobs).await, Event::Finished(..)));
        keys.push(key);
    }
    assert!(jobs.lookup(&keys[0]).is_none());
    assert_eq!(jobs.legacy_jobs(None).count(), 16);
    let mut other = keys[1].clone();
    other.owner.0 = SessionId::new();
    assert!(jobs.lookup(&other).is_none());
    let mut newer = keys[1].clone();
    newer.owner.1 += 1;
    assert!(jobs.lookup(&newer).is_none());
    assert!(jobs.lookup(&keys[1]).is_some());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(901)).await;
    assert_eq!(jobs.legacy_jobs(None).count(), 0);
    assert!(jobs.lookup(&keys[16]).is_none());
    rig.drained();
}

#[tokio::test]
async fn slots_cover_preflight_and_roll_back_on_refusal() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let held = rig.pool.slots.try_acquire_many(60).unwrap();
    for _ in 0..4 {
        jobs.start(args(&["true"]), |_| Err(stopped())).unwrap();
    }
    assert!(rig.start(&mut rig.open(), &["true"]).is_err());
    drop(held);
    assert!(rig.start(&mut jobs, &["true"]).is_err());
    for _ in 0..4 {
        let Event::Failed(key, error) = event(&mut jobs).await else {
            panic!("expected refusal")
        };
        assert!(jobs.lookup(&key).is_none());
        assert_eq!(error, stopped());
    }
    assert_eq!(rig.pool.supervisor.spawned_total(), 0);
    rig.drained();
}

#[tokio::test]
async fn stalled_authorization_holds_capacity_after_timeout_or_close() {
    for close in [false, true] {
        let rig = Rig::new();
        let mut jobs = rig.open();
        let mut releases = Vec::new();
        for _ in 0..4 {
            let (entered, ready) = oneshot::channel();
            let (release, gate) = oneshot::channel();
            releases.push(release);
            let cwd = rig.home.path().to_owned();
            jobs.start(args(&["true"]), move |_| {
                entered.send(()).unwrap();
                gate.blocking_recv().map_err(|_| stopped())?;
                Ok(Launch::legacy(cwd))
            })
            .unwrap();
            timeout(Duration::from_secs(5), ready)
                .await
                .unwrap()
                .unwrap();
        }
        if close {
            jobs.cancel();
            assert!(matches!(event(&mut jobs).await, Event::Closed));
        } else {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(6)).await;
            tokio::time::resume();
            for _ in 0..4 {
                let Event::Failed(_, error) = event(&mut jobs).await else {
                    panic!("missing authorization timeout")
                };
                assert_eq!(rig.pool.slots.available_permits(), 60);
                assert_eq!(error.code, fleet_protocol::error::ErrorCode::Timeout);
            }
            assert_eq!(rig.start(&mut jobs, &["true"]), Err(full()));
        }
        assert_eq!(rig.pool.slots.available_permits(), 60);
        for release in releases {
            release.send(()).unwrap();
        }
        let all = rig.pool.slots.acquire_many(64);
        drop(timeout(Duration::from_secs(5), all).await.unwrap().unwrap());
        assert_eq!(rig.pool.supervisor.spawned_total(), 0);
        if !close {
            rig.start(&mut jobs, &["true"]).unwrap();
            assert!(matches!(event(&mut jobs).await, Event::Started(_)));
            assert!(matches!(event(&mut jobs).await, Event::Finished(..)));
        }
        rig.drained();
    }
}

#[tokio::test]
async fn revocation_during_preflight_prevents_spawn() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    let cwd = rig.home.path().to_owned();
    let (entered, ready) = oneshot::channel();
    let (finished, cancelled) = oneshot::channel();
    jobs.start(args(&["true"]), move |token| {
        entered.send(()).unwrap();
        tokio::runtime::Handle::current().block_on(async {
            let wait = timeout(Duration::from_secs(5), token.cancelled());
            wait.await.unwrap();
        });
        finished.send(()).unwrap();
        Ok(Launch::legacy(cwd))
    })
    .unwrap();
    timeout(Duration::from_secs(10), ready)
        .await
        .unwrap()
        .unwrap();
    rig.revoked.cancel();
    assert!(matches!(event(&mut jobs).await, Event::Closed));
    let result = timeout(Duration::from_secs(2), cancelled).await.unwrap();
    result.unwrap();
    let all = rig.pool.slots.acquire_many(64);
    drop(timeout(Duration::from_secs(5), all).await.unwrap().unwrap());
    assert_eq!(rig.pool.supervisor.spawned_total(), 0);
    rig.drained();
}

#[tokio::test]
async fn dropping_registry_still_reaps_the_worker() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    rig.blocked(&mut jobs).await;
    drop(jobs);
    let permits = timeout(Duration::from_secs(10), rig.pool.slots.acquire_many(64))
        .await
        .unwrap()
        .unwrap();
    drop(permits);
    rig.drained();
}

#[tokio::test]
async fn launch_refuses_missing_tracking_and_invalid_programs() {
    let rig = Rig::new();
    let mut jobs = rig.open();
    for program in ["", "--help", "NAME=value", "bad\0name"] {
        assert!(rig.start(&mut jobs, &[program]).is_err());
    }
    let pool = Pool::new(Supervisor::new(), &CancellationToken::new());
    let mut untracked = pool.open(rig.owner, &rig.revoked);
    assert!(rig.start(&mut untracked, &["true"]).is_err());
    let missing = rig.home.path().join("missing");
    let key = jobs
        .start(args(&["true"]), move |_| Ok(Launch::legacy(missing)))
        .unwrap();
    let Event::Failed(done, error) = event(&mut jobs).await else {
        panic!("expected spawn failure")
    };
    assert_eq!(key, done);
    assert_eq!(error, failed());
    assert_eq!(rig.pool.supervisor.spawned_total(), 0);
    rig.drained();
}
