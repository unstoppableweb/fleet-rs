use super::*;
use crate::ctx::RequestCtx;
use fleet_core::model::HarnessRef;
use fleet_harness::fake::{FakeConfig, FakeDriver};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct ForkCleanupDriver {
    setup_failures: AtomicUsize,
    attempts: AtomicUsize,
    launches: AtomicUsize,
    closes: AtomicUsize,
    unknown: bool,
    unsupported: bool,
    guarded: bool,
}

impl ForkCleanupDriver {
    fn check_launch(
        &self,
        env: &[(String, Option<String>)],
        inherit: &fleet_harness::EnvInherit,
        check: Option<&fleet_harness::spi::OpenCheck>,
    ) -> Result<(), HarnessError> {
        if self.guarded {
            assert!(
                env.iter()
                    .any(|(name, value)| name == "PATH" && value.is_some())
            );
            assert!(
                matches!(inherit, fleet_harness::EnvInherit::MinimalPlus(names)
                if names.iter().any(|name| name == "FERRIC_PRUNE_SWEEP"))
            );
            assert!(check.is_some());
        }
        fleet_harness::spi::check_admission(check)?;
        self.launches.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[async_trait::async_trait]
impl fleet_harness::HarnessDriver for ForkCleanupDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Acp
    }

    fn capabilities(&self, _agent: Option<&str>) -> fleet_core::Capabilities {
        fleet_core::Capabilities::default()
    }

    async fn open(
        &self,
        _spec: SessionSpec,
        _sink: fleet_harness::EventSink,
    ) -> Result<Arc<dyn fleet_harness::HarnessSession>, HarnessError> {
        panic!("fork recovery must not attach the source or child")
    }

    async fn discard_acp_fork(
        &self,
        _source: &Session,
        _native: &NativeRef,
        launch: fleet_harness::spi::ForkLaunch<'_>,
        discard: fleet_harness::acp::ForkDiscard<'_>,
    ) -> Result<(), HarnessError> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        self.check_launch(launch.env, launch.env_inherit, launch.check_open.as_ref())?;
        if self.unsupported {
            return Err(HarnessError::Unsupported(
                "synthetic missing close capability",
            ));
        }
        if self
            .setup_failures
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(HarnessError::Unavailable(
                "synthetic pre-dispatch fault".into(),
            ));
        }
        discard.begin().await?;
        self.closes.fetch_add(1, Ordering::Relaxed);
        if self.unknown {
            return Err(HarnessError::Timeout("synthetic Close acknowledgement"));
        }
        discard.remember(ForkDiscardProof::Confirmed);
        Ok(())
    }

    async fn retry_acp_close(
        &self,
        spec: SessionSpec,
        _key: NativeKey,
        _previous: OperationId,
    ) -> Result<(), HarnessError> {
        self.check_launch(&spec.env, &spec.env_inherit, spec.check_open.as_ref())?;
        Err(HarnessError::Unavailable(
            "synthetic init diagnostic: /synthetic/private/adapter".into(),
        ))
    }
}

async fn recovery_rig(
    driver: Arc<ForkCleanupDriver>,
) -> (
    crate::test_tempdir::TempDir,
    Arc<crate::Kernel>,
    Session,
    NativeKey,
) {
    let dir = crate::test_tempdir::tempdir().unwrap();
    let mut config = crate::DaemonConfig::default();
    if driver.guarded {
        let ferric = dir.path().join("ferric");
        let bin = ferric.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        for name in ["ferric", "cargo"] {
            let file = bin.join(name);
            std::fs::write(&file, []).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
        }
        let install = crate::config::FerricInstall::inspect(&ferric).unwrap();
        config.agent_build = crate::config::AgentBuild::Ferric(install);
        config.agent_env = vec![("PATH".into(), Some(bin.to_str().unwrap().into()))];
    }
    let kernel = crate::test_support::open(
        crate::Paths::new(dir.path().join("home")),
        config,
        crate::DriverRegistry::new()
            .with(Arc::new(FakeDriver::new(FakeConfig::default())))
            .with(driver),
        fleet_proc::Supervisor::new(),
    )
    .await
    .unwrap();
    let request = serde_json::from_value(serde_json::json!({
        "harness": HarnessRef::new(HarnessKind::Fake), "cwd": dir.path(), "no_endpoint": true,
    }))
    .unwrap();
    let mut row = kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    kernel.sessions.stop(row.id).await.unwrap();
    row.harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("synthetic".into()),
    };
    row.native.id = Some("synthetic-source".into());
    row.state = SessionState::Parked;
    let id = row.id;
    kernel
        .deps
        .store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let key = Journal::new(&kernel.sessions.env, None)
        .binding(id)
        .await
        .unwrap()
        .unwrap()
        .key;
    (dir, kernel, row, key)
}

async fn checked_fork(
    env: &Env,
    source: SessionId,
    key: &NativeKey,
    late: bool,
) -> (SessionId, OperationId, Arc<()>) {
    let child = SessionId::new();
    let attempt = OperationId::new();
    let pin = env.acp_attempts.pin(attempt);
    let mut target = key.clone();
    target.native_id = "synthetic-child".into();
    let receipt = if late {
        vec![WriteCmd::ClaimLateAcpFork {
            child,
            source: key.clone(),
            attempt,
            target,
        }]
    } else {
        vec![
            WriteCmd::CheckAcpForkTarget {
                child,
                source: key.clone(),
                attempt,
                target: target.clone(),
            },
            env.store()
                .prepare_transcript_copy(source, child, None, None)
                .await
                .unwrap(),
            WriteCmd::RecordAcpForkCommit {
                child,
                source: key.clone(),
                attempt,
                target,
            },
        ]
    };
    let mut writes = vec![
        WriteCmd::ReserveFork {
            child,
            source,
            endpoint: env.load(source).await.unwrap().endpoint,
        },
        WriteCmd::ChangeAcpOperation {
            key: key.clone(),
            change: OperationChange::Begin {
                session: source,
                generation: None,
                attempt,
                kind: OperationKind::Fork,
                reply_deadline: None,
            },
        },
        WriteCmd::ReserveAcpForkOpen {
            child,
            source: key.clone(),
            attempt,
        },
        WriteCmd::RecordForkNative(
            child,
            NativeRef {
                id: Some("synthetic-child".into()),
                ..NativeRef::default()
            },
        ),
    ];
    writes.extend(receipt);
    env.store().write(WriteCmd::Batch(writes)).await.unwrap();
    (child, attempt, pin)
}

// The ferric build guard is not implemented on Windows.
#[cfg(unix)]
#[tokio::test]
async fn cold_close_and_checked_fork_use_guarded_launch_settings() {
    let driver = Arc::new(ForkCleanupDriver {
        guarded: true,
        ..Default::default()
    });
    let (dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let (child, _, pin) = checked_fork(env, row.id, &key, false).await;
    drop(pin);
    std::fs::remove_file(dir.path().join("ferric/bin/cargo")).unwrap();

    let record = OperationRecord {
        generation: uuid::Uuid::nil(),
        endpoint: None,
        operation: acp_lifecycle::Operation {
            session: row.id,
            attempt: OperationId::new(),
            kind: OperationKind::Close,
            state: OperationState::Failed {
                reason: "synthetic failure".into(),
                settled: true,
            },
            reply_deadline: None,
        },
    };
    let error = env
        .retry_cold_acp_close(row, key, record)
        .await
        .unwrap_err();
    assert!(error.message.contains("ferric setup"));

    let reservation = env
        .store()
        .read(move |conn| forks::reservation(conn, child))
        .await
        .unwrap()
        .unwrap();
    let error = env.discard_native_fork(&reservation).await.unwrap_err();
    assert!(error.message.contains("ferric setup"));
    assert_eq!(driver.closes.load(Ordering::Relaxed), 0);
    kernel.shutdown().await;
}

// The ferric build guard is not implemented on Windows.
#[cfg(unix)]
#[tokio::test]
async fn recovery_checks_the_endpoint_before_a_new_launch() {
    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
    };

    const SETTING: &str = "FERRIC_REAL_CARGO";
    const SAMPLE: &str = "fleet-recovery-fixture";
    const TEST: &str =
        "sessions::acp::recovery_tests::recovery_checks_the_endpoint_before_a_new_launch";
    if !std::env::var(SETTING).is_ok_and(|value| value == SAMPLE) {
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST])
            .env(SETTING, SAMPLE)
            .output()
            .await
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}"
        );
        return;
    }

    let driver = Arc::new(ForkCleanupDriver {
        guarded: true,
        ..Default::default()
    });
    let (_dir, kernel, mut row, key) = recovery_rig(Arc::clone(&driver)).await;
    let endpoint = fleet_core::EndpointId::new();
    kernel
        .deps
        .endpoints
        .put(EndpointProfile {
            id: endpoint,
            name: "fixture".into(),
            api: EndpointApi::Anthropic,
            base_url: "http://127.0.0.1:9".into(),
            auth: EndpointAuth::Bearer {
                secret: SecretRef(format!("env:{SETTING}").into()),
            },
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Gateway,
        })
        .await
        .unwrap();
    let env = &kernel.sessions.env;
    row.endpoint = Some(endpoint);
    env.store()
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let (child, _, pin) = checked_fork(env, row.id, &key, false).await;
    drop(pin);
    let reservation = env
        .store()
        .read(move |conn| forks::reservation(conn, child))
        .await
        .unwrap()
        .unwrap();

    let record = OperationRecord {
        generation: uuid::Uuid::nil(),
        endpoint: Some(endpoint),
        operation: acp_lifecycle::Operation {
            session: row.id,
            attempt: OperationId::new(),
            kind: OperationKind::Close,
            state: OperationState::Failed {
                reason: "synthetic failure".into(),
                settled: true,
            },
            reply_deadline: None,
        },
    };
    for result in [
        env.retry_cold_acp_close(row, key, record).await,
        env.discard_native_fork(&reservation).await,
    ] {
        let error = result.unwrap_err();
        assert_eq!(error.code, fleet_protocol::error::ErrorCode::InvalidRequest);
        assert!(error.message.contains("agent build variable"));
    }
    assert_eq!(driver.launches.load(Ordering::Relaxed), 0);
    assert_eq!(driver.closes.load(Ordering::Relaxed), 0);
    kernel.shutdown().await;
}

#[tokio::test]
async fn checked_fork_live_cleanup_failure_is_settled_by_the_sweep() {
    let driver = Arc::new(ForkCleanupDriver {
        setup_failures: AtomicUsize::new(1),
        ..Default::default()
    });
    let (_dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let store = &kernel.deps.store;
    let (child, _, pin) = checked_fork(env, row.id, &key, false).await;
    let receipt = store
        .read(move |conn| {
            assert!(forks::committed(conn, child)?);
            forks::reservation(conn, child)
        })
        .await
        .unwrap()
        .unwrap();
    assert!(env.discard_native_fork(&receipt).await.is_err());
    assert_eq!(driver.closes.load(Ordering::Relaxed), 0);
    drop(pin);
    for _ in 0..2 {
        env.sweep_abandoned_acp(&mut SweepCursor::default()).await;
    }
    assert_eq!(driver.closes.load(Ordering::Relaxed), 1);
    assert!(
        store
            .read(move |conn| Ok(forks::reservation(conn, child)?.is_none()
                && acp_lifecycle::operation(conn, &key)?.is_none()
                && fleet_store::sessions::get(conn, child)?.is_none()))
            .await
            .unwrap()
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn checked_fork_retry_first_sweep_failure_backs_off_then_settles() {
    let driver = Arc::new(ForkCleanupDriver {
        setup_failures: AtomicUsize::new(1),
        ..Default::default()
    });
    let (_dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let (child, attempt, pin) = checked_fork(env, row.id, &key, true).await;
    drop(pin);

    let now = Timestamp::now();
    env.sweep_checked_forks(&mut None, now).await.unwrap();
    assert_eq!(driver.attempts.load(Ordering::Relaxed), 1);
    assert_eq!(driver.closes.load(Ordering::Relaxed), 0);
    assert!(
        env.store()
            .read(move |conn| forks::acp_discard_active(conn, attempt))
            .await
            .unwrap()
    );
    env.sweep_checked_forks(&mut None, now).await.unwrap();
    assert_eq!(driver.attempts.load(Ordering::Relaxed), 1);

    env.sweep_checked_forks(&mut None, Timestamp(now.0 + 60_000))
        .await
        .unwrap();
    assert_eq!(driver.closes.load(Ordering::Relaxed), 1);
    assert!(
        env.store()
            .read(move |conn| Ok(forks::reservation(conn, child)?.is_none()
                && acp_lifecycle::operation(conn, &key)?.is_none()))
            .await
            .unwrap()
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn checked_fork_retry_sweep_budget_ends_in_terminal_unavailable() {
    let driver = Arc::new(ForkCleanupDriver {
        setup_failures: AtomicUsize::new(usize::MAX),
        ..Default::default()
    });
    let (_dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let (child, attempt, pin) = checked_fork(env, row.id, &key, false).await;
    drop(pin);

    let now = Timestamp::now().0;
    for sweep in 0..6 {
        env.sweep_checked_forks(&mut None, Timestamp(now + sweep * 60_000))
            .await
            .unwrap();
    }
    assert_eq!(driver.attempts.load(Ordering::Relaxed), 3);
    assert_eq!(driver.closes.load(Ordering::Relaxed), 0);
    env.store()
        .read(move |conn| {
            assert!(!forks::reserved(conn, child)?);
            assert_eq!(
                forks::reservation(conn, child)?.unwrap().acp_fork_attempt,
                Some(attempt)
            );
            let source = acp_lifecycle::operation(conn, &key)?.unwrap();
            assert_eq!(source.attempt, attempt);
            assert_eq!(
                source.state,
                OperationState::Failed {
                    reason: "ACP fork discard failed before dispatch".into(),
                    settled: false,
                }
            );
            Ok(())
        })
        .await
        .unwrap();
    kernel.shutdown().await;
}

#[tokio::test]
async fn checked_fork_retry_terminal_unavailable_is_person_only_and_settles() {
    use fleet_protocol::{request::RequestBody, response::ResponseBody};

    let driver = Arc::new(ForkCleanupDriver {
        setup_failures: AtomicUsize::new(3),
        ..Default::default()
    });
    let (_dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let (child, attempt, pin) = checked_fork(env, row.id, &key, false).await;
    drop(pin);

    let now = Timestamp::now().0;
    for sweep in 0..3 {
        env.sweep_checked_forks(&mut None, Timestamp(now + sweep * 60_000))
            .await
            .unwrap();
    }
    assert!(
        !env.store()
            .read(move |conn| forks::reserved(conn, child))
            .await
            .unwrap()
    );
    driver.setup_failures.store(0, Ordering::Relaxed);
    let retry = || RequestBody::AcpFences {
        after: None,
        retry: Some(attempt),
    };
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Unverified {
        conflicting_session_evidence: false,
    };
    assert_eq!(
        kernel.handle(&ctx, retry()).await.unwrap_err().code,
        ErrorCode::Unauthorized
    );
    assert_eq!(driver.closes.load(Ordering::Relaxed), 0);

    ctx.caller = crate::ctx::Caller::Person;
    assert!(matches!(
        kernel.handle(&ctx, retry()).await.unwrap(),
        ResponseBody::Ok
    ));
    env.sweep_checked_forks(&mut None, Timestamp(now + 240_000))
        .await
        .unwrap();
    assert_eq!(driver.closes.load(Ordering::Relaxed), 1);
    assert!(
        env.store()
            .read(move |conn| Ok(forks::reservation(conn, child)?.is_none()
                && acp_lifecycle::operation(conn, &key)?.is_none()))
            .await
            .unwrap()
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn checked_fork_close_with_unknown_outcome_is_never_resent() {
    let driver = Arc::new(ForkCleanupDriver {
        unknown: true,
        ..Default::default()
    });
    let (_dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let store = &kernel.deps.store;
    let (child, attempt, pin) = checked_fork(env, row.id, &key, true).await;
    let receipt = store
        .read(move |conn| forks::reservation(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert!(env.discard_native_fork(&receipt).await.is_err());
    assert_eq!(driver.closes.load(Ordering::Relaxed), 1);
    drop(pin);
    for _ in 0..3 {
        env.sweep_abandoned_acp(&mut SweepCursor::default()).await;
    }
    assert_eq!(driver.closes.load(Ordering::Relaxed), 1);
    let (evidence, source) = store
        .read(move |conn| {
            assert!(!forks::reserved(conn, child)?);
            assert!(fleet_store::sessions::get(conn, child)?.is_none());
            Ok((
                forks::reservation(conn, child)?.unwrap(),
                acp_lifecycle::operation(conn, &key)?.unwrap(),
            ))
        })
        .await
        .unwrap();
    assert_eq!(evidence.acp_fork_attempt, Some(attempt));
    assert_eq!(source.attempt, attempt);
    assert_eq!(
        source.state,
        OperationState::Failed {
            reason: "ACP fork discard failed: native outcome unknown".into(),
            settled: false,
        }
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn checked_fork_recovers_confirmed_close_when_its_settlement_write_fails() {
    let driver = Arc::new(ForkCleanupDriver::default());
    let (dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let store = &kernel.deps.store;
    let (child, _, pin) = checked_fork(env, row.id, &key, true).await;
    let db = rusqlite::Connection::open(crate::Paths::new(dir.path().join("home")).db).unwrap();
    db.execute_batch(
        "CREATE TRIGGER synthetic_settlement_failure BEFORE DELETE ON session_forks BEGIN
        SELECT RAISE(ABORT, 'synthetic settlement write refusal'); END;",
    )
    .unwrap();
    let receipt = store
        .read(move |conn| forks::reservation(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert!(env.discard_native_fork(&receipt).await.is_err());
    assert_eq!(driver.closes.load(Ordering::Relaxed), 1);
    db.execute_batch("DROP TRIGGER synthetic_settlement_failure;")
        .unwrap();
    drop(pin);
    for _ in 0..2 {
        env.sweep_abandoned_acp(&mut SweepCursor::default()).await;
    }
    assert_eq!(driver.closes.load(Ordering::Relaxed), 1);
    assert!(
        store
            .read(move |conn| Ok(forks::reservation(conn, child)?.is_none()
                && acp_lifecycle::operation(conn, &key)?.is_none()))
            .await
            .unwrap()
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn checked_fork_unsupported_discard_is_not_retried() {
    let driver = Arc::new(ForkCleanupDriver {
        unsupported: true,
        ..Default::default()
    });
    let (_dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let store = &kernel.deps.store;
    let (child, attempt, pin) = checked_fork(env, row.id, &key, true).await;
    drop(pin);
    for _ in 0..3 {
        env.sweep_abandoned_acp(&mut SweepCursor::default()).await;
    }
    assert_eq!(driver.attempts.load(Ordering::Relaxed), 1);
    assert_eq!(driver.closes.load(Ordering::Relaxed), 0);
    let fence = store
        .read(move |conn| {
            assert!(!forks::reserved(conn, child)?);
            assert!(forks::reservation(conn, child)?.is_some());
            Ok(acp_lifecycle::list_fences(conn, None, RECOVERY_PAGE)?
                .into_iter()
                .find(|fence| fence.attempt == attempt)
                .unwrap())
        })
        .await
        .unwrap();
    assert_eq!(
        fence.reason,
        "ACP fork discard failed: the agent cannot close the child"
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn checked_fork_unsupported_settlement_failure_retries_only_the_write() {
    let driver = Arc::new(ForkCleanupDriver {
        unsupported: true,
        ..Default::default()
    });
    let (dir, kernel, row, key) = recovery_rig(Arc::clone(&driver)).await;
    let env = &kernel.sessions.env;
    let (child, attempt, pin) = checked_fork(env, row.id, &key, true).await;
    let db = rusqlite::Connection::open(crate::Paths::new(dir.path().join("home")).db).unwrap();
    db.execute_batch(
        "CREATE TRIGGER synthetic_unsupported_write_failure
         BEFORE UPDATE OF acp_discard_failure ON session_forks
         WHEN NEW.acp_discard_failure = 'ACP fork discard failed: the agent cannot close the child'
         BEGIN SELECT RAISE(ABORT, 'synthetic Unsupported settlement refusal'); END;",
    )
    .unwrap();
    drop(pin);

    let mut cursor = SweepCursor::default();
    for _ in 0..4 {
        env.sweep_abandoned_acp(&mut cursor).await;
    }
    db.execute_batch("DROP TRIGGER synthetic_unsupported_write_failure;")
        .unwrap();
    for _ in 0..4 {
        env.sweep_abandoned_acp(&mut cursor).await;
    }

    assert_eq!(driver.attempts.load(Ordering::Relaxed), 1);
    assert_eq!(driver.closes.load(Ordering::Relaxed), 0);
    env.store()
        .read(move |conn| {
            assert!(!forks::reserved(conn, child)?);
            assert_eq!(
                forks::reservation(conn, child)?.unwrap().acp_fork_attempt,
                Some(attempt)
            );
            let source = acp_lifecycle::operation(conn, &key)?.unwrap();
            assert_eq!(source.attempt, attempt);
            assert_eq!(
                source.state,
                OperationState::Failed {
                    reason: "ACP fork discard failed: the agent cannot close the child".into(),
                    settled: false,
                }
            );
            Ok(())
        })
        .await
        .unwrap();
    kernel.shutdown().await;
}

#[tokio::test]
async fn person_acp_fence_routes_return_fixed_diagnostics() {
    use fleet_protocol::request::RequestBody;
    let (dir, kernel, row, key) = recovery_rig(Arc::new(ForkCleanupDriver::default())).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let db = rusqlite::Connection::open(crate::Paths::new(dir.path().join("home")).db).unwrap();
    db.execute_batch(
        "UPDATE sessions SET acp_binding_store = 'unresolved', data = json_set(data,
        '$.native.extra.acp_namespace', json_object('agent', 'synthetic', 'store', 'primary'));",
    )
    .unwrap();
    db.execute_batch("CREATE TRIGGER synthetic_repair_failure BEFORE UPDATE OF acp_binding_store ON sessions BEGIN
        SELECT RAISE(ABORT, 'synthetic repair diagnostic: /synthetic/private/store'); END;").unwrap();
    let id = row.id;
    let error = kernel
        .handle(&ctx, RequestBody::RepairAcpBinding { id })
        .await
        .unwrap_err();
    assert_eq!(
        error.message,
        "could not repair the ACP binding; check the ACP fences"
    );
    db.execute_batch(
        "DROP TRIGGER synthetic_repair_failure; UPDATE sessions SET acp_binding_store = 'primary';",
    )
    .unwrap();

    let journal = Journal::new(&kernel.sessions.env, None);
    let attempt = OperationId::new();
    let pin = journal.pin_attempt(attempt);
    journal
        .begin(&key, id, None, attempt, AcpWork::Close(Timestamp(i64::MAX)))
        .await
        .unwrap();
    kernel
        .deps
        .store
        .write(WriteCmd::DeleteSession(id))
        .await
        .unwrap();
    journal
        .change(
            &key,
            OperationChange::FinishOrphanClose {
                attempt,
                outcome: Err(OperationFailure {
                    reason: "synthetic failure".into(),
                    settled: true,
                }),
            },
        )
        .await
        .unwrap();
    drop(pin);
    let error = kernel
        .handle(
            &ctx,
            RequestBody::AcpFences {
                after: None,
                retry: Some(attempt),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.message,
        "could not retry the ACP close; check the ACP fence before retrying"
    );

    db.execute_batch("ALTER TABLE acp_abandoned_news RENAME TO synthetic_private_store;")
        .unwrap();
    let error = kernel
        .handle(
            &ctx,
            RequestBody::AcpFences {
                after: None,
                retry: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.message, "could not read ACP fences; retry");
    db.execute_batch("ALTER TABLE synthetic_private_store RENAME TO acp_abandoned_news;")
        .unwrap();
    kernel.shutdown().await;
}

#[tokio::test]
async fn run3_pruning_keeps_unsent_proof_for_a_queued_close_retry() {
    let dir = crate::test_tempdir::tempdir().unwrap();
    let kernel = crate::test_support::open(
        crate::Paths::new(dir.path().join("home")),
        crate::DaemonConfig::default(),
        crate::DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
        fleet_proc::Supervisor::new(),
    )
    .await
    .unwrap();
    let request = serde_json::from_value(serde_json::json!({
        "harness": HarnessRef::new(HarnessKind::Fake), "cwd": dir.path(), "no_endpoint": true,
    }))
    .unwrap();
    let mut row = kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    kernel.sessions.stop(row.id).await.unwrap();
    row.harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("synthetic".into()),
    };
    row.native.id = Some("synthetic-queued-close".into());
    row.state = SessionState::Parked;
    let id = row.id;
    let env = &kernel.sessions.env;
    let store = &kernel.deps.store;
    let journal = Journal::new(env, None);
    store.write(WriteCmd::UpsertSession(row)).await.unwrap();
    let key = journal.binding(id).await.unwrap().unwrap().key;
    let previous = OperationId::new();
    let pin = journal.pin_attempt(previous);
    journal
        .begin(
            &key,
            id,
            None,
            previous,
            AcpWork::Close(Timestamp(i64::MAX)),
        )
        .await
        .unwrap();
    store.write(WriteCmd::DeleteSession(id)).await.unwrap();
    journal
        .change(
            &key,
            OperationChange::FinishOrphanClose {
                attempt: previous,
                outcome: Err(failure(AcpFailure {
                    reason: format!("synthetic {id}.{}", "ab".repeat(32)),
                    settled: true,
                })),
            },
        )
        .await
        .unwrap();
    drop(pin);

    let (entered, writing) = tokio::sync::oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let (unblock, blocked) = std::sync::mpsc::channel();
    let blocked = Mutex::new(blocked);
    let writer_store = store.clone();
    let writer = tokio::spawn(async move {
        writer_store
            .write_if(WriteCmd::Batch(Vec::new()), move || {
                entered.lock().take().unwrap().send(()).unwrap();
                blocked.lock().recv_timeout(Duration::from_secs(20)).is_ok()
            })
            .await
    });
    writing.await.unwrap();
    let attempt = OperationId::new();
    {
        let _pin = journal.pin_attempt(attempt);
        let begin = journal.begin_retry(&key, previous, attempt, Timestamp(i64::MAX));
        tokio::pin!(begin);
        tokio::select! {
            biased;
            result = &mut begin => panic!("retry committed while writer blocked: {result:?}"),
            () = std::future::ready(()) => {}
        }
        assert!(
            store.stats().queue_depth >= 1,
            "the Begin must be queued before cancellation"
        );
        journal.remember_not_dispatched(&key, attempt);
    }

    tokio::time::pause();
    let prune = env.prune_acp_proof(&mut None).await;
    tokio::time::resume();
    let retained = matches!(env.acp_attempts.proof.lock().get(&attempt), Some((saved, NativeProof::Unsent)) if *saved == key);
    unblock.send(()).unwrap();
    writer.await.unwrap().unwrap();
    store.flush().await.unwrap();
    assert!(prune.is_err());
    assert!(
        retained,
        "a timed-out barrier is not proof that Begin was never queued"
    );
    env.sweep_native_attempts(&mut None).await.unwrap();
    let operation = store
        .read(move |conn| acp_lifecycle::operation(conn, &key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        operation.attempt, previous,
        "NotDispatched preserves the previous retry"
    );
    let reason = format!("synthetic {id}.[redacted]");
    let fences = env.acp_fences(None).await.unwrap().entries;
    assert_eq!(fences[0].reason, reason);
    let settled = true;
    assert_eq!(operation.state, OperationState::Failed { reason, settled });
    kernel.shutdown().await;
}

#[tokio::test]
async fn a_fork_that_was_not_sent_leaves_no_reservation() {
    use crate::sessions::fork::{ForkAttempt, ForkRequest};

    for case in ["no intent", "ingress", "sent"] {
        let (_dir, kernel, row, key) = recovery_rig(Arc::default()).await;
        let env = &kernel.sessions.env;
        let (source, child) = (row.id, SessionId::new());
        let reserve = WriteCmd::ReserveFork {
            child,
            source,
            endpoint: row.endpoint,
        };
        env.store().write(reserve).await.unwrap();
        let (unconfirmed, _reply) = tokio::sync::oneshot::channel();
        let now = Instant::now();
        let request = ForkRequest {
            source,
            source_native_id: row.native.id,
            admission_deadline: now,
            unconfirmed,
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        let fork = ForkAttempt::new(request, child, cancel, now, true);
        let link = Some(Arc::downgrade(&fork));
        let journal = Journal::opening(env, None, None, None, None, link);
        let started = Arc::clone(&fork);
        let open = async move {
            // The adapter reports its process before it records the intent.
            started.process_started();
            let attempt = OperationId::new();
            if case != "no intent" {
                let work = AcpWork::Fork;
                journal.begin(&key, source, None, attempt, work).await?;
            }
            if case == "ingress" {
                journal.not_dispatched(&key, attempt).await?;
            } else if case == "sent" {
                let failure = AcpFailure {
                    reason: "synthetic reply".into(),
                    settled: false,
                };
                journal.finish_open(&key, attempt, Err(failure)).await?;
            }
            Err(HarnessError::Timeout("ACP provisional ingress"))
        };
        let opening = async {
            let opened = fork.open_native(env, None, open).await;
            opened.map_err(ServiceError::from)
        };
        let error = fork.run(env, opening).await.err().unwrap();
        assert_eq!(error.code, ErrorCode::Timeout, "{case}: {error:?}");
        assert_eq!(error.message, "ACP provisional ingress");
        let left = env
            .store()
            .read(move |conn| forks::reservation(conn, child))
            .await
            .unwrap();
        assert_eq!(left.is_some(), case == "sent", "{case}: {left:?}");
        kernel.shutdown().await;
    }
}
