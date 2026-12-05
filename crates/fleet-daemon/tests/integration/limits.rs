//! Agent limits (ARCHITECTURE section 9, "Limits"): `get_limits` reports
//! every limit with its value, origin and bounds; a value stored through
//! `set_limits` wins over `config.toml`, survives a restart and is forgotten
//! by a reset; a value outside its bounds is refused with the bounds named
//! and changes nothing; the session caps apply at the next start and say
//! so; an agent may tighten a limit but only the person may loosen one. How a live change reaches delegation is in `broker.rs`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::limits::{LimitApplies, LimitKey, LimitUnit};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::{Caller, Evidence, RequestCtx, SessionCaller};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::FakeDriver;
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::RequestBody;
use fleet_protocol::response::ResponseBody;
use fleet_protocol::{LimitChange, LimitInfo, LimitOrigin, LimitsInfo};
use tempfile::TempDir;

struct Rig {
    kernel: Arc<Kernel>,
    home: PathBuf,
    _tmp: TempDir,
}

async fn open(home: PathBuf, limits: Limits) -> Arc<Kernel> {
    let config = DaemonConfig {
        limits: limits.into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    Kernel::open(
        Paths::new(home),
        config,
        DriverRegistry::new().with(Arc::new(FakeDriver::default())),
        Supervisor::new(),
    )
    .await
    .expect("kernel opens")
}

async fn rig(limits: Limits) -> Rig {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().canonicalize().unwrap().join("fleet");
    let kernel = open(home.clone(), limits).await;
    Rig {
        kernel,
        home,
        _tmp: tmp,
    }
}

fn change(key: &str, value: Option<u64>) -> LimitChange {
    LimitChange {
        key: key.into(),
        value,
    }
}

impl Rig {
    async fn get(&self) -> LimitsInfo {
        match self
            .kernel
            .handle(&RequestCtx::internal(), RequestBody::GetLimits)
            .await
            .unwrap()
        {
            ResponseBody::Limits(info) => info,
            other => panic!("unexpected answer {other:?}"),
        }
    }

    async fn set(&self, changes: Vec<LimitChange>) -> Result<LimitsInfo, (ErrorCode, String)> {
        self.set_as(Caller::Internal, changes).await
    }

    async fn set_as(
        &self,
        caller: Caller,
        changes: Vec<LimitChange>,
    ) -> Result<LimitsInfo, (ErrorCode, String)> {
        let mut ctx = RequestCtx::internal();
        ctx.caller = caller;
        match self
            .kernel
            .handle(&ctx, RequestBody::SetLimits { changes })
            .await
        {
            Ok(ResponseBody::Limits(info)) => Ok(info),
            Ok(other) => panic!("unexpected answer {other:?}"),
            Err(e) => Err((e.code, e.message)),
        }
    }

    async fn entry(&self, key: LimitKey) -> LimitInfo {
        self.get().await.get(key).cloned().expect("reported")
    }

    async fn restart(&mut self, limits: Limits) {
        self.kernel.shutdown().await;
        self.kernel = open(self.home.clone(), limits).await;
    }
}

#[tokio::test]
async fn every_limit_is_reported_with_its_default_and_bounds() {
    let rig = rig(Limits::default()).await;
    let info = rig.get().await;
    let keys: Vec<&str> = info.limits.iter().map(|l| l.key.as_str()).collect();
    let all: Vec<&str> = LimitKey::ALL.iter().map(|k| k.as_str()).collect();
    assert_eq!(keys, all, "every limit, in order");
    for entry in &info.limits {
        let key = entry.known_key().unwrap();
        let spec = key.spec();
        assert_eq!(
            (entry.value, entry.default, entry.min, entry.max),
            (spec.default, spec.default, spec.min, spec.max),
            "{key}"
        );
        assert_eq!(entry.origin, LimitOrigin::Default, "{key}");
        assert_eq!((entry.config, entry.running), (None, None), "{key}");
    }
    // The default tree concurrency is 64 (of at most 1024), applied live.
    let tree = rig.entry(LimitKey::MaxTreeConcurrency).await;
    assert_eq!((tree.value, tree.min, tree.max), (64, 1, 1024));
    assert_eq!(
        (tree.unit, tree.applies),
        (LimitUnit::Count, LimitApplies::Live)
    );
    assert_eq!(rig.kernel.deps.limits.current().max_tree_concurrency, 64);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_stored_value_wins_over_config_survives_a_restart_and_resets_to_config() {
    let config = Limits {
        max_tree_concurrency: 8,
        notice_quiet: Duration::from_millis(100),
        ..Limits::default()
    };
    let mut rig = rig(config).await;
    let tree = rig.entry(LimitKey::MaxTreeConcurrency).await;
    assert_eq!(
        (tree.value, tree.origin, tree.config),
        (8, LimitOrigin::Config, Some(8))
    );

    let info = rig
        .set(vec![
            change("max_tree_concurrency", Some(128)),
            change("max-prompt-bytes", Some(256 * 1024)),
        ])
        .await
        .unwrap();
    let tree = info.get(LimitKey::MaxTreeConcurrency).unwrap();
    assert_eq!(
        (tree.value, tree.origin, tree.config),
        (128, LimitOrigin::Stored, Some(8))
    );
    let current = rig.kernel.deps.limits.current();
    assert_eq!(
        (current.max_tree_concurrency, current.max_prompt_bytes),
        (128, 256 * 1024),
        "in force at once"
    );

    // fleetd restarted with the same config.toml: the values are still there.
    rig.restart(config).await;
    let tree = rig.entry(LimitKey::MaxTreeConcurrency).await;
    assert_eq!((tree.value, tree.origin), (128, LimitOrigin::Stored));
    assert_eq!(rig.entry(LimitKey::MaxPromptBytes).await.value, 256 * 1024);
    assert_eq!(rig.kernel.deps.limits.current().max_tree_concurrency, 128);

    // A reset forgets the stored value, for good: config.toml applies.
    let info = rig
        .set(vec![change("max_tree_concurrency", None)])
        .await
        .unwrap();
    let tree = info.get(LimitKey::MaxTreeConcurrency).unwrap();
    assert_eq!((tree.value, tree.origin), (8, LimitOrigin::Config));
    assert_eq!(rig.kernel.deps.limits.current().max_tree_concurrency, 8);
    rig.restart(config).await;
    assert_eq!(
        rig.entry(LimitKey::MaxTreeConcurrency).await.origin,
        LimitOrigin::Config
    );
    // The other stored value is untouched by that reset.
    assert_eq!(
        rig.entry(LimitKey::MaxPromptBytes).await.origin,
        LimitOrigin::Stored
    );

    // Without the key in config.toml, a reset goes back to the default.
    rig.restart(Limits::default()).await;
    rig.set(vec![change("max_prompt_bytes", None)])
        .await
        .unwrap();
    let prompt = rig.entry(LimitKey::MaxPromptBytes).await;
    assert_eq!(
        (prompt.value, prompt.origin, prompt.config),
        (64 * 1024, LimitOrigin::Default, None)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn out_of_range_unknown_and_repeated_changes_are_refused_and_change_nothing() {
    let rig = rig(Limits::default()).await;
    let before = rig.get().await;
    for (changes, want) in [
        (
            vec![change("max_tree_concurrency", Some(1025))],
            "max_tree_concurrency must be between 1 and 1024 (got 1025)",
        ),
        (
            vec![change("max_delegation_depth", Some(33))],
            "max_delegation_depth must be between 0 and 32 (got 33)",
        ),
        (
            vec![change("max_queued_bytes", Some(1))],
            "max_queued_bytes must be between 1 MiB and 1 GiB (got 1 bytes)",
        ),
        // All or nothing: a good change beside a bad one is not applied.
        (
            vec![
                change("max_tree_concurrency", Some(100)),
                change("max_gpu_hours", Some(1)),
            ],
            "unknown limit `max_gpu_hours`",
        ),
        (
            vec![
                change("notice_cap", Some(100)),
                change("notice_cap", Some(200)),
            ],
            "notice_cap is named twice",
        ),
        (Vec::new(), "no limit to change"),
    ] {
        let (code, message) = rig.set(changes).await.unwrap_err();
        assert_eq!(code, ErrorCode::InvalidRequest);
        assert_eq!(message, want);
    }
    assert_eq!(rig.get().await, before, "nothing changed");
    // The bounds themselves are accepted.
    rig.set(vec![
        change("max_tree_concurrency", Some(1024)),
        change("max_delegation_depth", Some(0)),
    ])
    .await
    .unwrap();
    let current = rig.kernel.deps.limits.current();
    assert_eq!(
        (current.max_tree_concurrency, current.max_delegation_depth),
        (1024, 0)
    );
    rig.kernel.shutdown().await;
}

// A security contract (ARCHITECTURE section 4, "Callers"): an agent must
// never widen its own limits. It may tighten any of them; loosening one (a
// higher cap, a shorter message interval, or forgetting a stored value when
// what then applies is looser) is the person's, refused whole when any change
// in the request would loosen. The person may do both.
#[tokio::test]
async fn an_agent_may_tighten_limits_but_only_the_person_may_loosen_them() {
    let rig = rig(Limits::default()).await;
    let agent = || {
        Caller::Session(SessionCaller {
            session: Some(fleet_core::SessionId::new()),
            harness: Some(fleet_daemon::ctx::ProcessIdentity {
                pid: 4242,
                start_time: 0,
            }),
            evidence: Evidence::Tree,
        })
    };
    let refused = |result: Result<LimitsInfo, (ErrorCode, String)>, what: &str| {
        let (code, message) = result.expect_err(what);
        assert_eq!(code, ErrorCode::Unauthorized, "{what}: {message}");
        assert!(
            message.contains("only the person can loosen") && message.contains("Ask the person"),
            "{what}: {message}"
        );
        message
    };

    // Tightening: lower caps, a longer message interval.
    rig.set_as(agent(), vec![change("max_live_sessions", Some(100))])
        .await
        .expect("an agent lowers a cap");
    rig.set_as(agent(), vec![change("send_message_interval", Some(5000))])
        .await
        .expect("an agent lengthens the message interval");
    // A limit that applies at the next start is judged by what it will be
    // then, not by the value the running daemon booted with.
    rig.set_as(agent(), vec![change("max_starting", Some(8))])
        .await
        .expect("an agent lowers a cap that applies at the next start");
    assert_eq!(rig.entry(LimitKey::MaxLiveSessions).await.value, 100);

    // Loosening, every way, by an agent or a caller fleetd cannot verify.
    for caller in [
        agent(),
        Caller::Unverified {
            conflicting_session_evidence: false,
        },
    ] {
        let message = refused(
            rig.set_as(caller.clone(), vec![change("max_live_sessions", Some(200))])
                .await,
            "raising a cap",
        );
        assert!(
            message.contains("max_live_sessions (100 to 200)"),
            "{message}"
        );
        refused(
            rig.set_as(caller.clone(), vec![change("max_live_sessions", None)])
                .await,
            "forgetting a lowered value (the default, 256, is looser)",
        );
        refused(
            rig.set_as(
                caller.clone(),
                vec![change("send_message_interval", Some(1000))],
            )
            .await,
            "shortening the message interval",
        );
        refused(
            rig.set_as(caller.clone(), vec![change("max_starting", Some(1024))])
                .await,
            "raising a cap that applies at the next start",
        );
        refused(
            rig.set_as(caller.clone(), vec![change("max_starting", None)])
                .await,
            "forgetting a lowered next-start cap (the default, 16, is looser)",
        );
        refused(
            rig.set_as(
                caller,
                vec![
                    change("max_tree_concurrency", Some(8)),
                    change("max_delegation_depth", Some(20)),
                ],
            )
            .await,
            "a request that tightens one limit and loosens another",
        );
    }
    // Nothing a refused request named changed.
    assert_eq!(rig.entry(LimitKey::MaxLiveSessions).await.value, 100);
    assert_eq!(rig.entry(LimitKey::SendMessageInterval).await.value, 5000);
    assert_eq!(rig.entry(LimitKey::MaxTreeConcurrency).await.value, 64);
    assert_eq!(rig.entry(LimitKey::MaxDelegationDepth).await.value, 10);
    assert_eq!(rig.entry(LimitKey::MaxStarting).await.value, 8);

    // Notice batching only delays notices: either direction is open.
    rig.set_as(agent(), vec![change("notice_quiet", Some(10_000))])
        .await
        .expect("an agent changes notice batching");

    // The person loosens and tightens alike.
    rig.set_as(Caller::Person, vec![change("max_live_sessions", Some(300))])
        .await
        .expect("the person raises a cap");
    rig.set_as(
        Caller::Person,
        vec![
            change("send_message_interval", None),
            change("max_live_sessions", None),
        ],
    )
    .await
    .expect("the person forgets stored values");
    assert_eq!(rig.entry(LimitKey::MaxLiveSessions).await.value, 256);
    assert_eq!(rig.entry(LimitKey::SendMessageInterval).await.value, 3000);
}

#[tokio::test]
async fn no_combination_of_limits_is_refused() {
    // A tree concurrency at or above the live-session budget is the
    // person's call (one tree can then use every live session); only single
    // values are checked.
    let rig = rig(Limits::default()).await;
    let info = rig
        .set(vec![
            change("max_tree_concurrency", Some(1024)),
            change("max_live_sessions", Some(1)),
            change("max_starting", Some(1024)),
            change("notice_quiet", Some(60_000)),
            change("notice_cap", Some(0)),
        ])
        .await
        .unwrap();
    assert_eq!(info.get(LimitKey::MaxTreeConcurrency).unwrap().value, 1024);
    assert_eq!(
        rig.kernel.deps.limits.current().tree_concurrency_cap(),
        1024
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn the_starting_cap_applies_at_the_next_start_and_the_live_cap_at_once() {
    let mut rig = rig(Limits::default()).await;
    let info = rig
        .set(vec![
            change("max_live_sessions", Some(512)),
            change("max_starting", Some(32)),
        ])
        .await
        .unwrap();
    // The live-session cap resizes the pool at once: nothing is pending.
    let live = info.get(LimitKey::MaxLiveSessions).unwrap();
    assert_eq!(live.applies, LimitApplies::Live);
    assert_eq!(
        (live.value, live.origin, live.running, live.in_force()),
        (512, LimitOrigin::Stored, None, 512)
    );
    let starting = info.get(LimitKey::MaxStarting).unwrap();
    assert_eq!(starting.applies, LimitApplies::Restart);
    assert_eq!(
        (starting.value, starting.running, starting.in_force()),
        (32, Some(16), 16)
    );
    let current = rig.kernel.deps.limits.current();
    assert_eq!(
        (current.max_live_sessions, current.max_starting),
        (512, 16),
        "the running daemon keeps its starting semaphore"
    );

    // After a restart both are in force, and nothing is pending.
    rig.restart(Limits::default()).await;
    let starting = rig.entry(LimitKey::MaxStarting).await;
    assert_eq!((starting.value, starting.running), (32, None));
    let current = rig.kernel.deps.limits.current();
    assert_eq!((current.max_live_sessions, current.max_starting), (512, 32));

    // Going back to what runs clears the pending note at once.
    rig.set(vec![change("max_starting", Some(32))])
        .await
        .unwrap();
    let info = rig.set(vec![change("max_starting", None)]).await.unwrap();
    let starting = info.get(LimitKey::MaxStarting).unwrap();
    assert_eq!(
        (starting.value, starting.origin, starting.running),
        (16, LimitOrigin::Default, Some(32))
    );
    rig.kernel.shutdown().await;
}
