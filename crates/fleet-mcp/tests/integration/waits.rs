//! Many tools waiting at once: each holds a daemon subscription, and the
//! daemon caps subscriptions per connection. The server spreads waits over a
//! small pool of connections, the daemon allows MCP bridges more
//! subscriptions per connection, and waits beyond the pool's capacity queue
//! instead of failing.

#![expect(
    clippy::unwrap_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use crate::common;

use common::{Env, Mcp, temp_repo};
use fleet_mcp::PoolOptions;
use futures::future::join_all;
use serde_json::json;

/// Starts one slow turn and waits for it from `waiters` concurrent tools.
async fn concurrent_waits(pool: PoolOptions, waiters: usize) {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options().pool(pool)).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "agent": "fake:chunks=4,interval_ms=500",
                "worktree": worktree,
                "title": "t",
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap().to_owned();
    mcp.call(
        "fleet_session_send",
        json!({ "session": session, "text": "go" }),
    )
    .await
    .ok();

    let outs = join_all((0..waiters).map(|_| {
        mcp.call(
            "fleet_session_wait",
            json!({ "session": session, "timeout_s": 60 }),
        )
    }))
    .await;
    let failures: Vec<&str> = outs
        .iter()
        .filter(|o| o.is_error)
        .map(|o| o.text.as_str())
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {waiters} waits failed, e.g. {:?}",
        failures.len(),
        failures.first()
    );
    // Whether a wait saw the turn end or arrived after it, none lost it.
    for out in &outs {
        let status = out.json()["status"].as_str().unwrap().to_owned();
        assert!(matches!(status.as_str(), "completed" | "idle"), "{status}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_concurrent_waits_are_spread_over_the_pool() {
    concurrent_waits(PoolOptions::default(), 100).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_waits_fit_on_one_connection_under_the_mcp_subscription_cap() {
    // The daemon's plain cap is 64; MCP bridges get more.
    concurrent_waits(
        PoolOptions {
            connections: 1,
            waits_per_connection: 200,
        },
        100,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waits_beyond_the_pool_queue_instead_of_failing() {
    concurrent_waits(
        PoolOptions {
            connections: 1,
            waits_per_connection: 5,
        },
        30,
    )
    .await;
}
