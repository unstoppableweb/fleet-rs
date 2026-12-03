//! Wait for the evidence an assertion needs, under one deadline (including I/O).
#![allow(dead_code, reason = "test binaries use different waits")]

use std::time::Duration;

pub(super) async fn wait_for<T>(what: &str, check: impl AsyncFnMut() -> Option<T>) -> T {
    wait_for_within(what, Duration::from_secs(30), check).await
}

pub(super) async fn wait_for_within<T>(
    what: &str,
    limit: Duration,
    mut check: impl AsyncFnMut() -> Option<T>,
) -> T {
    tokio::time::timeout(limit, async {
        loop {
            if let Some(value) = check().await {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out after {limit:?} waiting for {what}"))
}

/// A committed turn row covers the item writes queued before it. Poll this
/// turn's row, rather than an Idle state that may predate the turn or commit.
pub(super) async fn turn_ended(
    kernel: &fleet_daemon::Kernel,
    session: fleet_core::SessionId,
    turn: fleet_core::TurnId,
) {
    wait_for("turn persisted as ended", || async {
        kernel
            .deps
            .store
            .read(move |conn| fleet_store::turns::get(conn, session, turn))
            .await
            .unwrap_or_else(|e| panic!("read turn: {e}"))
            .and_then(|record| record.ended_at)
            .map(|_| ())
    })
    .await;
}
