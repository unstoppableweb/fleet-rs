//! Fleet's send records (`turn_inputs`), as the per-path tests read them: a
//! record is written after the harness accepted an input, so a test waits
//! for the records it expects.

#![expect(
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use std::time::{Duration, Instant};

use fleet_core::SessionId;
use fleet_core::handoff::{InputOrigin, SentInput};
use fleet_store::Store;
use fleet_store::items::{Pos, Row, WalkLimits};

const WAIT: Duration = Duration::from_secs(20);

/// Reads the session's committed send records once, oldest first.
pub(crate) async fn read_sent(store: &Store, session: SessionId) -> Vec<SentInput> {
    store
        .read(move |conn| {
            let mut out = Vec::new();
            let unlimited = WalkLimits {
                budget: u64::MAX,
                max_stored: u64::MAX,
                max_decoded: u64::MAX,
                max_rows: u64::MAX,
            };
            fleet_store::items::walk(conn, session, (0, Pos::END), false, unlimited, |_, row| {
                if let Row::Input {
                    input: Some(input), ..
                } = row
                {
                    out.push(input);
                }
                true
            })?;
            Ok(out)
        })
        .await
        .expect("read send records")
}

/// The session's send records, oldest first, once `done` holds for them.
pub(crate) async fn wait_sent(
    store: &Store,
    session: SessionId,
    done: impl Fn(&[SentInput]) -> bool,
) -> Vec<SentInput> {
    let start = Instant::now();
    loop {
        let sent = read_sent(store, session).await;
        if done(&sent) {
            return sent;
        }
        assert!(start.elapsed() < WAIT, "send records: {sent:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Each block of `sent` as its origin and kept text.
pub(crate) fn parts(sent: &[SentInput]) -> Vec<(InputOrigin, Option<&str>)> {
    sent.iter()
        .flat_map(|s| s.parts.iter())
        .map(|p| (p.origin, p.text.as_deref()))
        .collect()
}

/// Whether a block of `sent` came from `origin`.
// Used only by Unix-only integration test modules.
#[cfg(unix)]
pub(crate) fn has(sent: &[SentInput], origin: InputOrigin) -> bool {
    sent.iter()
        .flat_map(|s| s.parts.iter())
        .any(|p| p.origin == origin)
}
