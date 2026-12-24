//! Managed MCP servers: the catalog, selection and injection, OAuth sign-in,
//! refresh and the gateway auth route, as one integration binary (each test
//! binary links the whole daemon, so one per area keeps CI's disk use down).
//! The `live_oauth` tests are `#[ignore]`d and opt-in (`FLEET_LIVE_TESTS=1`).

#[cfg(unix)]
#[path = "../common/wait.rs"]
mod wait;

/// Wait for real I/O without letting a paused Tokio clock expire the wait.
#[cfg(unix)]
pub(crate) async fn until_real(what: &str, mut ready: impl AsyncFnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !ready().await {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out after 30 seconds waiting for {what}"
        );
        tokio::task::yield_now().await;
    }
}

/// One process-wide capture of every `tracing` event, at TRACE: the tests in
/// this binary share a process, and only one global subscriber can exist. The
/// no-secret checks read it.
#[cfg(unix)]
#[derive(Clone, Default)]
pub(crate) struct Logs(pub(crate) std::sync::Arc<parking_lot::Mutex<Vec<u8>>>);

#[cfg(unix)]
impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(unix)]
impl tracing_subscriber::fmt::MakeWriter<'_> for Logs {
    type Writer = Self;
    fn make_writer(&self) -> Self {
        self.clone()
    }
}

#[cfg(unix)]
#[expect(
    clippy::expect_used,
    reason = "tests: a second global subscriber is a broken setup"
)]
pub(crate) fn logs() -> &'static Logs {
    static LOGS: std::sync::OnceLock<Logs> = std::sync::OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = Logs::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_ansi(false)
                .with_writer(logs.clone())
                .finish(),
        )
        .expect("the only global subscriber in this test binary");
        logs
    })
}

// Uses Unix permission test helpers.
#[cfg(unix)]
mod auth;
// Uses Unix permission test helpers.
#[cfg(unix)]
mod claude_managed;
mod live_oauth;
// Uses Unix plugin link-farm test setup.
#[cfg(unix)]
mod migrations;
// Uses Unix permission and symlink test helpers.
#[cfg(unix)]
mod oauth_injection;
// Uses Unix path test setup for repositories.
#[cfg(unix)]
mod selection;
// Uses Unix permission test helpers.
#[cfg(unix)]
mod selection_service;
// Uses Unix permission test helpers.
#[cfg(unix)]
mod servers;

use ::tempfile as test_tempdir;
