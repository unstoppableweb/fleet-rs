use ::fleet_test_tempdir as test_tempdir;
#[cfg(unix)]
#[expect(clippy::unwrap_used, clippy::expect_used, reason = "tests")]
mod unix;
#[cfg(windows)]
pub(crate) static FLEETD_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
#[cfg(windows)]
mod win_agents_job;
#[cfg(windows)]
mod win_job_fallback;
