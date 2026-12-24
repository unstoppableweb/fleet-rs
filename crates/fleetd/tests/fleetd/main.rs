use ::fleet_test_tempdir as test_tempdir;
#[cfg(unix)]
#[expect(clippy::unwrap_used, clippy::expect_used, reason = "tests")]
mod unix;
#[cfg(windows)]
mod win_agents_job;
