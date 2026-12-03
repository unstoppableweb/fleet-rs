//! The Remote Control host's contracts as one binary: pairing by code, the
//! kind policy, admission and session ends (AGENTS.md, "Test policy").

#[expect(
    clippy::expect_used,
    reason = "the fake HostEnv and the relay helpers fail loudly in tests"
)]
mod host;
