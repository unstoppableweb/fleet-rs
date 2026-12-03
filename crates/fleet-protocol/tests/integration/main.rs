//! Protocol contracts share one harness; each extra target links the graph again.

#[expect(
    clippy::unwrap_used,
    reason = "protocol fixtures assert valid test data"
)]
#[path = "../common/mod.rs"]
mod common;
mod framing;
mod session_rows_topic;
mod wire;
