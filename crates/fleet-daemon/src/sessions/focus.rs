//! Focus Mode: the note fleet adds at the end of an input while the session
//! is in Focus Mode (`fleet_core::handoff::without_focus_note` takes it off).

use fleet_core::model::{HarnessKind, Session};

use crate::ServiceError;

/// The tool the agent uses for what the person must see in Focus Mode.
pub const TOOL: &str = "fleet_send_focused_response";

pub use fleet_core::handoff::FOCUS_NOTE as NOTE;

pub(crate) fn unavailable(
    row: &Session,
    delegation: bool,
    has_tool: impl FnOnce() -> bool,
) -> Option<&'static str> {
    if !delegation {
        return Some(
            "Focus Mode is not available: fleet tools are off on this daemon \
             ([daemon] delegation = false)",
        );
    }
    if old_codex_thread(row) {
        return Some(
            "Focus Mode is not available: this Codex thread started before focused \
             responses existed; start a new session to use Focus Mode",
        );
    }
    (!has_tool()).then_some(
        "Focus Mode is not available: this session's agent gets no fleet \
         tools, so it cannot send focused responses",
    )
}

pub(crate) fn unsupported(reason: &str) -> ServiceError {
    ServiceError::unsupported(reason)
        .with_unsupported_feature(fleet_protocol::handshake::feature::SESSION_FOCUS)
}

/// A started Codex thread that recorded no dynamic fleet tools at its start
/// (it started without them, or before fleet recorded them): it reaches the
/// fleet tools only through the HTTP route.
pub(crate) fn codex_route_only(row: &Session) -> bool {
    row.harness.kind == HarnessKind::Codex
        && row.native.id.is_some()
        && row
            .native
            .extra
            .get("dynamic_tools")
            .and_then(serde_json::Value::as_array)
            .is_none_or(Vec::is_empty)
}

/// A Codex thread that recorded its dynamic fleet tools when it started, and
/// whose set lacks [`TOOL`]: it started before focused responses existed.
/// Its tools are fixed at its start, and such a thread gets no HTTP route.
pub(crate) fn old_codex_thread(row: &Session) -> bool {
    row.harness.kind == HarnessKind::Codex
        && row
            .native
            .extra
            .get("dynamic_tools")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|names| !names.iter().any(|name| name.as_str() == Some(TOOL)))
}
