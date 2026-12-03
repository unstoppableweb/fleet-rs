//! Authentication in the selected session's info drawer. Catalog reads happen
//! on opening or a catalog event, never while rendering the conversation.

use fleet_core::endpoint::EndpointApi;
use fleet_core::model::{HarnessKind, SessionState};
use fleet_core::{EndpointId, SessionId};
use fleet_protocol::EndpointInfo;
use gpui::Context;

use super::AppState;
use crate::bridge::{Command, ConnState};
use crate::model::SessionRow;

/// Account-proxy routes that the session's harness can actually use. Generic
/// profiles remain visible as current routing, but are not offered as proxies.
pub(crate) fn proxy_compatible(row: &SessionRow, info: &EndpointInfo) -> bool {
    info.connection.is_some()
        && !info.shadowed
        && matches!(
            (row.harness.kind, info.profile.api),
            (HarnessKind::Claude, EndpointApi::Anthropic)
                | (HarnessKind::Codex, EndpointApi::OpenAiResponses)
        )
}

impl AppState {
    /// Tracks the info drawer and reads its shared catalog once on opening.
    pub fn session_details_open(
        &mut self,
        session: SessionId,
        open: bool,
        cx: &mut Context<'_, Self>,
    ) {
        self.session_details = open.then_some(session);
        if open {
            self.list_endpoints(cx);
        }
    }

    /// Why changing authentication cannot safely release this conversation.
    /// The daemon checks again, including races and harness capabilities.
    #[must_use]
    pub fn session_auth_disabled_reason(&self, id: SessionId) -> Option<&'static str> {
        let ConnState::Connected(daemon) = &self.conn else {
            return Some("Reconnect to fleetd to change authentication.");
        };
        if !daemon.session_endpoint {
            return Some("Restart fleetd to enable authentication switching.");
        }
        if self.session_endpoint_pending.is_some() {
            return Some("Changing authentication...");
        }
        let Some(row) = self.model.session(id) else {
            return Some("This session is no longer available.");
        };
        if !matches!(row.harness.kind, HarnessKind::Claude | HarnessKind::Codex) {
            return Some("This harness does not support authentication switching.");
        }
        if self
            .harnesses
            .entry(&row.harness)
            .is_some_and(|entry| !entry.caps.resume || !entry.caps.endpoint_routing)
        {
            return Some("This harness cannot resume with different authentication.");
        }
        if !row.background.is_empty() {
            return Some("Wait for background work to finish before changing authentication.");
        }
        if row.awaits_plan
            || self
                .session
                .as_ref()
                .is_some_and(|slot| slot.id() == id && !slot.approvals().is_empty())
        {
            return Some("Answer the pending request before changing authentication.");
        }
        match row.state {
            SessionState::Idle | SessionState::Parked | SessionState::Stopped
                if !row.has_native =>
            {
                Some("This conversation has no saved resume reference yet.")
            }
            SessionState::Idle | SessionState::Parked | SessionState::Stopped => None,
            _ => Some("Wait for the turn to finish before changing authentication."),
        }
    }

    /// Starts one explicit route change. `None` means native sign-in even if
    /// this harness normally defaults to an account proxy for new sessions.
    pub fn switch_session_auth(
        &mut self,
        id: SessionId,
        endpoint: Option<EndpointId>,
        cx: &mut Context<'_, Self>,
    ) {
        if self.session_auth_disabled_reason(id).is_some() {
            return;
        }
        let Some(row) = self.model.session(id) else {
            return;
        };
        if row.endpoint == endpoint {
            return;
        }
        if let Some(endpoint) = endpoint
            && !self
                .settings
                .endpoints
                .get(endpoint)
                .is_some_and(|info| proxy_compatible(row, info))
        {
            return;
        }
        self.action_error = None;
        self.session_endpoint_pending = Some(id);
        self.send_command(
            Command::UpdateSessionEndpoint {
                session: id,
                endpoint,
            },
            cx,
        );
        cx.notify();
    }
}
