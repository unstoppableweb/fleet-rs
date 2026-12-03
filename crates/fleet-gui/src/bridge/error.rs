//! How a failed daemon request reads in the UI.
//!
//! The one place a [`ClientError`] becomes words for a notice. A method the
//! daemon does not advertise (the client refuses it locally, nothing is sent)
//! means the running fleetd is older than this app, whichever feature asked;
//! it is said once, here, and the UI is told so it can offer **Restart
//! daemon** next to it ([`Update::DaemonOutdated`]).

use fleet_client::ClientError;

use super::{Mailbox, Update};

/// What the UI says when the daemon cannot do what the app asked.
pub(super) const OUTDATED: &str = "The running fleetd is older than this app and cannot do that. Use Restart daemon to update it.";

/// The text for `error`. A manifest-gated method also tells the UI the daemon
/// is outdated, so the notice that offers the restart shows even when the
/// build ids could not say so.
pub(super) fn explain(error: &ClientError, mailbox: &Mailbox) -> String {
    match error {
        ClientError::Unsupported { .. } => {
            mailbox.push(Update::DaemonOutdated);
            OUTDATED.to_owned()
        }
        // A force to a daemon that cannot limit it to the named tasks: its
        // own words (nothing was sent), and the restart is offered.
        ClientError::NamedForceUnsupported => {
            mailbox.push(Update::DaemonOutdated);
            error.to_string()
        }
        other => other.to_string(),
    }
}

/// The daemon deliberately keeps Conflict as its admission backstop. Match
/// this one reason at the client boundary; the UI receives a typed condition.
pub(super) fn is_worktree_not_ready(error: &ClientError, worktree: fleet_core::WorktreeId) -> bool {
    matches!(error, ClientError::Daemon(error)
        if error.code == fleet_protocol::ErrorCode::Conflict
            && error.message == format!("worktree {worktree} is not ready"))
}

/// Draining/busy is not mirrored: a removal refusal can accompany a Ready row.
pub(super) fn is_worktree_being_removed(
    error: &ClientError,
    worktree: fleet_core::WorktreeId,
) -> bool {
    matches!(error, ClientError::Daemon(error)
        if error.code == fleet_protocol::ErrorCode::Conflict
            && error.message == format!("worktree {worktree} is being removed"))
}

#[cfg(test)]
mod tests {
    use fleet_protocol::ProtoError;

    use super::*;
    use crate::bridge::Mailbox;

    #[test]
    fn a_removing_refusal_is_not_a_resolved_readiness_race() {
        let worktree = fleet_core::WorktreeId::new();
        let error = ClientError::Daemon(ProtoError::conflict(format!(
            "worktree {worktree} is being removed"
        )));
        assert!(!is_worktree_not_ready(&error, worktree));
        assert!(is_worktree_being_removed(&error, worktree));
        assert!(!is_worktree_being_removed(
            &error,
            fleet_core::WorktreeId::new()
        ));
    }

    #[test]
    fn session_admission_conflicts_are_conditions_not_protocol_copy() {
        let worktree = fleet_core::WorktreeId::new();
        let error = ClientError::Daemon(ProtoError::conflict(format!(
            "worktree {worktree} is not ready"
        )));
        assert!(is_worktree_not_ready(&error, worktree));
        assert!(!is_worktree_being_removed(&error, worktree));
        assert!(!is_worktree_not_ready(
            &error,
            fleet_core::WorktreeId::new()
        ));
        assert!(!is_worktree_not_ready(
            &ClientError::Daemon(ProtoError::invalid_request("not ready")),
            worktree
        ));
    }

    #[test]
    fn a_method_the_daemon_lacks_is_the_daemons_age_not_a_method_name() {
        let mailbox = Mailbox::new(8);
        let error = ClientError::Unsupported {
            method: "detect_imports",
        };
        let text = explain(&error, &mailbox);
        assert!(text.contains("older than this app"), "{text}");
        assert!(text.contains("Restart daemon"), "{text}");
        assert!(!text.contains("detect_imports"), "{text}");
        let mut taken = Vec::new();
        mailbox.take(&mut taken);
        assert!(matches!(taken.as_slice(), [Update::DaemonOutdated]));
    }

    /// A force refused because the daemon cannot limit it to the named
    /// tasks says so in the client's words and offers the restart.
    #[test]
    fn a_force_to_an_older_daemon_says_why_and_offers_the_restart() {
        let mailbox = Mailbox::new(8);
        let text = explain(&ClientError::NamedForceUnsupported, &mailbox);
        assert!(
            text.contains("cannot limit a force to the tasks you name"),
            "{text}"
        );
        let mut taken = Vec::new();
        mailbox.take(&mut taken);
        assert!(matches!(taken.as_slice(), [Update::DaemonOutdated]));
    }

    #[test]
    fn other_failures_keep_their_words_and_flag_nothing() {
        let mailbox = Mailbox::new(8);
        let error = ClientError::Daemon(ProtoError::invalid_request("nope"));
        assert!(explain(&error, &mailbox).contains("nope"));
        let mut taken = Vec::new();
        mailbox.take(&mut taken);
        assert!(taken.is_empty());
    }
}
