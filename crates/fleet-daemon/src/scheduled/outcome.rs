use crate::error::{ServiceError, UnsentCause};

#[derive(Clone, Copy)]
pub(crate) enum DeliveryEvidence<'a> {
    ReservationWriteFailed,
    Accepted,
    Error(&'a ServiceError),
    Reopen,
    Interrupted { native_end: bool },
    ReceiptPending,
    ReceiptRetired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeliveryOutcome {
    ReservationFailed,
    Delivered,
    Rejected,
    Restartable,
    ParkBeforeDispatch,
    ClosingMailbox,
    Unknown,
    ReceiptPending,
    ReceiptRetired,
    Removed,
    Shutdown,
    Superseded,
    AutomaticResumeDisabled,
    Busy,
}

pub(crate) fn classify_scheduled_send(evidence: DeliveryEvidence<'_>) -> DeliveryOutcome {
    match evidence {
        DeliveryEvidence::ReservationWriteFailed => DeliveryOutcome::ReservationFailed,
        DeliveryEvidence::Accepted | DeliveryEvidence::Interrupted { native_end: true } => {
            DeliveryOutcome::Delivered
        }
        DeliveryEvidence::Reopen => DeliveryOutcome::Restartable,
        DeliveryEvidence::Interrupted { native_end: false } => DeliveryOutcome::Unknown,
        DeliveryEvidence::ReceiptPending => DeliveryOutcome::ReceiptPending,
        DeliveryEvidence::ReceiptRetired => DeliveryOutcome::ReceiptRetired,
        DeliveryEvidence::Error(error) => match error.unsent_cause {
            Some(UnsentCause::ClosingMailbox) => DeliveryOutcome::ClosingMailbox,
            Some(UnsentCause::ParkBeforeDispatch) => DeliveryOutcome::ParkBeforeDispatch,
            Some(UnsentCause::Removal) => DeliveryOutcome::Removed,
            Some(UnsentCause::Shutdown) => DeliveryOutcome::Shutdown,
            Some(UnsentCause::Superseded) => DeliveryOutcome::Superseded,
            Some(UnsentCause::AutomaticResumeDisabled) => DeliveryOutcome::AutomaticResumeDisabled,
            Some(
                UnsentCause::AntigravityLaunchDisabled
                | UnsentCause::HistoryUnavailable
                | UnsentCause::StartupEffortRefused
                | UnsentCause::WaitExpiryCheck
                | UnsentCause::ReopenStopped
                | UnsentCause::HeldSenderRefused
                | UnsentCause::SenderLevel
                | UnsentCause::SlackLevelEnded
                | UnsentCause::SlackLevelUnreadable
                | UnsentCause::WakeOpenRefused
                | UnsentCause::OpeningInProgress
                | UnsentCause::EarlierTurn(_),
            ) => DeliveryOutcome::Rejected,
            Some(UnsentCause::Busy) => DeliveryOutcome::Busy,
            None | Some(UnsentCause::OpenFailed) if error.not_sent => DeliveryOutcome::Rejected,
            None | Some(UnsentCause::OpenFailed) => DeliveryOutcome::Unknown,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{DeliveryEvidence as Evidence, DeliveryOutcome as Row, *};

    #[test]
    fn reservation_write_failed() {
        assert_eq!(
            classify_scheduled_send(Evidence::ReservationWriteFailed),
            Row::ReservationFailed
        );
    }

    #[test]
    fn delivered() {
        assert_eq!(classify_scheduled_send(Evidence::Accepted), Row::Delivered);
    }

    #[test]
    fn review4_rejected_before_native_submit() {
        let error = ServiceError::from(
            fleet_harness::HarnessError::Protocol("pre-submit refusal".into()).not_dispatched(),
        );
        assert_eq!(
            classify_scheduled_send(Evidence::Error(&error)),
            Row::Rejected
        );
    }

    #[test]
    fn restartable_for_settings() {
        assert_eq!(classify_scheduled_send(Evidence::Reopen), Row::Restartable);
    }

    #[test]
    fn idle_park_after_enqueue() {
        let error = ServiceError::conflict("closing").unsent(UnsentCause::ParkBeforeDispatch);
        assert_eq!(
            classify_scheduled_send(Evidence::Error(&error)),
            Row::ParkBeforeDispatch
        );
    }

    #[test]
    fn actor_rejects_enqueue() {
        let error = ServiceError::unavailable("closing").unsent(UnsentCause::ClosingMailbox);
        assert_eq!(
            classify_scheduled_send(Evidence::Error(&error)),
            Row::ClosingMailbox
        );
    }

    #[test]
    fn reply_lost_or_process_restarts_after_possible_dispatch() {
        let error = ServiceError::from(fleet_harness::HarnessError::Protocol(
            "lost native verdict".into(),
        ));
        assert_eq!(
            classify_scheduled_send(Evidence::Error(&error)),
            Row::Unknown
        );
        assert_eq!(
            classify_scheduled_send(Evidence::Interrupted { native_end: false }),
            Row::Unknown
        );
    }

    #[test]
    fn receipt_pending() {
        assert_eq!(
            classify_scheduled_send(Evidence::ReceiptPending),
            Row::ReceiptPending
        );
    }

    #[test]
    fn turn_retired() {
        assert_eq!(
            classify_scheduled_send(Evidence::ReceiptRetired),
            Row::ReceiptRetired
        );
    }

    #[test]
    fn removal_dropped_first_turn() {
        let error = ServiceError::conflict("worktree removed").unsent(UnsentCause::Removal);
        assert_eq!(
            classify_scheduled_send(Evidence::Error(&error)),
            Row::Removed
        );
    }

    #[test]
    fn shutdown_caused_refusal() {
        let error = ServiceError::shutting_down();
        assert_eq!(
            classify_scheduled_send(Evidence::Error(&error)),
            Row::Shutdown
        );
    }

    #[test]
    fn usage_retry_superseded() {
        let error = ServiceError::conflict("changed stop").unsent(UnsentCause::Superseded);
        assert_eq!(
            classify_scheduled_send(Evidence::Error(&error)),
            Row::Superseded
        );
    }
}
