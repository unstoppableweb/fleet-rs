//! Settings > Canopy against the real daemon. Each request runs as its own
//! tokio task with a clone of the `Client`, so a sign-in that waits minutes
//! for the browser never delays anything else; the page drops stale answers
//! by their numbers (`model/canopy.rs`).

use std::sync::Arc;

use fleet_client::{Client, ClientError};
use fleet_core::CanopySignInId;

use super::error::explain;
use super::{Command, Mailbox, Update};
use crate::model::{CanopyFailure, CanopySignInUpdate};

/// The answer a Canopy command gets when it is never sent (no connection,
/// or the bridge refused it), so the page's pending state always ends.
/// `None` for any other command.
pub(super) fn refused(command: &Command, why: &str) -> Option<Update> {
    let refusal = || CanopyFailure::Other(why.to_owned());
    Some(match *command {
        Command::ReadCanopy { seq } | Command::RefreshCanopy { seq } => Update::CanopyAccount {
            seq,
            result: Err(refusal()),
            daemon: None,
        },
        Command::CanopySignIn { id } => Update::CanopySignIn {
            id,
            update: CanopySignInUpdate::Failed(refusal()),
        },
        Command::CancelCanopySignIn { id, .. } => Update::CanopyCancelled {
            id,
            result: Err(refusal()),
        },
        Command::CanopySignOut { id } => Update::CanopySignedOut {
            id,
            result: Err(refusal()),
        },
        Command::SetCanopyTurnSignal { id, .. } => Update::CanopyTurnSignal {
            id,
            result: Err(refusal()),
        },
        Command::SetCanopyIngest { id, .. } => Update::CanopyIngest {
            id,
            result: Err(refusal()),
        },
        Command::OpenCanopyWeb { id } => Update::CanopyWebOpened {
            id,
            result: Err(refusal()),
        },
        _ => return None,
    })
}

/// `error` as the page takes it: a method this fleetd lacks is its age.
fn failure(error: &ClientError, mailbox: &Mailbox) -> CanopyFailure {
    let words = explain(error, mailbox);
    if matches!(error, ClientError::Unsupported { .. }) {
        CanopyFailure::Outdated
    } else {
        CanopyFailure::Other(words)
    }
}

/// Reads the account: from fleetd's memory, or (`refresh`) from Canopy.
pub(super) async fn read(client: Client, mailbox: Arc<Mailbox>, seq: u64, refresh: bool) {
    let result = if refresh {
        client.refresh_canopy_account().await
    } else {
        client.get_canopy_account().await
    };
    let result = result.map_err(|e| failure(&e, &mailbox));
    let info = client.daemon();
    let daemon = Some((info.pid, info.started_at));
    mailbox.push(Update::CanopyAccount {
        seq,
        result,
        daemon,
    });
}

/// Starts a sign-in, says so (the app opens the page), then waits for it to
/// end and says how.
pub(super) async fn sign_in(client: Client, mailbox: Arc<Mailbox>, id: u64) {
    let started = match client.start_canopy_sign_in().await {
        Ok(started) => started,
        Err(error) => {
            let update = CanopySignInUpdate::Failed(failure(&error, &mailbox));
            mailbox.push(Update::CanopySignIn { id, update });
            return;
        }
    };
    let attempt = started.attempt;
    mailbox.push(Update::CanopySignIn {
        id,
        update: CanopySignInUpdate::Started(Box::new(started)),
    });
    let update = match client.wait_canopy_sign_in(attempt).await {
        Ok(result) => CanopySignInUpdate::Finished(result),
        Err(error) => CanopySignInUpdate::Failed(failure(&error, &mailbox)),
    };
    mailbox.push(Update::CanopySignIn { id, update });
}

/// Cancels a waiting sign-in; its wait then ends with `Cancelled`.
pub(super) async fn cancel(
    client: Client,
    mailbox: Arc<Mailbox>,
    id: u64,
    attempt: CanopySignInId,
) {
    let result = client
        .cancel_canopy_sign_in(attempt)
        .await
        .map_err(|e| failure(&e, &mailbox));
    mailbox.push(Update::CanopyCancelled { id, result });
}

/// Asks fleetd for a signed-in Canopy web link to the dashboard (`/`).
pub(super) async fn open_web(client: Client, mailbox: Arc<Mailbox>, id: u64) {
    let result = client
        .open_canopy_web("/".to_owned())
        .await
        .map_err(|e| failure(&e, &mailbox));
    mailbox.push(Update::CanopyWebOpened { id, result });
}

/// Stores the turn-signal choice.
pub(super) async fn turn_signal(client: Client, mailbox: Arc<Mailbox>, id: u64, on: bool) {
    let result = client
        .set_canopy_telemetry(on)
        .await
        .map_err(|e| failure(&e, &mailbox));
    mailbox.push(Update::CanopyTurnSignal { id, result });
}

/// Stores the telemetry-ingest choice.
pub(super) async fn ingest(client: Client, mailbox: Arc<Mailbox>, id: u64, on: bool) {
    let result = client
        .set_canopy_ingest(on)
        .await
        .map_err(|e| failure(&e, &mailbox));
    mailbox.push(Update::CanopyIngest { id, result });
}

/// Revokes the key and forgets the sign-in.
pub(super) async fn sign_out(client: Client, mailbox: Arc<Mailbox>, id: u64) {
    let result = client
        .canopy_sign_out(false)
        .await
        .map_err(|e| failure(&e, &mailbox));
    mailbox.push(Update::CanopySignedOut { id, result });
}
