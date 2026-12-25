//! The managed MCP servers' work against the real daemon: list, save (the
//! config, then each typed value), remove, sign out, sign in, cancel a
//! sign-in and read where a server is enabled. Each runs as its own tokio
//! task with a clone of the `Client`, like `endpoint_ops`: a sign-in that
//! waits ten minutes for the browser never delays the pump or another
//! command. Secret values are moved into the one request that sends them and
//! never logged (their `Debug` is redacted).

use std::future::Future;
use std::sync::Arc;

use fleet_client::{Client, ClientError};
use fleet_core::McpSignInId;
use fleet_core::mcp_servers::{McpSecretSlotId, McpServerConfig, McpServerEntry, McpServerName};
use fleet_protocol::handshake::feature;
use fleet_protocol::routing::McpSecretValue;

use super::plugin_ops::{announces_catalogs, message};
use super::reads::{List, Reads};
use super::{Mailbox, Update};
use crate::model::{McpDone, McpSave, SignInUpdate};

/// Lists the servers (the answer for [`Reads`]). A daemon without the
/// catalog has none: nothing is sent.
pub(super) async fn list(client: Client, mailbox: Arc<Mailbox>) -> Option<Update> {
    if !client.manifest().has_feature(feature::MCP_SERVERS_CATALOG) {
        return Some(Update::McpServers(Ok(Vec::new())));
    }
    let result = client
        .list_mcp_servers()
        .await
        .map_err(|e| message(&e, &mailbox));
    Some(Update::McpServers(result))
}

/// After a change: a daemon that announces catalog changes has its older
/// reads declared stale and one fresh read asked for (it waits for a read in
/// flight, whose answer may predate the change), an older one is listed here.
async fn relist_after_change(client: &Client, mailbox: &Arc<Mailbox>, reads: &Arc<Reads>) {
    if announces_catalogs(client) {
        let read = list(client.clone(), Arc::clone(mailbox));
        reads.refresh(List::McpServers, Arc::clone(mailbox), read);
        return;
    }
    let number = reads.begin(List::McpServers);
    if let Some(update) = list(client.clone(), Arc::clone(mailbox)).await {
        reads.deliver(List::McpServers, number, mailbox, update);
    }
}

/// How a save went wrong.
#[derive(Debug)]
enum SaveError {
    /// The config was not stored.
    Put(ClientError),
    /// The config was stored, but setting `slot` failed; the values after it
    /// were not sent. `entry` is the server as stored before the failure.
    Value {
        slot: McpSecretSlotId,
        error: Box<ClientError>,
        entry: Box<McpServerEntry>,
    },
}

/// Puts the config, then sets each value in order, each with the revision the
/// previous call answered. Every value is moved into its call; the ones left
/// after a failure are dropped unsent.
async fn save_chain<Put, PutF, Set, SetF>(
    save: McpSave,
    put: Put,
    mut set: Set,
) -> Result<McpServerEntry, SaveError>
where
    Put: FnOnce(McpServerConfig, Option<u64>) -> PutF,
    PutF: Future<Output = Result<McpServerEntry, ClientError>>,
    Set: FnMut(McpServerName, McpSecretSlotId, McpSecretValue, u64) -> SetF,
    SetF: Future<Output = Result<McpServerEntry, ClientError>>,
{
    let McpSave {
        config,
        expected_revision,
        secrets,
    } = save;
    let mut entry = put(config, expected_revision)
        .await
        .map_err(SaveError::Put)?;
    for (slot, value) in secrets {
        let name = entry.config.name.clone();
        entry = match set(name, slot.clone(), value, entry.revision).await {
            Ok(entry) => entry,
            Err(error) => {
                let (error, entry) = (Box::new(error), Box::new(entry));
                return Err(SaveError::Value { slot, error, entry });
            }
        };
    }
    Ok(entry)
}

/// The slot in words, for a failure naming it.
fn slot_words(slot: &McpSecretSlotId) -> String {
    match slot {
        McpSecretSlotId::Env { key } => format!("the value of {key}"),
        McpSecretSlotId::Header { name } => format!("the value of the {name} header"),
        McpSecretSlotId::Bearer => "the bearer token".to_owned(),
        McpSecretSlotId::ClientSecret => "the client secret".to_owned(),
    }
}

/// Saves a server and its typed values.
pub(super) async fn save(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
    save: Box<McpSave>,
) {
    let answer = save_chain(
        *save,
        |config, revision| client.put_mcp_server(config, revision),
        |name, slot, value, revision| client.set_mcp_server_secret(name, slot, value, revision),
    )
    .await;
    let stored = !matches!(answer, Err(SaveError::Put(_)));
    let result = match answer {
        Ok(entry) => Ok(McpDone::Saved(Box::new(entry))),
        Err(SaveError::Put(error)) => Err(message(&error, &mailbox)),
        Err(SaveError::Value { slot, error, entry }) => Ok(McpDone::PartlySaved(
            entry,
            format!(
                "The server was saved without {}: {} Enter it again and save.",
                slot_words(&slot),
                message(&error, &mailbox),
            ),
        )),
    };
    if stored {
        relist_after_change(&client, &mailbox, &reads).await;
    }
    mailbox.push(Update::McpDone { id, result });
}

/// Removes a server and its stored values.
pub(super) async fn remove(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
    server: McpServerName,
) {
    let result = client
        .remove_mcp_server(server.clone())
        .await
        .map(|()| McpDone::Removed(server))
        .map_err(|e| message(&e, &mailbox));
    if result.is_ok() {
        relist_after_change(&client, &mailbox, &reads).await;
    }
    mailbox.push(Update::McpDone { id, result });
}

/// Signs out of a server.
pub(super) async fn sign_out(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
    server: McpServerName,
) {
    let result = client
        .mcp_sign_out(server)
        .await
        .map(|done| McpDone::SignedOut(Box::new(done)))
        .map_err(|e| message(&e, &mailbox));
    if result.is_ok() {
        relist_after_change(&client, &mailbox, &reads).await;
    }
    mailbox.push(Update::McpDone { id, result });
}

/// Starts a sign-in, says so, then waits for it to end (up to the daemon's
/// ten-minute deadline) and says how.
pub(super) async fn sign_in(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
    server: McpServerName,
) {
    let started = match client.start_mcp_sign_in(server).await {
        Ok(started) => started,
        Err(error) => {
            let words = message(&error, &mailbox);
            mailbox.push(Update::McpSignIn {
                id,
                update: SignInUpdate::Failed(words),
            });
            return;
        }
    };
    let attempt = started.attempt;
    mailbox.push(Update::McpSignIn {
        id,
        update: SignInUpdate::Started(Box::new(started)),
    });
    let update = match client.wait_mcp_sign_in(attempt).await {
        Ok(result) => {
            relist_after_change(&client, &mailbox, &reads).await;
            SignInUpdate::Finished(result)
        }
        Err(error) => SignInUpdate::Failed(message(&error, &mailbox)),
    };
    mailbox.push(Update::McpSignIn { id, update });
}

/// Cancels a sign-in; its wait ends with `Cancelled` either way.
pub(super) async fn cancel_sign_in(client: Client, attempt: McpSignInId) {
    if let Err(error) = client.cancel_mcp_sign_in(attempt).await {
        tracing::debug!(%error, "cancelling an MCP sign-in failed");
    }
}

/// Reads where a server is enabled.
pub(super) async fn usage(client: Client, mailbox: Arc<Mailbox>, server: McpServerName) {
    let result = client
        .list_mcp_server_usage(server.clone())
        .await
        .map_err(|e| message(&e, &mailbox));
    mailbox.push(Update::McpUsage { server, result });
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use fleet_core::Timestamp;
    use fleet_core::mcp_servers::{
        McpAuth, McpServerSource, McpServerStatus, McpServerTransport, SecretSlot,
    };
    use fleet_protocol::ProtoError;

    use super::*;
    use crate::model::{McpAuthKind, McpForm, SlotKey};

    fn entry(revision: u64) -> McpServerEntry {
        McpServerEntry {
            config: McpServerConfig {
                name: McpServerName::new("github").unwrap(),
                description: None,
                transport: McpServerTransport::Http {
                    url: "https://example.com/mcp".into(),
                    headers: vec![],
                },
                auth: McpAuth::None,
                source: McpServerSource::User,
            },
            revision,
            created_at: Timestamp(0),
            updated_at: Timestamp(0),
            auth_state: fleet_core::mcp_servers::McpAuthState::None,
            status: McpServerStatus::Ready,
        }
    }

    fn header(name: &str) -> McpSecretSlotId {
        McpSecretSlotId::Header { name: name.into() }
    }

    fn save_of(secrets: Vec<(McpSecretSlotId, McpSecretValue)>) -> McpSave {
        McpSave {
            config: entry(0).config,
            expected_revision: Some(3),
            secrets,
        }
    }

    #[tokio::test]
    async fn each_value_is_set_with_the_revision_the_last_call_answered() {
        let calls = Mutex::new(Vec::new());
        let save = save_of(vec![
            (McpSecretSlotId::Bearer, "a".into()),
            (header("X-Key"), "b".into()),
        ]);
        let saved = save_chain(
            save,
            |_, expected| {
                assert_eq!(expected, Some(3));
                async { Ok(entry(4)) }
            },
            |_, slot, value: McpSecretValue, revision| {
                calls
                    .lock()
                    .unwrap()
                    .push((slot, value.expose().to_owned(), revision));
                async move { Ok(entry(revision + 1)) }
            },
        )
        .await
        .unwrap();
        assert_eq!(saved.revision, 6);
        assert_eq!(
            calls.into_inner().unwrap(),
            vec![
                (McpSecretSlotId::Bearer, "a".to_owned(), 4),
                (header("X-Key"), "b".to_owned(), 5),
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_value_names_its_slot_and_sends_none_after_it() {
        let sent = Mutex::new(0);
        let save = save_of(vec![
            (header("X-Key"), "a".into()),
            (McpSecretSlotId::Bearer, "b".into()),
        ]);
        let failed = save_chain(
            save,
            |_, _| async { Ok(entry(4)) },
            |_, _, _, _| {
                *sent.lock().unwrap() += 1;
                async { Err(ClientError::Daemon(ProtoError::conflict("changed"))) }
            },
        )
        .await;
        assert!(matches!(
            failed,
            Err(SaveError::Value { slot, .. }) if slot == header("X-Key")
        ));
        assert_eq!(sent.into_inner().unwrap(), 1);
        assert_eq!(
            slot_words(&header("X-Key")),
            "the value of the X-Key header"
        );
    }

    /// A daemon that checks revisions like fleetd and refuses the first value.
    struct Daemon {
        stored: Option<McpServerEntry>,
        refuse_value: bool,
    }

    impl Daemon {
        fn put(
            &mut self,
            config: McpServerConfig,
            expected: Option<u64>,
        ) -> Result<McpServerEntry, ClientError> {
            let current = self.stored.as_ref().map(|e| e.revision);
            if current != expected {
                return Err(ClientError::Daemon(ProtoError::conflict(
                    "MCP server revision changed",
                )));
            }
            let mut stored = entry(current.unwrap_or(0) + 1);
            stored.config = config;
            self.stored = Some(stored.clone());
            Ok(stored)
        }

        fn set(&mut self, revision: u64) -> Result<McpServerEntry, ClientError> {
            if std::mem::take(&mut self.refuse_value) {
                return Err(ClientError::Daemon(ProtoError::conflict("vault busy")));
            }
            let stored = self.stored.as_mut().expect("put first");
            assert_eq!(stored.revision, revision);
            stored.revision += 1;
            stored.config.auth = McpAuth::Bearer {
                secret: SecretSlot::Stored,
            };
            Ok(stored.clone())
        }
    }

    async fn send(daemon: &Mutex<Daemon>, save: McpSave) -> Result<McpServerEntry, SaveError> {
        save_chain(
            save,
            |config, expected| {
                let answer = daemon.lock().unwrap().put(config, expected);
                async move { answer }
            },
            |_, _, _, revision| {
                let answer = daemon.lock().unwrap().set(revision);
                async move { answer }
            },
        )
        .await
    }

    #[tokio::test]
    async fn a_partly_failed_save_is_saved_again_from_the_same_form() {
        let daemon = Mutex::new(Daemon {
            stored: None,
            refuse_value: true,
        });
        let mut form = McpForm::new(vec![]);
        form.name = "github".into();
        form.url = "https://example.com/mcp".into();
        form.auth = McpAuthKind::Bearer;
        form.set_value(SlotKey::Bearer, "example-token");
        let Err(SaveError::Value { entry, .. }) = send(&daemon, form.submit().unwrap()).await
        else {
            panic!("the value is refused after the config is stored");
        };
        // What the dialog does with `McpDone::PartlySaved`.
        form.rebase(&entry);
        assert!(!form.bearer.stored(), "the token still needs its value");
        form.set_value(SlotKey::Bearer, "example-token");
        let saved = send(&daemon, form.submit().unwrap())
            .await
            .expect("the retry replaces the stored revision");
        assert_eq!(saved.revision, 3);
        assert_eq!(
            saved.config.auth,
            McpAuth::Bearer {
                secret: SecretSlot::Stored
            }
        );
    }

    #[tokio::test]
    async fn a_refused_config_sends_no_value() {
        let failed = save_chain(
            save_of(vec![(McpSecretSlotId::Bearer, "a".into())]),
            |_, _| async { Err(ClientError::Daemon(ProtoError::conflict("taken"))) },
            |_, _, _, _| async { unreachable!("no value after a refused config") },
        )
        .await;
        assert!(matches!(failed, Err(SaveError::Put(_))));
    }
}
