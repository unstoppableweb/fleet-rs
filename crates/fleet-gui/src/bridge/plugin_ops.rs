//! The plugin manager page's work against the real daemon: catalog operations
//! (add, preview, update, remove), enabling and the usage listing. Each runs as its own
//! tokio task with a clone of the `Client`, so a clone that takes a minute
//! never delays the subscription pump or the UI; the page only sees the
//! answer ([`Update::PluginDone`]) when it lands.

use std::sync::Arc;

use fleet_client::{Client, ClientError};

use super::reads::{List, Reads};
use super::{Mailbox, Update};
use crate::model::{PluginDone, PluginRequest};

/// Runs one manager operation and reports it. The answer carries the new state
/// of what it changed (the entries as stored, or the name removed), which the
/// page applies with the outcome; the reads of the catalog and its usage that
/// started before the change are declared stale first, so none can undo it.
/// A daemon that announces catalog changes (`catalog_changed` in its
/// manifest) then has the page re-read both, as it has every client; an
/// older one does not, so they are refreshed here before the answer.
pub(super) async fn run(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
    request: PluginRequest,
) {
    let mutates = request.mutates();
    let result = execute(&client, &mailbox, &reads, request)
        .await
        .map_err(|e| message(&e, &mailbox));
    if mutates && result.is_ok() {
        if announces_catalogs(&client) {
            reads.supersede(List::Plugins);
            reads.supersede(List::Usage);
        } else {
            refresh(&client, &mailbox, &reads).await;
        }
    }
    let enabled = matches!(&result, Ok(PluginDone::Enabled(_)));
    mailbox.push(Update::PluginDone { id, result });
    if enabled {
        let number = reads.begin(List::Usage);
        if let Some(usage) = usage(client.clone()).await {
            reads.deliver(List::Usage, number, &mailbox, usage);
        }
    }
}

/// Whether the daemon announces catalog changes, so a client leaves the
/// re-read after its own change to the event.
pub(super) fn announces_catalogs(client: &Client) -> bool {
    client.manifest().serves_event("catalog_changed")
}

async fn execute(
    client: &Client,
    mailbox: &Mailbox,
    reads: &Reads,
    request: PluginRequest,
) -> Result<PluginDone, ClientError> {
    Ok(match request {
        PluginRequest::Enable(offer) => {
            let patch = fleet_core::plugins::PluginPatch {
                enable: offer.names.clone(),
                ..fleet_core::plugins::PluginPatch::default()
            };
            super::session::update_plugins(client, mailbox, reads, offer.target, patch).await?;
            PluginDone::Enabled(offer)
        }
        PluginRequest::Add { source } => PluginDone::Added(client.add_plugin(source).await?),
        PluginRequest::Preview { source } => {
            PluginDone::Previewed(client.preview_marketplace(source).await?)
        }
        PluginRequest::AddMarketplace { source, only } => {
            PluginDone::MarketplaceAdded(client.add_marketplace_only(source, only).await?)
        }
        PluginRequest::Update { name } => PluginDone::Updated(client.update_plugin(name).await?),
        PluginRequest::Remove { name, delete_lists } => {
            client
                .remove_plugin_with_lists(name.clone(), delete_lists)
                .await?;
            PluginDone::Removed(name)
        }
    })
}

/// Lists the catalog and the usage again (best effort: the operation itself
/// succeeded, and the page lists both again whenever it opens).
async fn refresh(client: &Client, mailbox: &Mailbox, reads: &Reads) {
    let number = reads.begin(List::Plugins);
    match client.list_plugins().await {
        Ok(catalog) => {
            reads.deliver(
                List::Plugins,
                number,
                mailbox,
                Update::PluginCatalog(catalog),
            );
        }
        Err(error) => tracing::debug!(%error, "listing plugins after a change failed"),
    }
    let number = reads.begin(List::Usage);
    if let Some(usage) = usage(client.clone()).await {
        reads.deliver(List::Usage, number, mailbox, usage);
    }
}

/// Lists where each plugin is selected. A daemon that predates the listing
/// leaves the page without a "used by" line; nothing is reported.
pub(super) async fn usage(client: Client) -> Option<Update> {
    match client.plugin_usage().await {
        Ok(usage) => Some(Update::PluginUsage(usage)),
        Err(ClientError::Unsupported { .. }) => None,
        Err(error) => {
            tracing::debug!(%error, "listing plugin usage failed");
            None
        }
    }
}

/// The text the page shows for a failed request: the daemon's own reason,
/// which already names the problem and what to do about it; for anything the
/// daemon did not say, [`super::error::explain`].
pub(super) fn message(error: &ClientError, mailbox: &Mailbox) -> String {
    match error {
        ClientError::Daemon(proto) => proto.message.clone(),
        other => super::error::explain(other, mailbox),
    }
}

#[cfg(test)]
pub(super) mod tests {
    use fleet_protocol::ProtoError;

    use super::*;

    /// A connected client, and the first request that its daemon gets.
    #[cfg(not(windows))]
    pub(in crate::bridge) async fn fake_daemon(
        body: fleet_protocol::ResponseBody,
    ) -> (Client, tokio::task::JoinHandle<serde_json::Value>) {
        use fleet_protocol::{Codec, Manifest, Nonce, ProtocolRange};
        use serde_json::json;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (near, mut far) = tokio::io::duplex(64 * 1024);
        let daemon = tokio::spawn(async move {
            let (range, mut all) = (ProtocolRange::CURRENT, Manifest::current());
            all.features.push("extensions.press".into());
            let hello = json!({"nonce": Nonce::random(), "server_protocol": range});
            let info = json!({"pid": 4242, "version": "fake", "started_at": 0});
            let welcome = json!({"protocol": 1, "epoch": 1, "daemon": info, "manifest": all});
            let mut frame = Vec::new();
            let ok = json!({"result": {"ok": body}});
            for (kind, mut data) in [("challenge", hello), ("welcome", welcome), ("response", ok)] {
                frame = vec![0; far.read_u32().await.unwrap() as usize];
                far.read_exact(&mut frame).await.unwrap();
                if kind == "response" {
                    let request: serde_json::Value = serde_json::from_slice(&frame[1..]).unwrap();
                    data["id"] = request["data"]["id"].clone();
                }
                // A frame is its length, the codec tag (1 is JSON) and the text.
                let reply = format!("\u{1}{}", json!({"type": kind, "data": data}));
                let size = u32::try_from(reply.len()).unwrap().to_be_bytes();
                let reply = [&size, reply.as_bytes()].concat();
                far.write_all(&reply).await.unwrap();
            }
            serde_json::from_slice(&frame[1..]).unwrap()
        });
        let mut options = fleet_client::ConnectOptions::default();
        (options.codec, options.session_credential) = (Codec::Json, None);
        let client = Client::handshake_over(near, b"t", &options).await;
        (client.unwrap(), daemon)
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_session_plugin_change_reply_survives_mailbox_overflow() {
        use super::super::Action;

        let session = fleet_core::SessionId::new();
        let info = fleet_core::plugins::SessionPluginsInfo {
            session,
            project: None,
            selection: fleet_core::plugins::PluginSelection::default(),
            generation: 2,
            pending: false,
            supported: true,
        };
        let patch = fleet_core::plugins::PluginPatch::default();
        let action = Action::UpdateSessionPlugins { session, patch };
        let (client, _) = fake_daemon(fleet_protocol::ResponseBody::SessionPlugins(info)).await;
        let (mailbox, mut updates) = (Mailbox::new(0), Vec::new());
        super::super::session::act(client, mailbox.clone(), Arc::default(), action).await;
        assert!(mailbox.take(&mut updates).overflowed);
        let [Update::SessionPluginsChanged(_)] = updates.as_slice() else {
            panic!("expected the change reply, got {updates:?}");
        };
    }

    /// The request as a daemon gets it: the bit is on only when it was given.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_removal_sends_the_delete_bit_only_when_it_was_given() {
        for delete_lists in [false, true] {
            let (client, daemon) = fake_daemon(fleet_protocol::ResponseBody::Ok).await;
            let name = "notes".into();
            let request = PluginRequest::Remove { name, delete_lists };
            let _ = execute(&client, &Mailbox::new(8), &Reads::default(), request).await;
            let sent = daemon.await.unwrap()["data"]["body"].take();
            assert_eq!(sent["method"], "remove_plugin");
            assert_eq!(sent["params"]["delete_lists"] == true, delete_lists);
        }
    }

    #[test]
    fn a_daemon_refusal_is_shown_as_its_own_words() {
        let error = ClientError::Daemon(ProtoError::invalid_request(
            "/x is not a plugin: expected `plugin.yaml`",
        ));
        assert_eq!(
            message(&error, &Mailbox::new(8)),
            "/x is not a plugin: expected `plugin.yaml`"
        );
    }

    #[test]
    fn an_old_daemon_is_told_apart_from_a_broken_one() {
        let old = ClientError::Unsupported {
            method: "preview_marketplace",
        };
        let text = message(&old, &Mailbox::new(8));
        assert!(text.contains("older than this app"));
        assert!(!text.contains("preview_marketplace"));
    }
}
