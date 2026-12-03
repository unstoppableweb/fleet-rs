//! The Settings page's endpoint work against the real daemon: list the
//! profiles, save and remove one, test one, and gather the routes of the
//! sessions that use them. Each runs as its own tokio task with a clone of
//! the `Client`, so a test that waits for a slow proxy never delays the
//! subscription pump or the UI; the page only sees the answer when it lands.

use std::sync::Arc;

use fleet_client::Client;
use fleet_core::endpoint::{EndpointProfile, SecretRef};
use fleet_core::{EndpointId, SessionId};
use fleet_protocol::handshake::feature;
use futures::stream::{self, StreamExt as _};

use super::plugin_ops::{announces_catalogs, message};
use super::reads::{List, Reads};
use super::{Mailbox, Update};
use crate::model::{EndpointDone, ProxyDone};

/// Route lookups in flight at once: the daemon answers each from memory, so
/// this only keeps one page from queueing a burst of requests.
const ROUTES_AT_ONCE: usize = 8;

/// Whether the connected daemon reports defaults, connections and test
/// details (the `endpoint.details` feature).
fn details(client: &Client) -> bool {
    client.manifest().has_feature(feature::ENDPOINT_DETAILS)
}

/// Reads the account proxy connection: `None` when the daemon lacks the
/// feature (nothing is sent then).
async fn read_proxy(
    client: &Client,
    mailbox: &Mailbox,
) -> Option<Result<Option<fleet_protocol::AccountProxy>, String>> {
    if !client
        .manifest()
        .has_feature(feature::ACCOUNT_PROXY_CONNECTION)
    {
        return None;
    }
    Some(
        client
            .get_account_proxy()
            .await
            .map_err(|e| message(&e, mailbox)),
    )
}

/// Lists the profiles (the answer for [`Reads`]), and reads the account proxy
/// connection beside them, so opening the page and every catalog change
/// refresh the card too.
pub(super) async fn list(client: Client, mailbox: Arc<Mailbox>) -> Option<Update> {
    let (listed, proxy) = futures::join!(client.list_endpoints(), read_proxy(&client, &mailbox));
    mailbox.push(Update::AccountProxy(proxy));
    let result = listed.map_err(|e| message(&e, &mailbox));
    Some(Update::Endpoints {
        result,
        details: details(&client),
    })
}

/// After a change: the page applies the answer (the profile as stored, or the
/// one removed) with the outcome. A daemon that announces catalog changes
/// then has it re-read the profiles through its event; an older one does
/// not, so the profiles are listed here, before the answer.
async fn relist_after_change(client: &Client, mailbox: &Arc<Mailbox>, reads: &Reads) {
    if announces_catalogs(client) {
        // The page applies the answer itself: no read from before it may
        // undo that.
        reads.supersede(List::Endpoints);
        return;
    }
    let number = reads.begin(List::Endpoints);
    if let Some(update) = list(client.clone(), Arc::clone(mailbox)).await {
        reads.deliver(List::Endpoints, number, mailbox, update);
    }
}

/// After a change to the account proxy: a daemon that announces catalog
/// changes has the page re-read through its event; an older one is read here.
async fn reread_after_proxy_change(client: &Client, mailbox: &Arc<Mailbox>, reads: &Reads) {
    if !announces_catalogs(client) {
        relist_after_change(client, mailbox, reads).await;
    }
}

/// Checks the account proxy at `url` and saves it when it works.
pub(super) async fn set_proxy(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
    url: String,
    key: Option<SecretRef>,
) {
    let result = client
        .set_account_proxy(url, key)
        .await
        .map(|result| ProxyDone::Checked(Box::new(result)))
        .map_err(|e| message(&e, &mailbox));
    if result.is_ok() {
        reread_after_proxy_change(&client, &mailbox, &reads).await;
    }
    mailbox.push(Update::AccountProxyDone { id, result });
}

/// Checks the saved account proxy again.
pub(super) async fn test_proxy(client: Client, mailbox: Arc<Mailbox>, reads: Arc<Reads>, id: u64) {
    let result = client
        .test_account_proxy()
        .await
        .map(|result| ProxyDone::Checked(Box::new(result)))
        .map_err(|e| message(&e, &mailbox));
    if result.is_ok() {
        reread_after_proxy_change(&client, &mailbox, &reads).await;
    }
    mailbox.push(Update::AccountProxyDone { id, result });
}

/// Forgets the saved account proxy.
pub(super) async fn remove_proxy(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
) {
    let result = client
        .remove_account_proxy()
        .await
        .map(|()| ProxyDone::Removed)
        .map_err(|e| message(&e, &mailbox));
    if result.is_ok() {
        reread_after_proxy_change(&client, &mailbox, &reads).await;
    }
    mailbox.push(Update::AccountProxyDone { id, result });
}

/// Saves a profile.
pub(super) async fn save(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
    profile: Box<EndpointProfile>,
) {
    let result = client
        .put_endpoint(*profile)
        .await
        .map(|info| EndpointDone::Saved(Box::new(info)))
        .map_err(|e| message(&e, &mailbox));
    if result.is_ok() {
        relist_after_change(&client, &mailbox, &reads).await;
    }
    mailbox.push(Update::EndpointDone { id, result });
}

/// Removes a stored profile.
pub(super) async fn remove(
    client: Client,
    mailbox: Arc<Mailbox>,
    reads: Arc<Reads>,
    id: u64,
    endpoint: EndpointId,
) {
    let result = client
        .remove_endpoint(endpoint)
        .await
        .map(|()| EndpointDone::Removed(endpoint))
        .map_err(|e| message(&e, &mailbox));
    if result.is_ok() {
        relist_after_change(&client, &mailbox, &reads).await;
    }
    mailbox.push(Update::EndpointDone { id, result });
}

/// Tests a profile: one request through its resolved route.
pub(super) async fn test(client: Client, mailbox: Arc<Mailbox>, endpoint: EndpointId) {
    let result = client
        .test_endpoint(endpoint)
        .await
        .map_err(|e| message(&e, &mailbox));
    mailbox.push(Update::EndpointTested {
        endpoint,
        result,
        details: details(&client),
    });
}

/// Reads the route statistics of `sessions`. A session without a live route
/// (it ended, or is parked) has none and is left out; a failed read is left
/// out too, since this is a summary, not an action.
pub(super) async fn routes(
    client: Client,
    mailbox: Arc<Mailbox>,
    generation: u64,
    sessions: Vec<SessionId>,
) {
    let routes = stream::iter(sessions)
        .map(|session| {
            let client = client.clone();
            async move { client.session_route(session).await }
        })
        .buffer_unordered(ROUTES_AT_ONCE)
        .filter_map(|answer| async move {
            match answer {
                Ok(route) => route,
                Err(error) => {
                    tracing::debug!(%error, "reading a session's route failed");
                    None
                }
            }
        })
        .collect()
        .await;
    mailbox.push(Update::Routes { generation, routes });
}

/// Switches a settled conversation's route without starting another session.
pub(super) async fn update_session(
    client: Client,
    mailbox: Arc<Mailbox>,
    session: SessionId,
    endpoint: Option<EndpointId>,
) {
    // The subscription owns row updates; replaying the response could replace
    // a newer state event if another client starts a turn meanwhile.
    let result = client
        .update_session_endpoint(session, endpoint)
        .await
        .map(|_| ())
        .map_err(|error| message(&error, &mailbox));
    mailbox.push(Update::SessionEndpointSettled { session, result });
}
