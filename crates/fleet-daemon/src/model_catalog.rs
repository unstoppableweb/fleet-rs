//! Model lists that outlive a daemon run.
//!
//! A driver whose model list only becomes known by running its harness
//! (Claude Code answers from a live session) would offer a bare fallback after
//! every restart. The daemon keeps the last list a driver learned in the `kv`
//! table (`models.<family>[.<agent>]`, JSON) and hands it back at boot
//! ([`HarnessDriver::restore_models`]); the driver reports each changed list
//! through [`HarnessDriver::save_models_with`]. Reading is one query at boot;
//! writing is one queued `kv` upsert per change, never awaited. Each change
//! is also announced (`catalog_changed`, kind `harnesses`): the list is what
//! `list_harnesses` answers, and a client showing it re-reads it.

use std::sync::Arc;

use fleet_core::capabilities::ModelInfo;
use fleet_core::model::HarnessKind;
use fleet_harness::HarnessDriver;
use fleet_protocol::Catalog;
use fleet_store::{Store, WriteCmd, kv};

use crate::catalog_events::CatalogEvents;
use crate::kernel::DriverRegistry;

/// The `kv` key holding the models of `agent` (`None` = the family default).
fn kv_key(kind: HarnessKind, agent: Option<&str>) -> String {
    let family = match kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "acp",
        HarnessKind::Fake => "fake",
    };
    match agent {
        Some(agent) => format!("models.{family}.{agent}"),
        None => format!("models.{family}"),
    }
}

pub(crate) type SavedModels<'a> = Vec<(&'a dyn HarnessDriver, Option<String>, Vec<ModelInfo>)>;

/// Reads saved lists without changing the drivers. Unreadable lists are
/// logged and skipped: the picker can use the fallback until the next answer.
pub(crate) async fn load<'a>(store: &Store, drivers: &'a DriverRegistry) -> SavedModels<'a> {
    // Every (driver, agent) the daemon could have saved a list for.
    let mut targets: Vec<(&Arc<dyn HarnessDriver>, Option<String>, String)> = Vec::new();
    for driver in drivers.iter() {
        let kind = driver.kind();
        targets.push((driver, None, kv_key(kind, None)));
        for agent in driver.agents() {
            let saved_key = kv_key(kind, Some(&agent.id));
            targets.push((driver, Some(agent.id), saved_key));
        }
    }

    let keys: Vec<String> = targets.iter().map(|(_, _, key)| key.clone()).collect();
    let saved = store
        .read(move |conn| {
            keys.iter()
                .map(|key| kv::get(conn, key))
                .collect::<Result<Vec<_>, _>>()
        })
        .await;
    let saved = match saved {
        Ok(saved) => saved,
        Err(error) => {
            tracing::warn!(%error, "could not read the saved model lists");
            vec![None; targets.len()]
        }
    };

    targets
        .into_iter()
        .zip(saved)
        .filter_map(
            |((driver, agent, key), bytes)| match serde_json::from_slice(&bytes?) {
                Ok(models) => Some((driver.as_ref(), agent, models)),
                Err(error) => {
                    tracing::warn!(%error, key, "ignoring an unreadable saved model list");
                    None
                }
            },
        )
        .collect()
}

/// Restores the saved lists and registers callbacks without yielding.
pub(crate) fn attach(
    store: &Store,
    drivers: &DriverRegistry,
    catalogs: &CatalogEvents,
    saved: SavedModels<'_>,
) {
    for (driver, agent, models) in saved {
        driver.restore_models(agent.as_deref(), models);
    }

    for driver in drivers.iter() {
        let kind = driver.kind();
        let store = store.clone();
        let saved_to = catalogs.clone();
        driver.save_models_with(Arc::new(move |agent, models| {
            // The driver already answers with the new list (it calls this
            // only when the list changed): say so, whether or not it can be
            // saved.
            saved_to.announce(Catalog::Harnesses);
            let key = kv_key(kind, agent);
            let value = match serde_json::to_vec(models) {
                Ok(value) => value,
                Err(error) => {
                    tracing::warn!(%error, key, "could not encode a model list");
                    return;
                }
            };
            if let Err(error) = store.try_write_nowait(WriteCmd::PutKv {
                key: key.clone(),
                value,
            }) {
                tracing::warn!(%error, key, "could not queue a model list for saving");
            }
        }));
        // Anything else `list_harnesses` would now answer differently (an ACP
        // agent's learned capabilities and offers, Codex's refreshed models).
        let changed_to = catalogs.clone();
        driver.on_list_changed(Arc::new(move || changed_to.announce(Catalog::Harnesses)));
    }
}
