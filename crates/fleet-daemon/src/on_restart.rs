//! The stored restart policy; absent means automatic resume.

use fleet_core::model::OnRestart;
use fleet_protocol::{Catalog, response::OnRestartInfo};
use fleet_store::{Store, WriteCmd, kv};
use parking_lot::Mutex;

use crate::{
    catalog_events::CatalogEvents,
    error::{ServiceError, ServiceResult},
};

const KEY: &str = "daemon.on_restart";

#[derive(Debug)]
pub struct OnRestartService {
    store: Store,
    stored: Mutex<Option<OnRestart>>,
    writing: tokio::sync::Mutex<()>,
    catalogs: CatalogEvents,
}

impl OnRestartService {
    pub(crate) async fn open(store: Store, catalogs: CatalogEvents) -> Self {
        let stored = match store.read(|conn| kv::get(conn, KEY)).await {
            Ok(Some(bytes)) => match serde_json::from_slice(&bytes) {
                Ok(value) => Some(value),
                Err(error) => {
                    tracing::warn!(%error, "ignoring unreadable restart policy");
                    None
                }
            },
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(%error, "could not read restart policy");
                None
            }
        };
        Self {
            store,
            stored: Mutex::new(stored),
            writing: tokio::sync::Mutex::new(()),
            catalogs,
        }
    }

    #[must_use]
    pub fn info(&self) -> OnRestartInfo {
        let stored = *self.stored.lock();
        OnRestartInfo {
            on_restart: stored.unwrap_or_default(),
            stored: stored.is_some(),
        }
    }

    /// Stores the policy, or forgets it to restore the default.
    pub async fn set(&self, value: Option<OnRestart>) -> ServiceResult<OnRestartInfo> {
        let _writing = self.writing.lock().await;
        let cmd = match value {
            Some(value) => WriteCmd::PutKv {
                key: KEY.to_owned(),
                value: serde_json::to_vec(&value)
                    .map_err(|e| ServiceError::internal(format!("encode restart policy: {e}")))?,
            },
            None => WriteCmd::DeleteKv(KEY.to_owned()),
        };
        self.store.write(cmd).await?;
        if std::mem::replace(&mut *self.stored.lock(), value) != value {
            self.catalogs.announce(Catalog::OnRestart);
        }
        Ok(self.info())
    }
}
