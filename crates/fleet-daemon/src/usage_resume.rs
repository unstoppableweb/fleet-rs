//! Whether a turn that fails on a usage or rate limit gets a resume
//! scheduled (`ScheduledBy::UsageLimit`); absent means on.

use fleet_protocol::{Catalog, UsageResumeInfo};
use fleet_store::{Store, WriteCmd, kv};
use parking_lot::Mutex;

use crate::{
    catalog_events::CatalogEvents,
    error::{ServiceError, ServiceResult},
};

const KEY: &str = "daemon.auto_resume_usage_limit";

/// The stored choice, read once at start and kept in memory.
#[derive(Debug)]
pub struct UsageResumeService {
    store: Store,
    stored: Mutex<Option<bool>>,
    writing: tokio::sync::Mutex<()>,
    catalogs: CatalogEvents,
}

impl UsageResumeService {
    pub(crate) async fn open(store: Store, catalogs: CatalogEvents) -> Self {
        let stored = match store.read(|conn| kv::get(conn, KEY)).await {
            Ok(Some(bytes)) => match serde_json::from_slice(&bytes) {
                Ok(value) => Some(value),
                Err(error) => {
                    tracing::warn!(%error, "ignoring an unreadable usage-resume choice");
                    None
                }
            },
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(%error, "could not read the usage-resume choice");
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

    /// Whether a usage-limit failure schedules a resume now.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.stored.lock().unwrap_or(true)
    }

    /// The choice in force and whether it is stored.
    #[must_use]
    pub fn info(&self) -> UsageResumeInfo {
        let stored = *self.stored.lock();
        UsageResumeInfo {
            enabled: stored.unwrap_or(true),
            stored: stored.is_some(),
        }
    }

    /// Stores the choice, or forgets it to restore the default.
    pub async fn set(&self, value: Option<bool>) -> ServiceResult<UsageResumeInfo> {
        let _writing = self.writing.lock().await;
        let cmd = match value {
            Some(value) => WriteCmd::PutKv {
                key: KEY.to_owned(),
                value: serde_json::to_vec(&value).map_err(|e| {
                    ServiceError::internal(format!("encode usage-resume choice: {e}"))
                })?,
            },
            None => WriteCmd::DeleteKv(KEY.to_owned()),
        };
        self.store.write(cmd).await?;
        if std::mem::replace(&mut *self.stored.lock(), value) != value {
            self.catalogs.announce(Catalog::UsageResume);
        }
        Ok(self.info())
    }
}
