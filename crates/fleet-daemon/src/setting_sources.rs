//! Where Claude Code sessions read settings, memory (`CLAUDE.md`) and skills
//! from (`--setting-sources`; ARCHITECTURE section 7, "Claude Code adapter").
//!
//! The sources in force are, first match wins: the choice a client stored
//! (`set_claude_setting_sources`, kept in the `kv` table under
//! [`KV_KEY`]), else `config.toml`'s `[claude] setting_sources`, else none.
//! fleetd never writes `config.toml`; clearing the stored choice is how a
//! client goes back to it.
//!
//! The daemon resolves the sources once per launch ([`SettingSourcesService::
//! in_force`], a lock held for a copy) and hands them to the Claude driver in
//! the session's spec, so a change reaches every process started after it (a
//! new session, a resume, a restart, a delegate) and none that is running.

use fleet_core::setting_sources::SettingSources;
use fleet_protocol::{Catalog, ClaudeSettingSources, SettingSourcesOrigin};
use fleet_store::{Store, WriteCmd, kv};
use parking_lot::Mutex;

use crate::catalog_events::CatalogEvents;

use crate::error::{ServiceError, ServiceResult};

/// The `kv` key of the stored choice (JSON [`SettingSources`]).
pub const KV_KEY: &str = "claude.setting_sources";

/// The sources in force for a stored choice and a configured one, and why.
#[must_use]
pub fn resolve(
    stored: Option<SettingSources>,
    config: Option<SettingSources>,
) -> (SettingSources, SettingSourcesOrigin) {
    match (stored, config) {
        (Some(sources), _) => (sources, SettingSourcesOrigin::Stored),
        (None, Some(sources)) => (sources, SettingSourcesOrigin::Config),
        (None, None) => (SettingSources::NONE, SettingSourcesOrigin::Default),
    }
}

/// The stored choice, `config.toml`'s value, and what is in force.
#[derive(Debug)]
pub struct SettingSourcesService {
    store: Store,
    /// `[claude] setting_sources`; `None` when the key is absent.
    config: Option<SettingSources>,
    /// The stored choice, as last written.
    stored: Mutex<Option<SettingSources>>,
    /// One change at a time, so the row and `stored` agree when two clients
    /// set at once (the later write is the one kept in both).
    writing: tokio::sync::Mutex<()>,
    /// Where a change of the stored choice is announced.
    catalogs: CatalogEvents,
}

impl SettingSourcesService {
    /// Reads the stored choice (one `kv` lookup). One that cannot be read or
    /// parsed is logged and ignored: `config.toml` applies until a client
    /// stores a new one. Changes are announced on `bus`.
    pub async fn open(
        store: Store,
        config: Option<SettingSources>,
        catalogs: CatalogEvents,
    ) -> Self {
        let saved = store.read(|conn| kv::get(conn, KV_KEY)).await;
        let stored = match saved {
            Ok(Some(bytes)) => match serde_json::from_slice::<SettingSources>(&bytes) {
                Ok(sources) => Some(sources),
                Err(error) => {
                    tracing::warn!(%error, key = KV_KEY, "ignoring unreadable Claude setting sources");
                    None
                }
            },
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(%error, key = KV_KEY, "could not read the Claude setting sources");
                None
            }
        };
        Self {
            store,
            config,
            stored: Mutex::new(stored),
            writing: tokio::sync::Mutex::new(()),
            catalogs,
        }
    }

    /// The sources a Claude process started now gets.
    #[must_use]
    pub fn in_force(&self) -> SettingSources {
        resolve(*self.stored.lock(), self.config).0
    }

    /// What `get_claude_setting_sources` answers.
    #[must_use]
    pub fn info(&self) -> ClaudeSettingSources {
        let (sources, origin) = resolve(*self.stored.lock(), self.config);
        ClaudeSettingSources {
            sources,
            origin,
            config: self.config,
        }
    }

    /// Stores `sources` as the choice (`None`: forgets it, so `config.toml`
    /// applies again) and answers what is now in force. The row is written
    /// before the choice takes effect, so a choice that was answered survives
    /// a restart. Running sessions are not touched.
    ///
    /// # Errors
    ///
    /// The store could not write the row; nothing changed.
    pub async fn set(
        &self,
        sources: Option<SettingSources>,
    ) -> ServiceResult<ClaudeSettingSources> {
        let _writing = self.writing.lock().await;
        let cmd = match sources {
            Some(sources) => WriteCmd::PutKv {
                key: KV_KEY.to_owned(),
                value: serde_json::to_vec(&sources)
                    .map_err(|e| ServiceError::internal(format!("encode setting sources: {e}")))?,
            },
            None => WriteCmd::DeleteKv(KV_KEY.to_owned()),
        };
        self.store.write(cmd).await?;
        let before = std::mem::replace(&mut *self.stored.lock(), sources);
        let info = self.info();
        if before != sources {
            tracing::info!(
                sources = %info.sources,
                origin = ?info.origin,
                "Claude setting sources changed; they apply to Claude processes started from now on"
            );
            self.catalogs.announce(Catalog::ClaudeSettingSources);
        }
        Ok(info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(s: &str) -> SettingSources {
        s.parse().unwrap()
    }

    #[test]
    fn a_stored_choice_wins_over_the_config_which_wins_over_none() {
        let (stored, config) = (set("user"), set("project,local"));
        assert_eq!(
            resolve(Some(stored), Some(config)),
            (stored, SettingSourcesOrigin::Stored)
        );
        assert_eq!(
            resolve(None, Some(config)),
            (config, SettingSourcesOrigin::Config)
        );
        assert_eq!(
            resolve(None, None),
            (SettingSources::NONE, SettingSourcesOrigin::Default)
        );
        // Storing "none" is a choice: it beats a config that loads something.
        assert_eq!(
            resolve(Some(SettingSources::NONE), Some(config)),
            (SettingSources::NONE, SettingSourcesOrigin::Stored)
        );
        // A config that says "none" is still the config's.
        assert_eq!(
            resolve(None, Some(SettingSources::NONE)),
            (SettingSources::NONE, SettingSourcesOrigin::Config)
        );
    }
}
