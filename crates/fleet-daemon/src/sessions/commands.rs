//! A session's skills and commands: what its composer's `/` menu lists.
//!
//! # Where the list comes from
//!
//! The harness reports its list (`HarnessEvent::Commands`): Claude Code's
//! `initialize` answer and `commands_changed`, Codex's `skills/list`, an ACP
//! `available_commands_update`. A live session keeps the latest report in
//! [`Live::commands`](super::index::Live); that is all the state a session
//! costs. Sessions that have no report of their own (just opened, or parked:
//! a parked session costs no memory, see the index docs) use the **shared
//! cache**: the most recent report of any session of the same harness, agent
//! and working directory, bounded to [`CACHE_ENTRIES`] lists. Antigravity
//! also requires the same plugin roots and disabled skills. A user opening
//! a session they parked yesterday, or creating a second tab in a worktree,
//! sees the menu at once instead of waiting for a harness process.
//!
//! # What a client sees
//!
//! [`Env::commands_of`] lays the session's plugin selection over the report
//! (`CommandReport::through_plugins`): a skill switched off is gone and a
//! plugin switched on is there *before* the harness has applied either (that
//! happens at the next turn boundary). The result is stamped with a
//! daemon-wide increasing revision and served by `get_session_commands`,
//! carried by `open_session`, and pushed as a `session_commands` event to the
//! subscriptions that asked for it.
//!
//! # When it is pushed
//!
//! On a harness report and on a plugin change, **for a session somebody
//! watches**: [`Env::commands_changed`] does nothing unless a subscription
//! lists the session and asked for command sets (`include_commands`), so a
//! catalog change over thousands of sessions costs no store reads for the
//! ones nobody has open. Those are computed when asked (`open_session`,
//! `get_session_commands`), from the state at that moment; a subscription
//! registers before its snapshot is read, so no change falls between the two.
//! For the watched ones it coalesces: at most one computation runs per
//! session, any number of triggers while it runs cost one more pass, and at
//! most [`MAX_COMPUTATIONS`] run at once across all sessions. Nothing polls.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::commands::{CommandReport, SessionCommands};
use fleet_core::model::{HarnessKind, Session};
use fleet_core::plugins::PluginEntry;
use fleet_protocol::event::EventBody;
use parking_lot::Mutex;
use tokio::sync::Semaphore;

use super::env::Env;
use super::index::Live;
use crate::error::ServiceResult;
use crate::plugins::Target;

/// Lists the shared cache remembers (one per harness, agent, directory and
/// plugin state).
const CACHE_ENTRIES: usize = 256;

/// Most command computations (a store read or two each) running at once.
const MAX_COMPUTATIONS: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    kind: HarnessKind,
    agent: Option<CompactString>,
    cwd: PathBuf,
    /// Whether the harness behind the list loads plugins. A harness that
    /// does not (a Codex thread without a plugin selection) is not shown the
    /// ambient plugin skills of a sibling that does, nor reported as loaded
    /// because of them.
    plugins: bool,
    command_selection: Option<[u8; 32]>,
}

impl CacheKey {
    fn of(session: &Session, plugins: bool, command_selection: Option<[u8; 32]>) -> Self {
        Self {
            kind: session.harness.kind,
            agent: session.harness.agent.clone(),
            cwd: session.cwd.clone(),
            plugins,
            command_selection,
        }
    }
}

/// The shared cache: the latest report per [`CacheKey`], least recently
/// touched out first.
#[derive(Debug, Default)]
struct Cache {
    entries: HashMap<CacheKey, (u64, Arc<CommandReport>)>,
    tick: u64,
}

impl Cache {
    fn get(&mut self, key: &CacheKey) -> Option<Arc<CommandReport>> {
        self.tick += 1;
        let tick = self.tick;
        let (touched, report) = self.entries.get_mut(key)?;
        *touched = tick;
        Some(Arc::clone(report))
    }

    fn put(&mut self, key: CacheKey, report: Arc<CommandReport>) {
        self.tick += 1;
        if !self.entries.contains_key(&key)
            && self.entries.len() >= CACHE_ENTRIES
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (touched, _))| *touched)
                .map(|(key, _)| key.clone())
        {
            // A scan of at most `CACHE_ENTRIES` entries, only when a new
            // key arrives at a full cache.
            self.entries.remove(&oldest);
        }
        self.entries.insert(key, (self.tick, report));
    }
}

/// Daemon-wide command state: the shared cache, the revision counter and the
/// set of sessions with a computation in flight.
#[derive(Debug)]
pub(super) struct CommandHub {
    cache: Mutex<Cache>,
    /// Sessions being computed; the value says another pass is wanted.
    /// Entries live only while a worker runs, so this is empty at rest.
    workers: Mutex<HashMap<SessionId, bool>>,
    /// Bounds the computations running at once.
    permits: Semaphore,
    rev: AtomicU64,
}

impl Default for CommandHub {
    fn default() -> Self {
        Self {
            cache: Mutex::default(),
            workers: Mutex::default(),
            permits: Semaphore::new(MAX_COMPUTATIONS),
            rev: AtomicU64::new(0),
        }
    }
}

impl CommandHub {
    fn next_rev(&self) -> u64 {
        self.rev.fetch_add(1, Ordering::AcqRel) + 1
    }
}

impl Env {
    /// Records the report of a live session's harness: it replaces the
    /// session's own list and becomes the shared one for its directory.
    pub(super) fn record_commands(self: &Arc<Self>, live: &Live, report: CommandReport) {
        let report = Arc::new(report);
        *live.commands.lock() = Some(Arc::clone(&report));
        let (id, key) = {
            let session = live.row.lock();
            let plugins = live.plugins.loads_plugins.load(Ordering::Acquire);
            (
                session.id,
                CacheKey::of(&session, plugins, live.plugins.command_selection),
            )
        };
        self.commands.cache.lock().put(key, report);
        self.commands_changed(id);
    }

    /// The commands of `id` as a client sees them, with a fresh revision.
    ///
    /// The revision is taken **before** anything is read, so revision order is
    /// start order and a computation that starts later has read state at least
    /// as new as one that started earlier. Taken after, a slow snapshot that
    /// read old state could finish second and outrank the newer computation of
    /// the worker, and a client keeping the highest revision would keep the
    /// stale list.
    pub(super) async fn commands_of(&self, id: SessionId) -> ServiceResult<SessionCommands> {
        let rev = self.commands.next_rev();
        let live = self.index.live(id);
        let session = match &live {
            // Never the target of a handoff that is not committed yet.
            Some(live) => live.shown_row(),
            None => self.get_session(id).await?,
        };
        let own = live.as_ref().and_then(|l| l.commands.lock().clone());
        let driver = self.drivers.get(session.harness.kind);
        let agent = session.harness.agent.as_deref();
        // The selection only matters to a harness that loads plugins at all,
        // and then only when it enables something or the list has namespaced
        // entries a catalog plugin could own.
        let plugin_capable = driver.is_some_and(|d| d.capabilities(agent).plugins);
        let record = if plugin_capable {
            Some(
                self.deps
                    .plugins
                    .session_selection(id)
                    .await?
                    .unwrap_or_default(),
            )
        } else {
            None
        };
        let target = Target::for_harness(&session.harness);
        let mut catalog = None;
        // Live reports are keyed by the roots that loaded. A parked session
        // looks up the key it would have opened with.
        let (loads_plugins, command_selection) = match &live {
            Some(live) => (
                live.plugins.loads_plugins.load(Ordering::Acquire),
                live.plugins.command_selection,
            ),
            None => match &record {
                Some(record) if !record.selection.enabled.is_empty() => {
                    let compatible = self.command_catalog(target).await?;
                    let loads = compatible
                        .iter()
                        .any(|entry| record.selection.is_enabled(&entry.name));
                    let command_selection =
                        target.command_selection(&record.selection, compatible.iter());
                    catalog = Some(compatible);
                    (loads, command_selection)
                }
                _ => (false, None),
            },
        };
        let shared = match own {
            Some(own) => Some(own),
            None => self.commands.cache.lock().get(&CacheKey::of(
                &session,
                loads_plugins,
                command_selection,
            )),
        };
        let loaded = shared.is_some();
        let report = shared.unwrap_or_else(|| {
            let syntax = driver.map(|d| d.command_syntax(agent)).unwrap_or_default();
            Arc::new(CommandReport::new(syntax, []))
        });
        let namespaced = report.commands.iter().any(|c| c.namespace().is_some());
        let report = match record {
            Some(record)
                if target.layout != fleet_plugins::Layout::Agy
                    && (!record.selection.enabled.is_empty() || namespaced) =>
            {
                let catalog = match catalog {
                    Some(catalog) => catalog,
                    None => self.command_catalog(target).await?,
                };
                Arc::new(report.through_plugins(&record.selection, &catalog))
            }
            _ => report,
        };

        Ok(SessionCommands {
            session: id,
            project: session.project_id,
            rev,
            loaded,
            syntax: report.syntax,
            commands: report.commands.clone(),
            truncated: report.truncated,
        })
    }

    async fn command_catalog(&self, target: Target) -> ServiceResult<Vec<PluginEntry>> {
        let mut catalog = self.deps.plugins.list().await?;
        catalog.retain(|entry| target.layout_for(entry).is_some());
        Ok(catalog)
    }

    /// Recomputes `id`'s commands and pushes them to the subscriptions that
    /// asked. Returns at once; see the module docs for the coalescing.
    pub(super) fn commands_changed(self: &Arc<Self>, id: SessionId) {
        // Nobody listening: the next `open_session` or `get_session_commands`
        // computes it from the then-current state.
        if !self.bus().watches_commands(id) {
            return;
        }
        {
            let mut workers = self.commands.workers.lock();
            if let Some(again) = workers.get_mut(&id) {
                *again = true;
                return;
            }
            workers.insert(id, false);
        }
        let env = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                if !env.is_closing() {
                    // Waits its turn behind the other computations; the
                    // semaphore lives as long as the hub, so it is never
                    // closed.
                    let _turn = env.commands.permits.acquire().await;
                    match env.commands_of(id).await {
                        Ok(set) => env.bus().publish(EventBody::SessionCommands(set)),
                        // A session that is gone (removed while we waited) has
                        // nobody to tell.
                        Err(e) => {
                            tracing::debug!(session = %id, error = %e.message, "commands not computed");
                        }
                    }
                }
                let mut workers = env.commands.workers.lock();
                match workers.get_mut(&id) {
                    Some(again) if *again && !env.is_closing() => *again = false,
                    _ => {
                        workers.remove(&id);
                        return;
                    }
                }
            }
        });
    }

    /// `commands_of`, as the public facade needs it.
    pub(super) async fn session_commands(
        self: &Arc<Self>,
        id: SessionId,
    ) -> ServiceResult<SessionCommands> {
        self.commands_of(id).await
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::commands::{CommandInfo, CommandKind, CommandSyntax};

    use super::*;

    fn key(n: usize) -> CacheKey {
        CacheKey {
            kind: HarnessKind::Fake,
            agent: None,
            cwd: PathBuf::from(format!("/w/{n}")),
            plugins: false,
            command_selection: None,
        }
    }

    fn report(name: &str) -> Arc<CommandReport> {
        Arc::new(CommandReport::new(
            CommandSyntax::Slash,
            [CommandInfo::new(name, CommandKind::Command)],
        ))
    }

    #[test]
    fn the_cache_is_bounded_and_forgets_the_least_recently_touched_key() {
        let mut cache = Cache::default();
        for n in 0..CACHE_ENTRIES {
            cache.put(key(n), report("a"));
        }
        // Touch 0 so 1 is now the oldest.
        assert!(cache.get(&key(0)).is_some());
        cache.put(key(CACHE_ENTRIES), report("b"));
        assert_eq!(cache.entries.len(), CACHE_ENTRIES);
        assert!(cache.get(&key(0)).is_some(), "recently touched stays");
        assert!(cache.get(&key(1)).is_none(), "the oldest went");
        assert!(cache.get(&key(CACHE_ENTRIES)).is_some());
        // Replacing a key never evicts another.
        cache.put(key(5), report("c"));
        assert_eq!(cache.entries.len(), CACHE_ENTRIES);
        assert_eq!(cache.get(&key(5)).unwrap().commands[0].name, "c");
    }

    #[test]
    fn a_list_belongs_to_a_harness_an_agent_and_a_directory() {
        let mut cache = Cache::default();
        let base = key(1);
        cache.put(base.clone(), report("a"));
        let with_agent = CacheKey {
            agent: Some("fake:commands=1".into()),
            ..base.clone()
        };
        let other_family = CacheKey {
            kind: HarnessKind::Claude,
            ..base.clone()
        };
        // A list from a harness that loads plugins is not the list of one
        // that does not.
        let with_plugins = CacheKey {
            plugins: true,
            ..base.clone()
        };
        for different in [with_agent, other_family, with_plugins, key(2)] {
            assert!(cache.get(&different).is_none(), "{different:?}");
        }
        assert!(cache.get(&base).is_some());
    }

    #[test]
    fn a_miss_changes_nothing() {
        let mut cache = Cache::default();
        cache.put(key(1), report("a"));
        assert!(cache.get(&key(9)).is_none());
        assert_eq!(cache.entries.len(), 1);
        assert_eq!(cache.get(&key(1)).unwrap().commands[0].name, "a");
    }
}
