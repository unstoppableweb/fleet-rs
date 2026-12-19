use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::OperationId;
use fleet_core::capabilities::SelectValueInfo;
use fleet_harness::spi::{SelectTemplate, SelectTemplateSource};
use fleet_proc::{Child, EnvPolicy, ShutdownLadder, SpawnSpec, StdioMode, Supervisor};
use parking_lot::Mutex;
use serde::{Deserialize, Deserializer};
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncReadExt as _;
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::driver::Changed;
use crate::{AcpAgentConfig, checked_fleet_home, private_level};

type Key = (CompactString, [u8; 32]);
const WORKERS: usize = 2;
const QUEUE: usize = 32;
const LADDER: ShutdownLadder = ShutdownLadder {
    grace_stdin: Duration::ZERO,
    grace_term: Duration::from_millis(100),
    grace_kill: Duration::from_millis(500),
};

fn key(agent: &AcpAgentConfig) -> Option<Key> {
    let command = agent.catalog_command.as_ref()?;
    if agent.require_model || !command.is_absolute() {
        return None;
    }
    let mut hash = Sha256::new();
    let mut field = |bytes: &[u8]| {
        hash.update(bytes.len().to_be_bytes());
        hash.update(bytes);
    };
    field(command.as_os_str().as_encoded_bytes());
    field(agent.version.as_bytes());
    field(agent.catalog_home.as_ref()?.as_os_str().as_encoded_bytes());
    for arg in &agent.catalog_args {
        field(arg.as_bytes());
    }
    Some((agent.id.clone(), hash.finalize().into()))
}

#[derive(Debug, Default)]
struct Entry {
    templates: Vec<SelectTemplate>,
    retry: Option<Instant>,
    failures: usize,
}

#[derive(Debug, Default)]
struct Cleanup {
    agents: Mutex<HashSet<CompactString>>,
    tasks: TaskTracker,
}

impl Cleanup {
    fn defer(
        self: &Arc<Self>,
        agent: CompactString,
        finish: impl Future<Output = bool> + Send + 'static,
    ) {
        self.agents.lock().insert(agent.clone());
        let cleanup = self.clone();
        self.tasks.spawn(async move {
            if finish.await {
                cleanup.agents.lock().remove(&agent);
            } else {
                tracing::warn!(%agent, "ACP catalog reap unconfirmed; discovery disabled for agent");
            }
        });
    }
}

#[derive(Debug)]
pub(crate) struct Catalog {
    supervisor: Supervisor,
    entries: Arc<Mutex<HashMap<Key, Entry>>>,
    slots: Arc<Semaphore>,
    stop: CancellationToken,
    cutoff: Mutex<Option<Instant>>,
    tasks: TaskTracker,
    cleanup: Arc<Cleanup>,
}

impl Catalog {
    pub(crate) fn new(supervisor: Supervisor) -> Self {
        Self {
            supervisor,
            entries: Arc::default(),
            slots: Arc::new(Semaphore::new(WORKERS)),
            stop: CancellationToken::new(),
            cutoff: Mutex::default(),
            tasks: TaskTracker::new(),
            cleanup: Arc::default(),
        }
    }

    pub(crate) fn task_count(&self) -> usize {
        self.tasks.len() + self.cleanup.tasks.len()
    }

    pub(crate) fn get(&self, agent: &AcpAgentConfig) -> Option<Vec<SelectTemplate>> {
        let key = key(agent)?;
        Some(self.entries.lock().get(&key)?.templates.clone())
    }

    pub(crate) fn warm(&self, agent: &Arc<AcpAgentConfig>, changed: Arc<Changed>) {
        let supervisor = self.supervisor.clone();
        self.warm_with(agent, changed, move |spec| supervisor.spawn(spec).ok());
    }

    fn warm_with(
        &self,
        agent: &Arc<AcpAgentConfig>,
        changed: Arc<Changed>,
        spawn: impl FnOnce(SpawnSpec) -> Option<Child> + Send + 'static,
    ) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let Some(key) = key(agent) else { return };
        let mut entries = self.entries.lock();
        if self.tasks.is_closed()
            || self.task_count() >= WORKERS + QUEUE
            || self.cleanup.agents.lock().contains(&agent.id)
        {
            return;
        }
        if let Some(entry) = entries.get(&key)
            && entry.retry.is_none_or(|at| at > Instant::now())
        {
            return;
        }
        entries.entry(key.clone()).or_default().retry = None;
        let cache = self.entries.clone();
        let slots = self.slots.clone();
        let stop = self.stop.clone();
        let cleanup = self.cleanup.clone();
        let agent = agent.clone();
        let worker = async move {
            let Ok(_slot) = slots.acquire().await else {
                return;
            };
            let reply = probe(agent, spawn, stop, cleanup).await;
            let mut entries = cache.lock();
            let Some(entry) = entries.get_mut(&key) else {
                return;
            };
            let delay = if reply.is_some() {
                entry.failures = 0;
                300
            } else {
                let delay = [60, 120, 240, 300][entry.failures];
                entry.failures = (entry.failures + 1).min(3);
                delay
            };
            entry.retry = Some(Instant::now() + Duration::from_secs(delay));
            let templates = reply.unwrap_or_default();
            if entry.templates != templates {
                entry.templates = templates;
                drop(entries);
                changed.notify();
            }
        };
        self.tasks.spawn_on(worker, &handle);
    }

    pub(crate) fn close(&self, cutoff: Instant) -> Instant {
        let mut entries = self.entries.lock();
        let mut deadline = self.cutoff.lock();
        let cutoff = deadline.map_or(cutoff, |old| old.min(cutoff));
        *deadline = Some(cutoff);
        self.tasks.close();
        entries.clear();
        self.slots.close();
        self.stop.cancel();
        cutoff
    }

    pub(crate) async fn shutdown(&self) {
        let deadline = self.close(Instant::now() + Duration::from_secs(1));
        let join = async {
            self.tasks.wait().await;
            self.cleanup.tasks.close();
            self.cleanup.tasks.wait().await;
        };
        if timeout_at(deadline, join).await.is_err() {
            tracing::warn!("ACP catalog cleanup still supervised at shutdown cutoff");
        }
    }
}

impl Drop for Catalog {
    fn drop(&mut self) {
        self.close(Instant::now());
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn create(home: &Path) -> Option<Self> {
        let mut dir = checked_fleet_home(home).ok()?;
        for level in ["acp", "catalog"] {
            dir.push(level);
            private_level(&dir).ok()?;
        }
        dir.push(OperationId::new().to_string());
        let builder = &mut std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(builder, 0o700);
        builder.create(&dir).ok()?;
        let home = Self(dir);
        #[cfg(unix)]
        crate::plugin_dir::clear_acl(&home.0).ok()?;
        private_level(&home.0).ok()?;
        Some(home)
    }

    async fn remove(self) {
        let _ = tokio::task::spawn_blocking(move || drop(self)).await;
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            tracing::warn!(%error, "could not remove ACP catalog scratch home");
        }
    }
}

async fn confirm_reap(child: Child, home: Scratch) -> bool {
    let reaped = child.reap_notification();
    drop(child);
    let confirmed = reaped.await.is_some();
    home.remove().await;
    confirmed
}

async fn probe(
    agent: Arc<AcpAgentConfig>,
    spawn: impl FnOnce(SpawnSpec) -> Option<Child> + Send + 'static,
    stop: CancellationToken,
    cleanup: Arc<Cleanup>,
) -> Option<Vec<SelectTemplate>> {
    let deadline = Instant::now() + Duration::from_secs(3);
    let cancel = stop.clone();
    let id = agent.id.clone();
    let mut setup = tokio::task::spawn_blocking(move || {
        let home = Scratch::create(agent.catalog_home.as_deref()?)?;
        let spec = SpawnSpec::new(agent.catalog_command.as_ref()?)
            .args(&agent.catalog_args)
            .arg("--fleet-catalog-v1")
            .arg(agent.id.as_str())
            .env(EnvPolicy::clean().set("HOME", &home.0))
            .cwd(&home.0)
            .stdin(StdioMode::Null)
            .stderr(StdioMode::Null)
            .label("acp-catalog");
        if cancel.is_cancelled() || Instant::now() >= deadline {
            return None;
        }
        Some((spawn(spec)?, home))
    });
    let started = tokio::select! {
        () = stop.cancelled() => None,
        result = timeout_at(deadline, &mut setup) => result.ok(),
    };
    let Some(started) = started else {
        setup.abort();
        cleanup.defer(id, async move {
            let Ok(Some((child, home))) = setup.await else {
                return true;
            };
            let _ = child.shutdown(LADDER).await;
            confirm_reap(child, home).await
        });
        return None;
    };
    let (mut child, home) = started.ok()??;
    let reply = tokio::select! {
        () = stop.cancelled() => None,
        result = timeout_at(deadline, read(&mut child)) => result.ok().flatten(),
    };
    if child.shutdown(LADDER).await.is_err() {
        cleanup.defer(id, confirm_reap(child, home));
        return None;
    }
    home.remove().await;
    reply.filter(|_| !stop.is_cancelled() && Instant::now() < deadline)
}

async fn read(child: &mut Child) -> Option<Vec<SelectTemplate>> {
    const LIMIT: usize = 256 * 1024;
    let mut bytes = Vec::new();
    child
        .take_stdout()?
        .take(LIMIT as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    if bytes.len() > LIMIT || !child.wait().await.ok()?.success() {
        return None;
    }
    parse(&bytes)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Document {
    version: u8,
    config_options: Vec<Selector>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Selector {
    id: String,
    name: String,
    category: String,
    r#type: String,
    current_value: Option<String>,
    #[serde(default, deserialize_with = "present")]
    options_source: Option<String>,
    #[serde(default, deserialize_with = "present")]
    options: Option<Vec<Choice>>,
}

fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    input: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(input).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Choice {
    value: String,
    name: String,
}

fn parse(bytes: &[u8]) -> Option<Vec<SelectTemplate>> {
    let doc: Document = serde_json::from_slice(bytes).ok()?;
    if doc.version != 1 || doc.config_options.len() > 8 {
        return None;
    }
    let valid = |text: &str| text.len() <= 256 && !text.trim().is_empty();
    let mut ids = HashSet::new();
    let mut templates = Vec::new();
    for option in doc.config_options {
        let (id, name, current_value) = (option.id, option.name, option.current_value);
        if !valid(&id)
            || !valid(&name)
            || !ids.insert(id.clone())
            || option.r#type != "select"
            || !matches!(option.category.as_str(), "model" | "thought_level")
            || matches!(
                id.as_str(),
                "model" | "effort" | "thought_level" | "mode" | "permission_mode"
            )
            || current_value
                .as_ref()
                .is_some_and(|value| value.len() > 256)
        {
            return None;
        }
        let source = match (option.options_source.as_deref(), option.options) {
            (Some("route_models"), None) => SelectTemplateSource::RouteModels,
            (None, Some(choices)) if (1..=32).contains(&choices.len()) => {
                let mut seen = HashSet::new();
                let mut values = Vec::new();
                for Choice { value, name } in choices {
                    if !valid(&value) || !valid(&name) || !seen.insert(value.clone()) {
                        return None;
                    }
                    values.push(SelectValueInfo { id: value, name });
                }
                SelectTemplateSource::Static(values)
            }
            _ => return None,
        };
        templates.push(SelectTemplate {
            id,
            name,
            current_value,
            source,
        });
    }
    Some(templates)
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;
    use tokio::time::advance;

    fn fixture() -> (crate::test_tempdir::TempDir, Arc<AcpAgentConfig>, Catalog) {
        let home = crate::test_tempdir::tempdir().expect("create catalog test home");
        let mut agent = AcpAgentConfig::new("test", "unused");
        agent.catalog_command = Some("/usr/bin/false".into());
        agent.catalog_home = Some(home.path().into());
        (home, Arc::new(agent), Catalog::new(Supervisor::new()))
    }

    async fn until(mut done: impl FnMut() -> bool, message: &str) {
        let limit = std::time::Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(std::time::Instant::now() < limit, "{message}");
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn setup_deadline() {
        for cancel in [false, true] {
            let (home, agent, catalog) = fixture();
            let supervisor = catalog.supervisor.clone();
            let (ready, started) = oneshot::channel();
            let (release, gate) = oneshot::channel();
            catalog.warm_with(&agent, Arc::default(), move |_| {
                let spec = SpawnSpec::new("/bin/cat").env(EnvPolicy::clean());
                let child = supervisor.spawn(spec).unwrap();
                ready.send(()).unwrap();
                gate.blocking_recv().ok()?;
                Some(child)
            });
            until(|| !started.is_empty(), "spawn not reached").await;
            if cancel {
                catalog.close(Instant::now() + Duration::from_secs(1));
            } else {
                advance(Duration::from_millis(3_001)).await;
            }
            until(|| catalog.tasks.is_empty(), "setup held a worker").await;
            assert_eq!(catalog.supervisor.live_count(), 1);
            release.send(()).unwrap();
            let path = home.path().join("acp/catalog");
            until(
                || std::fs::read_dir(&path).unwrap().next().is_none(),
                "late home leaked",
            )
            .await;
            assert_eq!(catalog.supervisor.live_count(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn failed_setup_releases_home() {
        let (home, agent, catalog) = fixture();
        catalog.warm_with(&agent, Arc::default(), |_| panic!("injected spawn unwind"));
        until(|| catalog.tasks.is_empty(), "spawn did not unwind").await;
        let path = home.path().join("acp/catalog");
        assert!(
            std::fs::read_dir(path).unwrap().next().is_none(),
            "failed setup leaked its home"
        );
    }

    #[test]
    fn delayed_reap() {
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
        };
        let reaper = runtime();
        let (home, agent, catalog) = fixture();
        let supervisor = catalog.supervisor.clone();
        let handle = reaper.handle().clone();
        let workers = runtime();
        workers.block_on(async {
            let (ready, started) = oneshot::channel();
            catalog.warm_with(&agent, Arc::default(), move |spec| {
                let _entered = handle.enter();
                let child = supervisor.spawn(spec).unwrap();
                ready.send(()).unwrap();
                Some(child)
            });
            until(|| !started.is_empty(), "spawn not reached").await;
            let deadline = Instant::now() + Duration::from_secs(5);
            let permits = timeout_at(deadline, catalog.slots.acquire_many(2))
                .await
                .expect("late reap held a worker")
                .unwrap();
            drop(permits);
            assert_eq!(catalog.tasks.len(), 0, "late reap held a worker");
            let path = home.path().join("acp/catalog");
            assert_eq!(
                std::fs::read_dir(path).unwrap().count(),
                1,
                "home removed before reap"
            );
            advance(Duration::from_secs(60)).await;
            catalog.warm(&agent, Arc::default());
            assert_eq!(catalog.tasks.len(), 0, "restarted before confirmed reap");
        });
        reaper.block_on(until(
            || catalog.supervisor.live_count() == 0,
            "reap not delivered",
        ));
        workers.block_on(async {
            let path = home.path().join("acp/catalog");
            until(
                || std::fs::read_dir(&path).unwrap().next().is_none(),
                "late cleanup missed",
            )
            .await;
            until(
                || {
                    catalog.warm(&agent, Arc::default());
                    !catalog.tasks.is_empty()
                },
                "retry blocked after reap",
            )
            .await;
            until(|| catalog.tasks.is_empty(), "retry did not finish").await;
            assert_eq!(catalog.supervisor.spawned_total(), 2);
        });
    }
}
