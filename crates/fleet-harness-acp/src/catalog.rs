use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::OperationId;
use fleet_core::capabilities::SelectValueInfo;
use fleet_harness::spi::{SelectTemplate, SelectTemplateSource};
use fleet_proc::{EnvPolicy, ShutdownLadder, SpawnSpec, StdioMode, Supervisor};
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

#[derive(Debug)]
pub(crate) struct Catalog {
    supervisor: Supervisor,
    entries: Arc<Mutex<HashMap<Key, Entry>>>,
    slots: Arc<Semaphore>,
    stop: CancellationToken,
    cutoff: Mutex<Option<Instant>>,
    pub(crate) tasks: TaskTracker,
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
        }
    }

    pub(crate) fn get(&self, agent: &AcpAgentConfig) -> Option<Vec<SelectTemplate>> {
        let key = key(agent)?;
        Some(self.entries.lock().get(&key)?.templates.clone())
    }

    pub(crate) fn warm(&self, agent: &Arc<AcpAgentConfig>, changed: Arc<Changed>) {
        let Some(key) = key(agent) else { return };
        let mut entries = self.entries.lock();
        if self.tasks.is_closed() || self.tasks.len() >= WORKERS + QUEUE {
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
        let supervisor = self.supervisor.clone();
        let agent = agent.clone();
        self.tasks.spawn(async move {
            let Ok(_slot) = slots.acquire().await else {
                return;
            };
            let reply = probe(agent, supervisor, stop).await;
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
        });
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
        if timeout_at(deadline, self.tasks.wait()).await.is_err() {
            tracing::warn!("ACP catalog cleanup still supervised at shutdown cutoff");
        }
    }
}

impl Drop for Catalog {
    fn drop(&mut self) {
        self.close(Instant::now());
    }
}

async fn probe(
    agent: Arc<AcpAgentConfig>,
    supervisor: Supervisor,
    stop: CancellationToken,
) -> Option<Vec<SelectTemplate>> {
    let deadline = Instant::now() + Duration::from_secs(3);
    let cancel = stop.clone();
    let (dir, child) = tokio::task::spawn_blocking(move || {
        let mut dir = checked_fleet_home(agent.catalog_home.as_ref()?).ok()?;
        for level in ["acp", "catalog", &OperationId::new().to_string()] {
            dir.push(level);
            private_level(&dir).ok()?;
        }
        let spec = SpawnSpec::new(agent.catalog_command.as_ref()?)
            .args(&agent.catalog_args)
            .arg("--fleet-catalog-v1")
            .arg(agent.id.as_str())
            .env(EnvPolicy::clean().set("HOME", &dir))
            .cwd(&dir)
            .stdin(StdioMode::Null)
            .stderr(StdioMode::Null)
            .label("acp-catalog");
        let child = if cancel.is_cancelled() || Instant::now() >= deadline {
            None
        } else {
            supervisor.spawn(spec).ok()
        };
        Some((dir, child))
    })
    .await
    .ok()??;
    let reply = if let Some(mut child) = child {
        let result = tokio::select! {
            () = stop.cancelled() => None,
            result = timeout_at(deadline, read(&mut child)) => result.ok().flatten(),
        };
        let ladder = ShutdownLadder {
            grace_stdin: Duration::ZERO,
            grace_term: Duration::from_millis(100),
            grace_kill: Duration::from_millis(500),
        };
        if child.shutdown(ladder).await.is_err() {
            let _ = child.wait().await;
        }
        result
    } else {
        None
    };
    let _ = tokio::fs::remove_dir_all(dir).await;
    reply
}

async fn read(child: &mut fleet_proc::Child) -> Option<Vec<SelectTemplate>> {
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
