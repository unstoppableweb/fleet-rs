use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant as WallInstant};

use compact_str::CompactString;
use fleet_core::OperationId;
use fleet_core::capabilities::SelectValueInfo;
use fleet_harness::spi::{SelectTemplate, SelectTemplateSource};
use fleet_proc::{Child, EnvPolicy, ExitKind, ShutdownLadder, SpawnSpec, StdioMode, Supervisor};
use parking_lot::Mutex;
use serde::{Deserialize, Deserializer};
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncReadExt as _;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::time::{Instant, timeout_at};
use tokio_util::task::task_tracker::TaskTrackerToken;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::AcpAgentConfig;
use crate::driver::Changed;
#[cfg(not(windows))]
use crate::{checked_fleet_home, private_level};

type Key = (CompactString, [u8; 32]);
const WORKERS: usize = 2;
const QUEUE: usize = 32;
pub(crate) const MAX_CHOICES: usize = 1024;
const HELPERS: usize = 8;
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const LADDER: ShutdownLadder = ShutdownLadder {
    grace_stdin: Duration::ZERO,
    grace_term: Duration::from_millis(100),
    grace_kill: Duration::from_millis(500),
};

fn key(agent: &AcpAgentConfig) -> Option<Key> {
    let command = agent.catalog_command.as_ref()?;
    if !command.is_absolute() {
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
    worker: Weak<TaskTrackerToken>,
    retry: Option<Instant>,
    failures: usize,
}

#[derive(Debug, Default)]
struct Cleanup {
    agents: Mutex<HashSet<CompactString>>,
    lifetimes: TaskTracker,
    #[cfg(all(test, unix))]
    before_spawn: Mutex<Option<tests::Gate>>,
    #[cfg(all(test, unix))]
    before_remove: Mutex<Option<tests::Gate>>,
}

struct Quarantine {
    cleanup: Arc<Cleanup>,
    agent: CompactString,
    unreaped: bool,
}

impl Drop for Quarantine {
    fn drop(&mut self) {
        if self.unreaped {
            tracing::warn!(agent = %self.agent, "ACP catalog reap unconfirmed; discovery disabled for agent");
        } else {
            self.cleanup.agents.lock().remove(&self.agent);
        }
    }
}

#[derive(Debug)]
pub(crate) struct Catalog {
    supervisor: Supervisor,
    entries: Arc<Mutex<HashMap<Key, Entry>>>,
    slots: Arc<Semaphore>,
    helpers: Arc<Semaphore>,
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
            helpers: Arc::new(Semaphore::new(HELPERS)),
            stop: CancellationToken::new(),
            cutoff: Mutex::default(),
            tasks: TaskTracker::new(),
            cleanup: Arc::default(),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn task_count(&self) -> usize {
        self.cleanup.lifetimes.len()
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
            || self.tasks.len() >= WORKERS + QUEUE
            || self.cleanup.agents.lock().contains(&agent.id)
        {
            return;
        }
        if let Some(entry) = entries.get(&key)
            && (entry.worker.strong_count() != 0
                || entry.retry.is_some_and(|at| at > Instant::now()))
        {
            return;
        }
        let reservation = Arc::new(self.tasks.token());
        entries.entry(key.clone()).or_default().worker = Arc::downgrade(&reservation);
        let lifetime = self.cleanup.lifetimes.token();
        drop(entries);
        let cache = self.entries.clone();
        let slots = self.slots.clone();
        let helpers = self.helpers.clone();
        let stop = self.stop.clone();
        let cleanup = self.cleanup.clone();
        let agent = agent.clone();
        let worker = async move {
            let _reservation = reservation;
            let Ok(capacity) = helpers.acquire_owned().await else {
                return;
            };
            let Ok(_slot) = slots.acquire().await else {
                return;
            };
            let helper = Arc::new(Helper {
                _capacity: capacity,
                _lifetime: lifetime,
            });
            let reply = probe(agent, spawn, stop, cleanup, helper.clone()).await;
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
            if let Some(templates) = reply
                && entry.templates != templates
            {
                entry.templates = templates;
                drop(entries);
                changed.notify();
            }
        };
        handle.spawn(worker);
    }

    pub(crate) fn close(&self, cutoff: Instant) -> Instant {
        let mut entries = self.entries.lock();
        let mut deadline = self.cutoff.lock();
        let cutoff = deadline.map_or(cutoff, |old| old.min(cutoff));
        *deadline = Some(cutoff);
        self.tasks.close();
        self.cleanup.lifetimes.close();
        entries.clear();
        self.slots.close();
        self.helpers.close();
        self.stop.cancel();
        cutoff
    }

    pub(crate) async fn shutdown(&self) {
        let deadline = self.close(Instant::now() + Duration::from_secs(1));
        let join = async {
            self.tasks.wait().await;
            self.cleanup.lifetimes.wait().await;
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

#[cfg(windows)]
struct WindowsScratch {
    _home: fleet_core::win_fs::PinnedParent,
    _acp: std::fs::File,
    catalog: std::fs::File,
    leaf_name: std::ffi::OsString,
    leaf_id: fleet_core::win_fs::StableFileId,
    leaf: Option<std::fs::File>,
}

struct Scratch(
    PathBuf,
    #[cfg(windows)] WindowsScratch,
    #[cfg(all(test, unix))] Option<tests::Gate>,
);

#[cfg(windows)]
fn clear_readonly_handle(file: &std::fs::File) {
    if let Ok(info) = fleet_core::win_fs::file_identity(file)
        && (info.is_dir() || info.links <= 1)
        && let Ok(meta) = file.metadata()
    {
        let mut perms = meta.permissions();
        if perms.readonly() {
            #[expect(
                clippy::permissions_set_readonly_false,
                reason = "Windows-only: clears FILE_ATTRIBUTE_READONLY on a single-link non-reparse handle"
            )]
            perms.set_readonly(false);
            let _ = file.set_permissions(perms);
        }
    }
}

#[cfg(windows)]
fn remove_windows_scratch_tree(
    catalog: &std::fs::File,
    leaf_name: &std::ffi::OsStr,
    expected_id: fleet_core::win_fs::StableFileId,
) -> std::io::Result<()> {
    use fleet_core::win_fs as w;

    const FILE_WRITE_ATTRIBUTES: u32 = 0x0100;

    let open_dir_del = |parent: &std::fs::File, name: &std::ffi::OsStr| {
        w::retry_sharing_with(
            || {
                w::open_child_no_follow(
                    parent,
                    name,
                    w::DIR_READ_ACCESS | FILE_WRITE_ATTRIBUTES | w::DELETE,
                    w::SHARE_ALL,
                    w::ChildDisposition::OpenExisting,
                    w::ChildKind::Directory,
                )
            },
            |_| {},
        )
    };
    let root = match open_dir_del(catalog, leaf_name) {
        Ok(dir) => dir,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let info = w::file_identity(&root)?;
    if info.is_reparse_point() || !info.is_dir() || info.stable_id()? != expected_id {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "catalog scratch directory identity changed",
        ));
    }

    let mut stack = vec![(root, false)];
    while let Some((dir_h, expanded)) = stack.pop() {
        if expanded {
            clear_readonly_handle(&dir_h);
            w::retry_sharing_with(|| w::delete_handle(&dir_h), |_| {})?;
            continue;
        }
        let mut entries = Vec::new();
        w::visit_dir_entries(&dir_h, |name, attrs| {
            entries.push((name, attrs));
            true
        })?;
        let mut subdirs = Vec::new();
        for (name, attrs) in entries {
            if (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                let link_h = w::retry_sharing_with(
                    || {
                        w::open_child_no_follow_raw(
                            &dir_h,
                            &name,
                            (
                                w::DELETE | w::SYNCHRONIZE,
                                w::SHARE_ALL,
                                w::ChildDisposition::OpenExisting,
                                w::ChildKind::Any,
                            ),
                        )
                    },
                    |_| {},
                )?;
                w::retry_sharing_with(|| w::delete_handle(&link_h), |_| {})?;
            } else if (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0 {
                subdirs.push((open_dir_del(&dir_h, &name)?, false));
            } else {
                let file_h = w::retry_sharing_with(
                    || {
                        w::open_child_no_follow(
                            &dir_h,
                            &name,
                            w::FILE_READ_ATTRIBUTES
                                | FILE_WRITE_ATTRIBUTES
                                | w::DELETE
                                | w::SYNCHRONIZE,
                            w::SHARE_ALL,
                            w::ChildDisposition::OpenExisting,
                            w::ChildKind::File,
                        )
                    },
                    |_| {},
                )?;
                clear_readonly_handle(&file_h);
                w::retry_sharing_with(|| w::delete_handle(&file_h), |_| {})?;
            }
        }
        stack.push((dir_h, true));
        stack.extend(subdirs);
    }
    Ok(())
}

#[cfg(windows)]
fn strip_verbatim_path(path: &Path) -> PathBuf {
    use std::ffi::OsString;
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};

    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    let starts_ascii_ci = |needle: &[u8]| {
        wide.len() >= needle.len()
            && wide[..needle.len()]
                .iter()
                .zip(needle)
                .all(|(&w, &b)| u8::try_from(w).is_ok_and(|c| c.eq_ignore_ascii_case(&b)))
    };
    if starts_ascii_ci(br"\\?\UNC\") {
        let mut out = vec![u16::from(b'\\'), u16::from(b'\\')];
        out.extend_from_slice(&wide[8..]);
        PathBuf::from(OsString::from_wide(&out))
    } else if starts_ascii_ci(br"\\?\") {
        PathBuf::from(OsString::from_wide(&wide[4..]))
    } else {
        path.to_path_buf()
    }
}

impl Scratch {
    fn create(home: &Path, #[cfg(all(test, unix))] hooks: &Cleanup) -> Option<Self> {
        #[cfg(windows)]
        {
            use std::ffi::{OsStr, OsString};

            use fleet_core::{win_fs as w, win_ipc_acl as acl};

            let abs_home = std::path::absolute(home).ok()?;
            let home_pin = w::open_dir_walk_pinned_no_follow(&abs_home).ok()?;
            w::ensure_handle_on_local_disk(home_pin.dir()).ok()?;
            acl::verify_private_handle(home_pin.dir(), true).ok()?;
            let deadline = WallInstant::now() + Duration::from_secs(2);
            let acp =
                acl::create_private_child_dir_pinned(home_pin.dir(), OsStr::new("acp"), deadline)
                    .ok()?;
            w::ensure_handle_on_local_disk(&acp).ok()?;
            let catalog =
                acl::create_private_child_dir_pinned(&acp, OsStr::new("catalog"), deadline).ok()?;
            w::ensure_handle_on_local_disk(&catalog).ok()?;
            let leaf_name = OsString::from(OperationId::new().to_string());
            let leaf_h =
                acl::create_private_child_dir_pinned(&catalog, &leaf_name, deadline).ok()?;
            w::ensure_handle_on_local_disk(&leaf_h).ok()?;
            let leaf_id = w::file_identity(&leaf_h).ok()?.stable_id().ok()?;
            let final_path = w::handle_final_path(&leaf_h).ok()?;
            let dir = strip_verbatim_path(&final_path);
            Some(Self(
                dir,
                WindowsScratch {
                    _home: home_pin,
                    _acp: acp,
                    catalog,
                    leaf_name,
                    leaf_id,
                    leaf: Some(leaf_h),
                },
            ))
        }
        #[cfg(not(windows))]
        {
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
            let home = Self(
                dir,
                #[cfg(all(test, unix))]
                hooks.before_remove.lock().take(),
            );
            #[cfg(unix)]
            crate::plugin_dir::clear_acl(&home.0).ok()?;
            private_level(&home.0).ok()?;
            Some(home)
        }
    }
}

#[cfg(windows)]
fn catalog_env(home: &Path) -> EnvPolicy {
    let mut policy = EnvPolicy::clean()
        .set("HOME", home)
        .set("USERPROFILE", home);
    for key in ["SYSTEMROOT", "WINDIR"] {
        if let Some(val) = std::env::var_os(key) {
            policy = policy.set(key, val);
        }
    }
    policy
}

#[cfg(not(windows))]
fn catalog_env(home: &Path) -> EnvPolicy {
    EnvPolicy::clean().set("HOME", home)
}

impl Drop for Scratch {
    fn drop(&mut self) {
        #[cfg(windows)]
        {
            drop(self.1.leaf.take());
            if let Err(error) =
                remove_windows_scratch_tree(&self.1.catalog, &self.1.leaf_name, self.1.leaf_id)
            {
                tracing::warn!(%error, "could not remove ACP catalog scratch home");
            }
        }
        #[cfg(not(windows))]
        {
            #[cfg(all(test, unix))]
            if let Some(gate) = self.1.take() {
                gate.pause();
            }
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                tracing::warn!(%error, "could not remove ACP catalog scratch home");
            }
        }
    }
}

struct Helper {
    _capacity: OwnedSemaphorePermit,
    _lifetime: TaskTrackerToken,
}

fn wait_for_reap(reaped: impl Future<Output = Option<ExitKind>>, deadline: WallInstant) -> bool {
    struct ReapWake(SyncSender<()>);

    impl Wake for ReapWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let _ = self.0.try_send(());
        }
    }

    let (wake, notified) = sync_channel(1);
    let waker = Waker::from(Arc::new(ReapWake(wake)));
    let mut context = Context::from_waker(&waker);
    let mut reaped = std::pin::pin!(reaped);
    loop {
        if let Poll::Ready(status) = reaped.as_mut().poll(&mut context) {
            return status.is_some();
        }
        let remaining = deadline.saturating_duration_since(WallInstant::now());
        if remaining.is_zero() || notified.recv_timeout(remaining).is_err() {
            return false;
        }
    }
}

async fn probe(
    agent: Arc<AcpAgentConfig>,
    spawn: impl FnOnce(SpawnSpec) -> Option<Child> + Send + 'static,
    stop: CancellationToken,
    cleanup: Arc<Cleanup>,
    helper: Arc<Helper>,
) -> Option<Vec<SelectTemplate>> {
    let deadline = Instant::now() + PROBE_TIMEOUT;
    let probe_reap_deadline = WallInstant::now()
        + PROBE_TIMEOUT
        + LADDER.grace_stdin
        + LADDER.grace_term
        + LADDER.grace_kill;
    let cancel = stop.clone();
    if !cleanup.agents.lock().insert(agent.id.clone()) {
        return None;
    }
    let reservation = Quarantine {
        cleanup,
        agent: agent.id.clone(),
        unreaped: false,
    };
    let handle = tokio::runtime::Handle::current();
    let (ready, mut setup) = oneshot::channel();
    let lease = helper.clone();
    let run = move || {
        let _helper = lease;
        let _entered = handle.enter();
        let mut quarantine = reservation;
        let home = Scratch::create(
            agent.catalog_home.as_deref()?,
            #[cfg(all(test, unix))]
            &quarantine.cleanup,
        )?;
        let spec = SpawnSpec::new(agent.catalog_command.as_ref()?)
            .args(&agent.catalog_args)
            .arg("--fleet-catalog-v1")
            .arg(agent.id.as_str())
            .env(catalog_env(&home.0))
            .cwd(&home.0)
            .stdin(StdioMode::Null)
            .stderr(StdioMode::Null)
            .label("acp-catalog");
        #[cfg(all(test, unix))]
        if let Some(gate) = quarantine.cleanup.before_spawn.lock().take() {
            gate.pause();
        }
        if ready.is_closed() || cancel.is_cancelled() || Instant::now() >= deadline {
            return None;
        }
        let child = spawn(spec)?;
        quarantine.unreaped = true;
        let reaped = child.reap_notification();
        let reap_deadline = if let Err(child) = ready.send(child) {
            drop(child);
            WallInstant::now() + LADDER.grace_kill
        } else {
            // A successful handoff still needs time to run the probe and shutdown ladder.
            probe_reap_deadline
        };
        quarantine.unreaped = !wait_for_reap(reaped, reap_deadline);
        Some(())
    };
    let thread = std::thread::Builder::new().name("acp-catalog".into());
    thread.spawn(run).ok()?;
    let started = tokio::select! {
        () = stop.cancelled() => None,
        result = timeout_at(deadline, &mut setup) => result.ok(),
    };
    let Some(started) = started else {
        tokio::spawn(async move {
            let _helper = helper;
            if let Ok(child) = setup.await {
                let _ = child.shutdown(LADDER).await;
            }
        });
        return None;
    };
    let mut child = started.ok()?;
    let reply = tokio::select! {
        () = stop.cancelled() => None,
        result = timeout_at(deadline, read(&mut child)) => result.ok().flatten(),
    }
    .filter(|_| !stop.is_cancelled() && Instant::now() < deadline);
    child.shutdown(LADDER).await.ok()?;
    reply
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
            (None, Some(choices)) if (1..=MAX_CHOICES).contains(&choices.len()) => {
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
#[test]
fn static_select_choice_limit() {
    let choices: Vec<_> = (0..1025)
        .map(|index| serde_json::json!({"value": index.to_string(), "name": "Choice"}))
        .collect();
    let offers = |count: usize| {
        let doc = serde_json::json!({"version": 1, "configOptions": [{
            "id": "extra", "name": "Extra", "type": "select", "category": "model",
            "options": &choices[..count]
        }]});
        parse(doc.to_string().as_bytes())
    };
    assert!(offers(1024).is_some());
    assert!(offers(1025).is_none());
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    #[test]
    fn windows_scratch_home_refuses_non_private_home_and_pins_valid_tree() {
        let root = tempfile::tempdir().expect("create catalog test root");
        assert!(Scratch::create(&root.path().join("missing")).is_none());

        // Non-private Fleet home must be refused without mutating its DACL.
        let unprivate = root.path().join("unprivate-home");
        std::fs::create_dir(&unprivate).expect("create unprivate home");
        let before = fleet_core::win_fs::open_dir_walk_no_follow(&unprivate)
            .expect("open unprivate home before");
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&before, true).is_err(),
            "new temp subdir must start non-private"
        );
        drop(before);

        assert!(
            Scratch::create(&unprivate).is_none(),
            "non-private Fleet home must be refused"
        );
        let after = fleet_core::win_fs::open_dir_walk_no_follow(&unprivate)
            .expect("open unprivate home after");
        assert!(
            fleet_core::win_ipc_acl::verify_private_handle(&after, true).is_err(),
            "refused non-private Fleet home DACL must remain unchanged"
        );
        assert!(
            !unprivate.join("acp").exists(),
            "refused non-private home must not create scratch directories"
        );
        drop(after);

        // Private Fleet home creates a pinned handle chain and cleans up on drop.
        let private_home = root.path().join("private-home");
        fleet_core::win_ipc_acl::ensure_private_dir(&private_home).expect("create private home");

        let scratch = Scratch::create(&private_home).expect("create Windows scratch home");
        let leaf = scratch.0.clone();
        let acp_dir = private_home.join("acp");
        let catalog_dir = acp_dir.join("catalog");
        for dir in [&acp_dir, &catalog_dir, &leaf] {
            let handle = fleet_core::win_fs::open_dir_walk_no_follow(dir)
                .expect("open scratch directory without reparse");
            fleet_core::win_ipc_acl::verify_private_handle(&handle, true)
                .expect("scratch directory must carry owner-only DACL");
        }
        assert!(
            std::fs::rename(&leaf, catalog_dir.join("moved-leaf")).is_err(),
            "pinned scratch leaf must resist rename while active"
        );

        let nested_dir = leaf.join("nested");
        std::fs::create_dir(&nested_dir).expect("create nested dir inside scratch");
        let readonly_file = nested_dir.join("ro.txt");
        std::fs::write(&readonly_file, b"probe-data").expect("write nested file");
        let mut perms = std::fs::metadata(&readonly_file).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&readonly_file, perms).unwrap();

        let policy = catalog_env(&leaf);
        let mut cmd = tokio::process::Command::new("unused");
        policy.apply(&mut cmd);
        let env: HashMap<_, _> = cmd
            .as_std()
            .get_envs()
            .map(|(k, v)| (k.to_os_string(), v.map(std::ffi::OsStr::to_os_string)))
            .collect();
        assert_eq!(
            env.get(std::ffi::OsStr::new("HOME")),
            Some(&Some(leaf.as_os_str().to_os_string()))
        );
        assert_eq!(
            env.get(std::ffi::OsStr::new("USERPROFILE")),
            Some(&Some(leaf.as_os_str().to_os_string()))
        );
        if std::env::var_os("SYSTEMROOT").is_some() {
            assert!(env.contains_key(std::ffi::OsStr::new("SYSTEMROOT")));
        }

        drop(scratch);
        assert!(!leaf.exists(), "scratch leaf must be removed on drop");
    }

    #[test]
    fn windows_scratch_home_refuses_junction_root() {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let root = tempfile::tempdir().expect("create junction test root");
        let target = root.path().join("target");
        let junction = root.path().join("junction-home");
        fleet_core::win_ipc_acl::ensure_private_dir(&target).expect("create private target dir");
        let status = Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:FLEET_JUNC_PATH -Target $env:FLEET_JUNC_TARGET | Out-Null",
            ])
            .env("FLEET_JUNC_PATH", &junction)
            .env("FLEET_JUNC_TARGET", &target)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()
            .expect("create junction via PowerShell");
        assert!(status.success(), "junction creation failed: {status}");

        let created = Scratch::create(&junction);
        let _ = std::fs::remove_dir(&junction);
        assert!(created.is_none(), "junction home must be refused");
        assert!(
            !target.join("acp").exists(),
            "refused junction must not write into target"
        );
    }

    #[test]
    fn strip_verbatim_path_keeps_unpaired_utf16_surrogates() {
        use std::ffi::OsString;
        use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};

        let raw: Vec<u16> = [
            r"\\?\C:\u\".encode_utf16().collect::<Vec<_>>(),
            vec![0xD800, u16::from(b'x')],
        ]
        .concat();
        let got: Vec<u16> = strip_verbatim_path(&PathBuf::from(OsString::from_wide(&raw)))
            .as_os_str()
            .encode_wide()
            .collect();
        assert_eq!(got, raw[4..]);
        let unc = PathBuf::from(r"\\?\UNC\srv\share\a");
        assert_eq!(strip_verbatim_path(&unc), PathBuf::from(r"\\srv\share\a"));
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;
    use futures::FutureExt as _;
    use std::sync::mpsc;
    use tokio::time::advance;

    #[derive(Debug)]
    pub(super) struct Gate {
        ready: oneshot::Sender<std::thread::Thread>,
        resume: mpsc::Receiver<()>,
    }

    impl Gate {
        fn arm(
            slot: &Mutex<Option<Self>>,
        ) -> (oneshot::Receiver<std::thread::Thread>, mpsc::Sender<()>) {
            let (ready, started) = oneshot::channel();
            let (release, resume) = mpsc::channel();
            *slot.lock() = Some(Self { ready, resume });
            (started, release)
        }

        pub(super) fn pause(self) {
            let _ = self.ready.send(std::thread::current());
            let _ = self.resume.recv();
        }
    }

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

    #[test]
    fn late_spawn_outlives_runtime() {
        let (home, agent, catalog) = fixture();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (started, release) = Gate::arm(&catalog.cleanup.before_spawn);
        let gate = catalog.cleanup.before_spawn.lock().take().unwrap();
        let supervisor = catalog.supervisor.clone();
        runtime.block_on(async {
            catalog.warm_with(&agent, Arc::default(), move |_| {
                let child = supervisor.spawn(SpawnSpec::new("/bin/cat")).unwrap();
                gate.pause();
                Some(child)
            });
            until(|| !started.is_empty(), "setup not reached").await;
        });
        let (done, stopped) = mpsc::channel();
        let shutdown = std::thread::spawn(move || {
            runtime.shutdown_timeout(Duration::from_secs(30));
            let _ = done.send(());
        });
        let result = stopped.recv_timeout(Duration::from_secs(5));
        release.send(()).unwrap();
        shutdown.join().unwrap();
        result.expect("setup blocked runtime teardown");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while catalog.task_count() != 0 {
            assert!(std::time::Instant::now() < deadline, "helper did not drain");
            std::thread::yield_now();
        }
        assert_eq!(catalog.supervisor.spawned_total(), 1);
        assert_eq!(catalog.supervisor.live_count(), 0);
        assert!(catalog.cleanup.agents.lock().contains(&agent.id));
        assert_eq!(
            std::fs::read_dir(home.path().join("acp/catalog"))
                .unwrap()
                .count(),
            0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn expired_setup_never_spawns() {
        let (_home, agent, catalog) = fixture();
        let (started, release) = Gate::arm(&catalog.cleanup.before_spawn);
        catalog.warm(&agent, Arc::default());
        until(|| !started.is_empty(), "setup not reached").await;
        advance(Duration::from_millis(3_001)).await;
        until(|| catalog.tasks.is_empty(), "setup held a worker").await;
        release.send(()).unwrap();
        until(|| catalog.task_count() == 0, "expired setup did not drain").await;
        assert_eq!(
            catalog.supervisor.spawned_total(),
            0,
            "expired setup spawned"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn slow_removal_preserves_cached_templates_on_failed_retry() {
        let (_home, agent, catalog) = fixture();
        let changed = Arc::new(Changed::default());
        let (notify, changes) = mpsc::channel();
        changed.set(Arc::new(move || notify.send(()).unwrap()));
        let (started, release) = Gate::arm(&catalog.cleanup.before_remove);
        let supervisor = catalog.supervisor.clone();
        catalog.warm_with(&agent, changed.clone(), move |_| {
            let reply = r#"{"version":1,"configOptions":[{"id":"aux","name":"A","type":"select","category":"model","optionsSource":"route_models"}]}"#;
            supervisor.spawn(SpawnSpec::new("/bin/echo").arg(reply).env(EnvPolicy::clean())).ok()
        });
        until(|| !started.is_empty(), "removal not reached").await;
        assert!(catalog.cleanup.agents.lock().contains(&agent.id));
        until(|| catalog.tasks.is_empty(), "removal held a worker").await;
        assert_eq!(catalog.slots.available_permits(), WORKERS);
        assert_ne!(started.await.unwrap().id(), std::thread::current().id());
        advance(Duration::from_secs(4)).await;
        assert_eq!(catalog.get(&agent).unwrap().len(), 1, "timely reply lost");
        release.send(()).unwrap();
        until(|| catalog.task_count() == 0, "removal did not drain").await;
        let cached = catalog.get(&agent).unwrap();
        changes.try_recv().expect("successful probe notification");

        advance(Duration::from_secs(300)).await;
        catalog.warm_with(&agent, changed.clone(), |_| None);
        until(|| catalog.task_count() == 0, "failed probe did not drain").await;
        assert_eq!(catalog.get(&agent).unwrap(), cached);
        let entries = catalog.entries.lock();
        let entry = &entries[&key(&agent).unwrap()];
        assert_eq!(entry.failures, 1);
        assert_eq!(entry.retry, Some(Instant::now() + Duration::from_secs(60)));
        assert_eq!(changes.try_recv(), Err(mpsc::TryRecvError::Empty));
    }

    #[tokio::test(start_paused = true)]
    async fn separate_admission() {
        let (_home, agent, catalog) = fixture();
        let named = |index| {
            let mut config = (*agent).clone();
            config.id = format!("probe-{index}").into();
            Arc::new(config)
        };
        let mut releases = Vec::new();
        for index in 0..HELPERS {
            let (ready, started) = oneshot::channel();
            let (release, gate) = oneshot::channel();
            releases.push(release);
            catalog.warm_with(&named(index), Arc::default(), move |_| {
                ready.send(()).unwrap();
                let _ = gate.blocking_recv();
                None
            });
            until(|| !started.is_empty(), "helper not reached").await;
            advance(Duration::from_millis(3_001)).await;
            until(|| catalog.tasks.is_empty(), "worker retained").await;
        }
        for index in 0..=WORKERS + QUEUE {
            catalog.warm(&named(HELPERS + index), Arc::default());
        }
        assert_eq!(
            catalog.tasks.len(),
            WORKERS + QUEUE,
            "deferred work stole admission"
        );
        assert_eq!(catalog.helpers.available_permits(), 0, "unbounded helpers");
        assert_eq!(
            catalog.slots.available_permits(),
            WORKERS,
            "helper limit exceeded"
        );
        releases.pop().unwrap().send(()).unwrap();
        until(
            || catalog.supervisor.spawned_total() > 0,
            "healthy probe starved",
        )
        .await;
        catalog.close(Instant::now());
        drop(releases);
        until(|| catalog.task_count() == 0, "helpers did not drain").await;
    }

    #[test]
    fn dropped_reservation() {
        let (_home, agent, catalog) = fixture();
        for _ in 0..2 {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _entered = runtime.enter();
            catalog.warm(&agent, Arc::default());
            assert_eq!(catalog.tasks.len(), 1, "dropped worker stranded key");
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
    async fn spawn_unwind_releases_home() {
        let (home, agent, catalog) = fixture();
        let (entered, started) = oneshot::channel();
        catalog.warm_with(&agent, Arc::default(), move |_| {
            let _ = entered.send(());
            panic!("injected spawn unwind");
        });
        until(|| catalog.task_count() == 0, "spawn did not unwind").await;
        started.await.expect("spawn hook was not reached");
        let path = home.path().join("acp/catalog");
        assert!(
            std::fs::read_dir(path).unwrap().next().is_none(),
            "spawn unwind leaked its home"
        );
    }

    fn paused_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("catalog runtime")
    }

    #[test]
    fn deferred_setup_outlives_runtime() {
        let (_home, agent, catalog) = fixture();
        let (started, release) = Gate::arm(&catalog.cleanup.before_spawn);
        paused_runtime().block_on(async {
            catalog.warm(&agent, Arc::default());
            until(|| !started.is_empty(), "setup not reached").await;
            advance(Duration::from_millis(3_001)).await;
            until(|| catalog.tasks.is_empty(), "setup not deferred").await;
        });
        paused_runtime().block_on(async {
            advance(Duration::from_secs(120)).await;
            catalog.warm(&agent, Arc::default());
            assert_eq!(catalog.tasks.len(), 0, "retried during stalled setup");
            release.send(()).expect("resume expired setup");
            until(|| catalog.task_count() == 0, "helper did not drain").await;
            assert_eq!(catalog.supervisor.spawned_total(), 0);
            catalog.warm(&agent, Arc::default());
            assert_eq!(catalog.tasks.len(), 1, "no-spawn stranded quarantine");
            until(|| catalog.task_count() == 0, "retry did not finish").await;
            assert_eq!(catalog.supervisor.spawned_total(), 1);
        });
    }

    #[test]
    fn delayed_reap() {
        let reaper = paused_runtime();
        let (home, agent, catalog) = fixture();
        let supervisor = catalog.supervisor.clone();
        let handle = reaper.handle().clone();
        let workers = paused_runtime();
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
        });
        drop(workers);
        let workers = paused_runtime();
        workers.block_on(async {
            advance(Duration::from_secs(120)).await;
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
            until(|| catalog.task_count() == 0, "late helper retained").await;
            catalog.warm(&agent, Arc::default());
            assert_eq!(catalog.tasks.len(), 1, "retry blocked after reap");
            until(|| catalog.task_count() == 0, "retry did not finish").await;
            assert_eq!(catalog.supervisor.spawned_total(), 2);
        });
    }

    #[test]
    fn late_handoff_releases_quarantine_after_reap() {
        late_handoff(true);
    }

    #[test]
    fn late_handoff_times_out_without_reap() {
        late_handoff(false);
    }

    fn late_handoff(confirm_reap: bool) {
        let (_home, agent, catalog) = fixture();
        let reaper = paused_runtime();
        let handle = reaper.handle().clone();
        let supervisor = catalog.supervisor.clone();
        let (resume, gate) = mpsc::channel();
        let workers = paused_runtime();
        let mut reap_notification = None;
        workers.block_on(async {
            let (ready, started) = oneshot::channel();
            catalog.warm_with(&agent, Arc::default(), move |spec| {
                let _entered = handle.enter();
                let child = supervisor.spawn(spec).unwrap();
                ready.send(child.reap_notification()).ok()?;
                gate.recv().ok()?;
                Some(child)
            });
            // Keep the clock paused until the spawn hook reaches the gate.
            until(|| !started.is_empty(), "spawn hook did not reach its gate").await;
            let reaped = started.await.expect("spawn hook lost its reap observer");
            advance(Duration::from_millis(3_001)).await;
            until(|| catalog.tasks.is_empty(), "setup held a catalog worker").await;
            assert_eq!(catalog.slots.available_permits(), WORKERS);
            reap_notification = Some(reaped);
        });
        drop(workers);

        let workers = paused_runtime();
        workers.block_on(async {
            advance(Duration::from_secs(120)).await;
            catalog.warm(&agent, Arc::default());
            assert_eq!(catalog.tasks.len(), 0, "restarted before confirmed reap");
        });
        if confirm_reap {
            let reaped = reap_notification.expect("spawn hook did not publish reap observer");
            let mut reaped = std::pin::pin!(reaped);
            reaper.block_on(until(
                || match reaped.as_mut().now_or_never() {
                    Some(status) => {
                        assert!(status.is_some(), "supervisor lost reap proof");
                        true
                    }
                    None => false,
                },
                "supervisor did not deliver reap proof",
            ));
        }
        resume.send(()).unwrap();
        workers.block_on(async {
            until(
                || catalog.task_count() == 0,
                "late handoff helper did not drain",
            )
            .await;
            assert_eq!(catalog.helpers.available_permits(), HELPERS);
            catalog.warm(&agent, Arc::default());
            if confirm_reap {
                assert_eq!(catalog.tasks.len(), 1, "retry blocked after reap");
            } else {
                assert_eq!(
                    catalog.supervisor.live_count(),
                    1,
                    "reaper unexpectedly ran"
                );
                assert!(
                    catalog.cleanup.agents.lock().contains(&agent.id),
                    "reap timeout cleared quarantine"
                );
                assert_eq!(catalog.tasks.len(), 0, "retry admitted without reap proof");
            }
        });
    }
}
