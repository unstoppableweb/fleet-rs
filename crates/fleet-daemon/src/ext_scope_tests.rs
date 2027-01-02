use std::fs;
use std::sync::{Arc, LazyLock};

use fleet_core::model::{HarnessKind, PermissionMode, ProjectSource};
use fleet_core::plugins::{ExtensionMode, PluginEntry, PluginSource, SelectionRecord};
use fleet_core::{ProjectId, SessionId, WorktreeId};
use fleet_harness::{
    EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec, ToolHost, ToolOutput,
    fake::FakeDriver,
};
use fleet_protocol::request::{ExtensionAction, RunExtension};
use fleet_protocol::{ClientKind, CreateSession, ErrorCode};
use fleet_store::{SelectionScope, WriteCmd};
use serde_json::{from_value, json};

use super::*;
use crate::ctx::{Caller, Evidence, ProcessIdentity, RemoteCaller, SessionCaller};
use crate::ext_worker::tests::{FAILED_SAMPLE, LATE_SAMPLE, STALLED_SAMPLE};
use crate::plugins::SelectionChange;
use crate::test_gate::{Gate, Switch};
use crate::{DaemonConfig, DriverRegistry, Paths, test_support, test_tempdir};

static COMPONENT: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let guest = include_str!("../../fleet-ext-host/fixtures/guest.wat");
    wat::parse_str(guest.replace(
        "      i32.const 0)",
        "      (if (i32.eq (local.get 3) (i32.const 13)) (then unreachable))
        (i32.store8 (i32.const 0) (i32.eq (local.get 3) (i32.const 14)))
        (i32.store8 (i32.const 64) (i32.add (i32.load8_u (i32.const 64)) (i32.const 1)))
        i32.const 0)",
    ))
    .unwrap()
});
pub(crate) static DURING_START: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static ROOT_CHECKED: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static ROOT_WAIT: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static BEFORE_WRITE: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(crate) static AFTER_WRITE: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static AFTER_REPLY: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static DURING_READ: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static BEFORE_RECHECK: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static BEFORE_DISCOVERY: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static AFTER_REFUSAL: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static CALLER_READ: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static GRANT_REMOVED: LazyLock<Switch> = LazyLock::new(Switch::default);

#[path = "ext_scope/socket_tests.rs"]
pub(crate) mod socket;

struct Driver {
    listed_at_open: Mutex<bool>,
    fingerprint: Mutex<Option<String>>,
    host: Mutex<Option<Arc<dyn fleet_harness::ToolHost>>>,
    http: Mutex<Option<fleet_harness::McpHttpRoute>>,
    kind: HarnessKind,
    fake: FakeDriver,
    pid: Mutex<Option<u32>>,
    credential: Mutex<Option<fleet_core::session_credential::SessionCredential>>,
}

#[async_trait::async_trait]
impl HarnessDriver for Driver {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        fleet_core::Capabilities {
            mcp_http: true,
            ..self.fake.capabilities(agent)
        }
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        spec.on_process.as_ref().unwrap()(self.pid.lock().unwrap_or_else(std::process::id));
        *self.listed_at_open.lock() = spec.tools.as_ref().is_some_and(|tools| listed(&tools.host));
        *self.credential.lock() = spec.credential.clone();
        *self.fingerprint.lock() = spec.plugin_fingerprint.clone();
        *self.host.lock() = spec.tools.as_ref().map(|tools| Arc::clone(&tools.host));
        *self.http.lock() = spec.tools.as_ref().and_then(|tools| tools.http.clone());
        self.fake.open(spec, sink).await
    }
}

struct Fixture {
    driver: Arc<Driver>,
    kernel: Arc<Kernel>,
    id: SessionId,
    entry: PluginEntry,
    dir: test_tempdir::TempDir,
}

impl Kernel {
    async fn admit_extension(
        &self,
        ctx: &RequestCtx,
        target: Target,
        extension: &str,
        tool: &str,
        arguments: &Value,
    ) -> ServiceResult<Admission> {
        self.admit_package(
            ctx,
            target,
            extension,
            Some(tool.into()),
            arguments,
            Self::pinned,
        )
        .await
        .map(Package::call)
    }

    async fn extension_target(
        &self,
        ctx: &RequestCtx,
        requested: Option<SessionId>,
    ) -> Result<Target, ExtensionOutcome> {
        self.extension_target_at(ctx, requested, Instant::now(), false)
            .await
    }

    async fn admit_fixture(
        &self,
        ctx: &RequestCtx,
        extension: &str,
        tool: &str,
        arguments: &Value,
    ) -> ServiceResult<Admission> {
        let target = self
            .extension_target(ctx, None)
            .await
            .map_err(|_| super::refused())?;
        self.admit_package(ctx, target, extension, Some(tool.into()), arguments, |_| {
            true
        })
        .await
        .map(Package::call)
    }
}

impl Package {
    fn call(self) -> Admission {
        let Self::Call(call) = self else {
            panic!("expected a call")
        };
        *call
    }
}

impl Fixture {
    async fn selected(&self, ctx: &RequestCtx, id: Option<SessionId>) -> ServiceResult<Admission> {
        let target = self
            .kernel
            .extension_target(ctx, id)
            .await
            .map_err(|_| super::refused())?;
        self.kernel
            .admit_package(ctx, target, "notes", Some("add".into()), &json!({}), |_| {
                true
            })
            .await
            .map(Package::call)
    }

    async fn new(kind: HarnessKind) -> Self {
        Self::with_config(kind, DaemonConfig::default()).await
    }

    async fn with_config(kind: HarnessKind, config: DaemonConfig) -> Self {
        let dir = test_tempdir::tempdir().unwrap();
        let driver = Arc::new(Driver {
            listed_at_open: Mutex::default(),
            fingerprint: Mutex::default(),
            host: Mutex::default(),
            http: Mutex::default(),
            kind,
            fake: FakeDriver::new(fleet_harness::fake::FakeConfig {
                plan: true,
                ..Default::default()
            }),
            pid: Mutex::default(),
            credential: Mutex::default(),
        });
        let kernel = test_support::open(
            Paths::new(dir.path().join("home")),
            config,
            DriverRegistry::new().with(driver.clone()),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let entry = Self::install(&kernel, dir.path(), "notes").await;
        Self {
            driver,
            kernel,
            id: SessionId::new(),
            entry,
            dir,
        }
    }

    async fn install(kernel: &Kernel, dir: &std::path::Path, name: &str) -> PluginEntry {
        Self::install_at(kernel, dir.join(name), name).await
    }

    async fn install_at(kernel: &Kernel, path: std::path::PathBuf, name: &str) -> PluginEntry {
        fs::create_dir_all(path.join(".claude-plugin")).unwrap();
        fs::write(
            path.join(".claude-plugin/plugin.json"),
            json!({"name":name}).to_string(),
        )
        .unwrap();
        if name == "checklist" {
            let bytes =
                wat::parse_str(include_str!("../../fleet-ext-host/fixtures/state.wat")).unwrap();
            fs::write(path.join("extension.wasm"), bytes).unwrap();
        } else {
            fs::write(path.join("extension.wasm"), COMPONENT.as_slice()).unwrap();
        }
        let manifest = r"
            api = '0.1'
            grants = ['tools', 'ui.session_panel']
            [[tools]]
            name = 'add'
            description = 'Add a note.'
            input_schema = {type='object'}
            [[tabs]]
            id = 'main'
            title = 'List'
            [[tabs]]
            id = 'other'
            title = 'Other'
        ";
        fs::write(path.join("fleet-extension.toml"), manifest).unwrap();
        kernel
            .deps
            .plugins
            .add(PluginSource::Path { path, root: None })
            .await
            .unwrap()
            .0
    }

    async fn create(&self, kind: HarnessKind, mode: PermissionMode, worktree: Option<WorktreeId>) {
        let ctx = RequestCtx {
            create_id: Some(self.id),
            ..RequestCtx::internal()
        };
        let request: CreateSession = from_value(json!({
            "harness":{"kind":kind}, "permission_mode":mode, "worktree":worktree,
            "cwd":worktree.is_none().then(|| self.dir.path())
        }))
        .unwrap();
        assert_eq!(
            self.kernel.sessions.create(&ctx, request).await.unwrap().id,
            self.id
        );
    }

    async fn project(&self) -> (ProjectId, WorktreeId) {
        let path = self.dir.path().join("checkout");
        fs::create_dir(&path).unwrap();
        for args in [
            &["init", "-qb", "main"][..],
            &["commit", "--allow-empty", "-qm", "initial"],
        ] {
            assert!(
                std::process::Command::new("git")
                    .current_dir(&path)
                    .env("GIT_CONFIG_GLOBAL", "/dev/null")
                    .args(["-c", "user.name=test", "-c", "user.email=test"])
                    .args(args)
                    .output()
                    .unwrap()
                    .status
                    .success()
            );
        }
        let ctx = RequestCtx::internal();
        let project = self
            .kernel
            .projects
            .add(&ctx, None, ProjectSource::Local { path }, None)
            .await
            .unwrap()
            .id;
        let worktree = self
            .kernel
            .worktrees
            .create(&ctx, project, None, None, None)
            .await
            .unwrap()
            .worktree
            .id;
        (project, worktree)
    }

    fn approval(&self, enabled: bool) -> SelectionChange {
        let patch = json!({
            "enable": enabled.then_some("notes").as_slice(),
            "extensions": [{
                "op":"enable", "id":"notes", "mode":"declared",
                "digest":self.entry.root, "grants":["tools","ui.session_panel"]
            }]
        });
        SelectionChange::Patch(from_value(patch).unwrap())
    }

    async fn approved(kind: HarnessKind, mode: PermissionMode, enabled: bool) -> Self {
        let rig = Self::new(kind).await;
        rig.create(kind, mode, None).await;
        rig.kernel
            .sessions
            .change_plugins(rig.id, rig.approval(enabled))
            .await
            .unwrap();
        rig
    }

    fn ctx(&self) -> RequestCtx {
        let pid = std::process::id();
        let root = ProcessIdentity {
            pid,
            start_time: fleet_proc::process_start_time(pid).unwrap(),
        };
        RequestCtx {
            caller: Caller::Session(SessionCaller {
                session: Some(self.id),
                harness: Some(root),
                evidence: Evidence::Both,
            }),
            tool_credential_generation: self.kernel.sessions.run_tool_generation(self.id),
            list_peer: Some(crate::server::test_peer(root)),
            direct_proof: false,
            ..person()
        }
    }

    async fn record(&self) -> SelectionRecord {
        self.kernel
            .deps
            .plugins
            .session_selection(self.id)
            .await
            .unwrap()
            .unwrap()
    }

    async fn call(&self, ctx: &RequestCtx) -> ServiceResult<Admission> {
        self.kernel
            .admit_fixture(ctx, "notes", "add", &json!({}))
            .await
    }

    async fn scope(&self) -> Arc<Scope> {
        self.call(&self.ctx()).await.unwrap().scope
    }

    async fn change(&self, patch: Value) {
        self.kernel
            .sessions
            .change_plugins(self.id, SelectionChange::Patch(from_value(patch).unwrap()))
            .await
            .unwrap();
    }

    async fn enable(&self, entry: &PluginEntry) {
        self.change(json!({"enable":[entry.name],"extensions":[{
            "op":"enable", "id":entry.name, "mode":"declared",
            "digest":entry.root, "grants":["tools","ui.session_panel"]
        }]}))
        .await;
    }

    async fn update_and_approve(&self) {
        fs::write(self.dir.path().join("notes/README.md"), "new root").unwrap();
        let plugins = &self.kernel.deps.plugins;
        plugins.update("notes").await.unwrap();
        self.enable(&plugins.get("notes").await.unwrap()).await;
    }

    async fn withdraw(&self) {
        self.change(json!({"extensions":[{"op":"disable","id":"notes"}]}))
            .await;
    }

    async fn lower(&self) {
        use fleet_core::Change;
        let row = self
            .kernel
            .sessions
            .update_settings(
                self.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Ask),
                None,
            )
            .await
            .unwrap();
        assert_eq!(row.permission_mode, PermissionMode::Ask);
    }

    fn lower_other_floor(&self) -> crate::credentials::ProcessGuard {
        let other = ProcessIdentity {
            pid: u32::MAX,
            start_time: 1,
        };
        let credentials = &self.kernel.deps.credentials;
        let session = SessionId::new();
        let binding = credentials.register_process(other, session, PermissionMode::FullAccess);
        credentials.lower_floor(other, PermissionMode::Ask);
        binding
    }
}

fn refused(result: ServiceResult<Admission>) -> bool {
    matches!(result, Err(error) if error.code == ErrorCode::Unauthorized)
}

fn grant_refused(result: ServiceResult<Admission>) -> bool {
    matches!(result, Err(error) if error.code == ErrorCode::Unauthorized
        && error.message == "extension tools require a Fleet tool grant for this session")
}

#[tokio::test]
async fn delegation_off_refuses_extension_tools() {
    let config = DaemonConfig {
        delegation: false,
        ..DaemonConfig::default()
    };
    let rig = Fixture::with_config(HarnessKind::Claude, config).await;
    rig.create(HarnessKind::Claude, PermissionMode::FullAccess, None)
        .await;
    rig.kernel
        .sessions
        .change_plugins(rig.id, rig.approval(true))
        .await
        .unwrap();
    let result = rig.call(&rig.ctx()).await;
    let entry = install_unapproved_probe(&rig).await;
    rig.change(json!({"enable":["probe"]})).await;
    rig.run_turn("load").await;
    let generation = || rig.kernel.sessions.run_tool_generation(rig.id).unwrap();
    let before = generation();
    enable_probe(&rig, &entry).await;
    rig.run_turn("apply").await;
    assert_eq!(before, generation());
    rig.kernel.shutdown().await;
    assert!(grant_refused(result));
}

async fn during_read<Guard>(edit: impl AsyncFnOnce(&Fixture) -> Guard) -> ServiceResult<Admission> {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let ctx = rig.ctx();
    let (reached, release) = BEFORE_RECHECK.arm(rig.id);
    let mut call = Box::pin(rig.call(&ctx));
    tokio::select! {
        ready = reached => ready.unwrap(),
        _ = &mut call => panic!("admission finished before the second check"),
    }
    let _guard = edit(&rig).await;
    release.send(()).unwrap();
    let result = call.await;
    rig.kernel.shutdown().await;
    result
}

#[tokio::test]
async fn withdrawal_during_read_refuses() {
    let result = during_read(async |rig| rig.withdraw().await).await;
    assert!(refused(result));
}

#[tokio::test]
async fn reapproval_after_an_authority_change_does_not_reverse_a_refusal() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let ctx = rig.ctx();
    let mut call = Box::pin(rig.call(&ctx));
    let (reading, resume) = BEFORE_RECHECK.arm(rig.id);
    tokio::select! {
        ready = reading => ready.unwrap(),
        _ = &mut call => panic!("admission finished before the second check"),
    }
    rig.withdraw().await;
    let _binding = rig.lower_other_floor();
    let (denied, release) = AFTER_REFUSAL.arm(rig.id);
    resume.send(()).unwrap();
    tokio::select! {
        ready = denied => ready.unwrap(),
        _ = &mut call => panic!("admission did not observe the withdrawal"),
    }
    rig.kernel
        .sessions
        .change_plugins(rig.id, rig.approval(true))
        .await
        .unwrap();
    release.send(()).unwrap();
    let first = call.await;
    let next = rig.call(&ctx).await;
    rig.kernel.shutdown().await;
    assert!(refused(first));
    next.unwrap();
}

#[tokio::test]
async fn lower_mode_during_read_refuses() {
    let result = during_read(async |rig| rig.lower().await).await;
    assert!(refused(result));
}

#[tokio::test]
async fn admission_refuses_a_lower_mode_even_with_a_held_lowering() {
    let result = during_read(async |rig| {
        rig.lower().await;
        rig.kernel.deps.credentials.cold_lowering().unwrap()
    })
    .await;
    assert!(refused(result));
}

#[tokio::test]
async fn new_credential_during_read_refuses() {
    let result = during_read(async |rig| rig.kernel.deps.credentials.issue(rig.id)).await;
    assert!(refused(result));
}

#[tokio::test]
async fn removed_grant_during_read_refuses() {
    let result = during_read(async |rig| GRANT_REMOVED.arm(rig.id)).await;
    assert!(grant_refused(result));
}

#[tokio::test]
async fn another_sessions_lower_floor_during_read_does_not_refuse() {
    during_read(async |rig| rig.lower_other_floor())
        .await
        .unwrap();
}

#[test]
fn a_mode_permits_only_its_operations() {
    use ExtensionMode::{
        Declared, PanelOnly, StampedDeclared, StampedPanelOnly, StampedToolsOnly, ToolsOnly,
        Unknown,
    };
    use fleet_core::plugins::{
        ExtensionConsent,
        ExtensionOperation::{Panel, Tool},
    };
    let mut approval: ExtensionConsent = from_value(json!({
        "id":"notes", "digest":"0".repeat(64),
        "grants":["tools","ui.session_panel"], "mode":"declared"
    }))
    .unwrap();
    let mut missed = Vec::new();
    for (mode, tool, panel) in [
        (Declared, true, true),
        (StampedDeclared, true, true),
        (ToolsOnly, true, false),
        (StampedToolsOnly, true, false),
        (PanelOnly, false, true),
        (StampedPanelOnly, false, true),
        (Unknown("later".into()), false, false),
    ] {
        approval.mode = mode;
        if (approval.allows(Tool), approval.allows(Panel)) != (tool, panel) {
            missed.push(approval.mode.clone());
        }
    }
    approval.mode = Declared;
    approval.grants.clear();
    if approval.allows(Tool) || approval.allows(Panel) {
        missed.push(Declared);
    }
    assert!(missed.is_empty(), "{missed:?}");
}

#[tokio::test]
async fn an_approved_session_is_admitted_once() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let before = rig.record().await;
    let admission = rig.call(&rig.ctx()).await.unwrap();
    assert_eq!(
        Some(admission.target.binding.unwrap().generation),
        rig.ctx().tool_credential_generation
    );
    assert_ne!(admission.scope.activation, 0);
    assert_eq!(admission.component, COMPONENT.as_slice());
    assert_eq!(admission.operation["name"], "add");
    assert_eq!(admission.operation["arguments_json"], "{}");
    assert_eq!(rig.record().await, before);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn an_equal_approval_keeps_the_store() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let first = rig.call(&rig.ctx()).await.unwrap();
    rig.kernel
        .sessions
        .change_plugins(rig.id, rig.approval(true))
        .await
        .unwrap();
    let second = rig.call(&rig.ctx()).await.unwrap();
    assert_eq!(first.scope.activation, second.scope.activation);
    assert!(Arc::ptr_eq(&first.scope, &second.scope));
    assert!(!first.scope.retired.is_cancelled());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_failed_withdrawal_can_retire_the_scope() {
    let rig = approved().await;
    let first = rig.scope().await;
    let saved = rig.record().await;
    let mut withdrawn = saved.clone();
    withdrawn.selection.extensions.clear();
    let result = rig
        .kernel
        .deps
        .plugins
        .insert_duplicate_selection(rig.id, withdrawn)
        .await;
    assert!(result.is_err());
    assert_eq!(saved, rig.record().await);
    assert!(first.retired.is_cancelled());
    assert_ne!(first.activation, rig.scope().await.activation);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn enable_after_disable_is_a_new_activation() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let first = rig.scope().await;
    rig.withdraw().await;
    rig.kernel
        .sessions
        .change_plugins(rig.id, rig.approval(true))
        .await
        .unwrap();
    let second = rig.scope().await;
    assert!(first.retired.is_cancelled());
    assert_ne!(first.activation, second.activation);
    rig.change(json!({"extensions":[{
        "op":"set_mode", "id":"notes", "mode":"tools_only",
        "digest":rig.entry.root, "grants":["tools","ui.session_panel"]
    }]}))
    .await;
    assert!(second.retired.is_cancelled());
    assert_ne!(second.activation, rig.scope().await.activation);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn withdrawal_and_new_approval_during_read_refuse_the_first_call() {
    let result = during_read(async |rig| {
        rig.withdraw().await;
        rig.kernel
            .sessions
            .change_plugins(rig.id, rig.approval(true))
            .await
            .unwrap();
    })
    .await;
    assert!(refused(result));
}

#[tokio::test]
async fn each_withdrawal_retires_the_scope() {
    use fleet_core::plugins::{ApprovalAction, ApprovalKey, ApprovalScope};

    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let plugins = &rig.kernel.deps.plugins;
    let first = rig.scope().await;
    rig.change(json!({"disable":["notes"]})).await;
    assert!(first.retired.is_cancelled());
    rig.change(json!({"enable":["notes"]})).await;
    let second = rig.scope().await;
    let key = ApprovalKey {
        scope: ApprovalScope::Session(rig.id),
        id: "notes".into(),
        generation: rig.record().await.generation,
    };
    plugins
        .edit_approval(key.clone(), ApprovalAction::Seen)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&second, &rig.scope().await));
    plugins
        .edit_approval(key, ApprovalAction::Disable)
        .await
        .unwrap();
    assert!(second.retired.is_cancelled());
    rig.kernel
        .sessions
        .change_plugins(rig.id, rig.approval(true))
        .await
        .unwrap();
    let third = rig.scope().await;
    plugins.remove("notes").await.unwrap();
    assert!(third.retired.is_cancelled());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn an_update_retires_each_session() {
    let mut rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let first = rig.scope().await;
    rig.id = SessionId::new();
    rig.create(HarnessKind::Claude, PermissionMode::FullAccess, None)
        .await;
    let sessions = &rig.kernel.sessions;
    sessions
        .change_plugins(rig.id, rig.approval(true))
        .await
        .unwrap();
    let second = sessions
        .extension_scope(
            rig.id,
            sessions.run_tool_generation(rig.id).unwrap(),
            &rig.record().await.selection.extensions[0],
            Some(u64::MAX),
        )
        .unwrap();
    fs::write(rig.dir.path().join("notes/README.md"), "new root").unwrap();
    rig.kernel.deps.plugins.update("notes").await.unwrap();
    assert!(first.retired.is_cancelled());
    assert!(second.retired.is_cancelled());
    rig.kernel.shutdown().await;
}

#[cfg(not(windows))]
#[tokio::test]
async fn replacing_a_wrapper_with_a_managed_server_retires_its_scope() {
    use fleet_core::import::{ImportOptions, ImportOutcome, ImportSourceKind};

    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let notes = rig.scope().await;
    let source = rig.dir.path().join("canopy");
    crate::import::tests::write_sample_canopy(&source, &[("search-tool", "Search")]);
    let wrapper = rig.dir.path().join("home/imports/canopy/canopy-mcp-search");
    let path = wrapper.join("plugin");
    fs::create_dir_all(path.join(".claude-plugin")).unwrap();
    fs::write(
        wrapper.join("import.json"),
        r#"{"version":1,"source":"canopy","items":["mcp:search-tool/default"]}"#,
    )
    .unwrap();
    fs::write(
        path.join(".claude-plugin/plugin.json"),
        r#"{"name":"canopy-mcp-search"}"#,
    )
    .unwrap();
    fs::write(
        path.join(".mcp.json"),
        r#"{"mcpServers":{"search":{"command":"npx","args":["-y","sample-mcp"]}}}"#,
    )
    .unwrap();
    fs::write(path.join("extension.wasm"), COMPONENT.as_slice()).unwrap();
    fs::copy(
        rig.dir.path().join("notes/fleet-extension.toml"),
        path.join("fleet-extension.toml"),
    )
    .unwrap();
    let (entry, _) = rig
        .kernel
        .deps
        .plugins
        .add(PluginSource::Path { path, root: None })
        .await
        .unwrap();
    rig.enable(&entry).await;
    let old = rig
        .kernel
        .admit_fixture(&rig.ctx(), &entry.name, "add", &json!({}))
        .await
        .unwrap();
    let report = rig
        .kernel
        .imports
        .apply(
            &RequestCtx::internal(),
            ImportSourceKind::Canopy,
            &source,
            vec!["mcp_migration:canopy-mcp-search".into()],
            ImportOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
    assert!(old.scope.retired.is_cancelled());
    assert!(!notes.retired.is_cancelled());
    rig.kernel.shutdown().await;
}

async fn enable_docs(rig: &Fixture) {
    let servers = &rig.kernel.deps.mcp_servers;
    let config = from_value(json!({
        "name":"docs", "source":{"kind":"user"}, "auth":{"kind":"none"},
        "transport":{"kind":"stdio","command":"example","args":[],"env":[]}
    }))
    .unwrap();
    servers.put(config, None).await.unwrap();
    rig.change(json!({"enable_mcp":["docs"]})).await;
}

#[tokio::test]
async fn an_unrelated_change_keeps_the_store() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let first = rig.scope().await;
    enable_docs(&rig).await;
    let servers = &rig.kernel.deps.mcp_servers;
    servers.remove("docs".parse().unwrap()).await.unwrap();
    let path = rig.dir.path().join("another");
    fs::create_dir_all(path.join(".claude-plugin")).unwrap();
    fs::write(
        path.join(".claude-plugin/plugin.json"),
        r#"{"name":"another"}"#,
    )
    .unwrap();
    rig.kernel
        .deps
        .plugins
        .add(PluginSource::Path { path, root: None })
        .await
        .unwrap();
    rig.change(json!({"enable":["another"]})).await;
    assert!(Arc::ptr_eq(&first, &rig.scope().await));
    assert!(!first.retired.is_cancelled());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_closed_session_leaves_no_store() {
    for park in [false, true] {
        let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
        let scope = rig.scope().await;
        let sessions = &rig.kernel.sessions;
        let (closing, release) = sessions.close_started_gate().arm(rig.id);
        let close = async {
            if park {
                sessions.park(rig.id).await
            } else {
                sessions.stop(rig.id).await
            }
        };
        let check = async {
            closing.await.unwrap();
            let retired = scope.retired.is_cancelled();
            release.send(()).unwrap();
            retired
        };
        tokio::pin!(close);
        let retired = tokio::select! {
            result = &mut close => panic!("session did not reach the close gate: {result:?}"),
            retired = check => retired,
        };
        close.await.unwrap();
        rig.kernel.shutdown().await;
        assert!(retired);
    }
}

struct Calls {
    workers: ExtWorkers,
    dispatch: Dispatch,
}

impl Calls {
    fn new() -> Self {
        Self::with_workers(crate::ext_worker::tests::built())
    }

    fn with_workers(workers: ExtWorkers) -> Self {
        Self {
            dispatch: workers.dispatch[0].clone(),
            workers,
        }
    }

    async fn watch_idle_store(&self) -> (Instant, tokio::sync::oneshot::Receiver<()>) {
        let mut slot = self.dispatch.0.lock().await;
        let running = slot.as_mut().unwrap();
        (running.last, running.stores[0].watcher.take().unwrap())
    }

    async fn hold_notes(&self) -> OwnedMutexGuard<Option<Running>> {
        let slot = Arc::clone(&self.dispatch.0).lock_owned().await;
        self.dispatch.1.lock().push("notes".into());
        slot
    }

    async fn invoke(&self, rig: &Fixture) -> Result<Value, WorkerError> {
        let ctx = rig.ctx();
        let call = rig.call(&ctx).await.unwrap();
        self.workers.invoke(&rig.kernel, &ctx, call).await
    }

    async fn another(&self, rig: &Fixture, name: &str) -> Result<Value, WorkerError> {
        let ctx = rig.ctx();
        let call = rig
            .kernel
            .admit_fixture(&ctx, name, "add", &json!({}))
            .await
            .unwrap();
        self.workers.invoke(&rig.kernel, &ctx, call).await
    }

    async fn count(&self, rig: &Fixture, expected: &str) {
        let reply = self.invoke(rig).await.unwrap();
        assert_eq!(reply["output"]["tool"]["Ok"], expected, "{reply}");
    }

    async fn leave_at(&self, rig: &Fixture, gate: &Gate) {
        let (reached, release) = gate.arm(rig.id);
        let mut call = Box::pin(self.invoke(rig));
        tokio::select! {
            ready = reached => ready.unwrap(),
            result = &mut call => panic!("call ended before the pause: {result:?}"),
        }
        drop(call);
        let _ = release.send(());
    }

    async fn replace(&self, rig: &Fixture, gate: &Gate, edit: impl AsyncFnOnce()) {
        let first = rig.scope().await;
        let (reached, release) = gate.arm(rig.id);
        let mut old = Box::pin(self.invoke(rig));
        tokio::select! {
            ready = reached => ready.unwrap(),
            result = &mut old => panic!("call ended before the pause: {result:?}"),
        }
        edit().await;
        let ctx = rig.ctx();
        let replacement = rig.call(&ctx).await.unwrap();
        assert!(first.retired.is_cancelled());
        assert_ne!(first.activation, replacement.scope.activation);
        let mut next = Box::pin(self.workers.invoke(&rig.kernel, &ctx, replacement));
        assert!(futures::poll!(next.as_mut()).is_pending());
        release.send(()).unwrap();
        assert_eq!(old.await, denied(true));
        assert_eq!(next.await.unwrap()["output"]["tool"]["Ok"], "1");
    }

    async fn paused(
        &self,
        rig: &Fixture,
        gate: &Gate,
        edit: impl AsyncFnOnce(),
    ) -> Result<Value, WorkerError> {
        let (reached, release) = gate.arm(rig.id);
        let mut call = Box::pin(self.invoke(rig));
        tokio::select! {
            ready = reached => ready.unwrap(),
            result = &mut call => panic!("call ended before the pause: {result:?}"),
        }
        edit().await;
        release.send(()).unwrap();
        call.await
    }
}

async fn approved() -> Fixture {
    Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await
}

pub(super) const PANEL_ROOT: &str =
    "1377fdf5f60d57d7491fa44b7de48cf9cd2f89366edc1e25528992cb8aff3eff";
pub(super) static AT_WRITER: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static ACCEPTED: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static WITHDRAWN: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static QUEUED: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static DISK_FULL: LazyLock<crate::test_gate::FailOnce> = LazyLock::new(Default::default);

fn panel() -> ExtensionAction {
    ExtensionAction::Panel {
        extension: "checklist".into(),
        tab: None,
    }
}

#[tokio::test]
async fn panel_reads_an_approved_parked_session() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::Ask, true).await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    rig.kernel.sessions.park(rig.id).await.unwrap();
    rig.kernel
        .queue()
        .workers
        .set(crate::ext_worker::tests::built())
        .unwrap();
    let wrong = ExtensionAction::Panel {
        extension: "probe".into(),
        tab: None,
    };
    assert_eq!(rig.run(&person(), wrong).await, REFUSED);
    let reply = json!(rig.run(&person(), panel()).await);
    assert_eq!(reply["kind"], "panel");
    assert_eq!(reply["tab"], "main");
    assert_eq!(reply["tabs"][1], json!({"id":"other","title":"Other"}));
    assert_eq!(reply["nodes"][1]["element"]["Text"], "0");
    assert_eq!(reply["nodes"][2]["element"]["Button"]["handle"], 7);
    let select = |tab: &str| ExtensionAction::Panel {
        extension: "checklist".into(),
        tab: Some(tab.into()),
    };
    let second = json!(rig.run(&person(), select("other")).await);
    assert_eq!(second["tab"], "other");
    assert_eq!(second["version"], reply["version"]);
    assert_eq!(
        rig.run(&person(), select("missing")).await,
        ExtensionOutcome::InvalidPanel
    );
    let id = rig.id;
    let db = &rig.kernel.deps.store;
    assert!(
        db.read(move |conn| fleet_store::plugins::extension_state(conn, id, "checklist"))
            .await
            .unwrap()
            .is_none()
    );
    db.write(WriteCmd::SaveExtensionState(
        id,
        "checklist".into(),
        fleet_store::plugins::ExtensionState {
            data: vec![b'9'],
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    let next = json!(rig.run(&person(), panel()).await);
    assert_ne!(reply["version"], next["version"]);
    assert_eq!(next["nodes"][1]["element"]["Text"], "9");
    rig.kernel
        .sessions
        .update(id, None, Some(true), None)
        .await
        .unwrap();
    assert_eq!(rig.run(&person(), panel()).await, REFUSED);
    rig.kernel.shutdown().await;
}

async fn saved_edit(calls: &Calls, rig: &Fixture, arguments: Value) -> Result<Value, WorkerError> {
    let ctx = rig.ctx();
    let call = rig
        .kernel
        .admit_fixture(&ctx, "checklist", "add", &arguments)
        .await
        .unwrap();
    calls.workers.invoke(&rig.kernel, &ctx, call).await
}

#[tokio::test]
async fn saved_lists_distinguish_missing_empty_and_full_transfers() {
    use fleet_store::plugins::{ExtensionState, extension_state};
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let calls = Calls::new();
    let db = &rig.kernel.deps.store;
    let id = rig.id;
    let read = || async {
        db.read(move |conn| extension_state(conn, id, "checklist"))
            .await
            .unwrap()
            .unwrap()
    };
    db.flush().await.unwrap();
    let before = db.stats().ops;
    let first = saved_edit(&calls, &rig, json!({"same":true}))
        .await
        .unwrap();
    assert_eq!(first["output"]["tool"]["Ok"], "0");
    assert_eq!(db.stats().ops, before);
    assert!(
        db.read(move |conn| extension_state(conn, id, "checklist"))
            .await
            .unwrap()
            .is_none()
    );
    saved_edit(&calls, &rig, json!({})).await.unwrap();
    assert_eq!(read().await.data, b"1");
    for (revision, data) in [(1, vec![]), (2, vec![b'3'; 1_048_576])] {
        db.write(WriteCmd::SaveExtensionState(
            id,
            "checklist".into(),
            ExtensionState {
                id: read().await.id,
                revision,
                data,
            },
        ))
        .await
        .unwrap();
        saved_edit(&calls, &rig, json!({})).await.unwrap();
        let row = read().await;
        if revision == 1 {
            assert_eq!((row.revision, row.data.len()), (2, 0));
        } else {
            assert_eq!(row.data.len(), 1_048_576);
            assert_eq!(row.data[0], b'4');
            assert!(row.data[1..].iter().all(|byte| *byte == b'3'));
        }
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn saved_lists_skip_snapshot_after_escaped_overflow_and_close_after_failure() {
    let rig = approved().await;
    Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    let source = include_str!("../../fleet-ext-host/fixtures/state.wat")
        .replace("      i32.const 0)", "      (if (i32.eq (local.get 3) (i32.const 7)) (then (i32.store (i32.const 8) (i32.const 200000)))) i32.const 0)")
        .replace("(local.set $left", "(if (i32.eq (i32.load8_u (i32.const 1024)) (i32.const 50)) (then unreachable)) (local.set $left");
    fs::write(
        rig.dir.path().join("checklist/extension.wasm"),
        wat::parse_str(source).unwrap(),
    )
    .unwrap();
    let plugins = &rig.kernel.deps.plugins;
    plugins.update("checklist").await.unwrap();
    rig.enable(&plugins.get("checklist").await.unwrap()).await;
    let calls = Calls::new();
    saved_edit(&calls, &rig, json!({})).await.unwrap();
    assert_eq!(
        saved_edit(&calls, &rig, json!({"x":1})).await.unwrap()["error"],
        "output"
    );
    assert_eq!(
        saved_edit(&calls, &rig, json!({})).await,
        Err(WorkerError::StateNotSaved)
    );
    assert_eq!(
        saved_edit(&calls, &rig, json!({"same":true}))
            .await
            .unwrap()["output"]["tool"]["Ok"],
        "1"
    );
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn saved_lists_survive_a_fifth_session_and_eviction_before_a_failed_start() {
    use crate::ext_worker::tests::{block_compile, released, spawned};
    let calls = Calls::new();
    let mut sessions = Vec::new();
    for _ in 0..5 {
        let rig = approved().await;
        let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
        rig.enable(&entry).await;
        assert_eq!(
            calls.another(&rig, "checklist").await.unwrap()["output"]["tool"]["Ok"],
            "1"
        );
        sessions.push(rig);
    }
    let first = &sessions[0];
    assert_eq!(
        calls.another(first, "checklist").await.unwrap()["output"]["tool"]["Ok"],
        "2"
    );
    let gone = {
        let slot = calls.dispatch.0.lock().await;
        let running = slot.as_ref().unwrap();
        assert!(running.stores.is_empty());
        released(&running.worker)
    };
    calls.count(first, "1").await;
    let third = Fixture::install(&first.kernel, first.dir.path(), "third").await;
    first.enable(&third).await;
    let permit = block_compile(&calls.workers);
    let mut ctx = first.ctx();
    ctx.meta.deadline_ms = Some(3_000);
    let call = first
        .kernel
        .admit_fixture(&ctx, "third", "add", &json!({}))
        .await
        .unwrap();
    let mut attempt = Box::pin(calls.workers.invoke(&first.kernel, &ctx, call));
    tokio::select! {
        _ = gone => {}
        reply = &mut attempt => panic!("worker did not leave before replacement: {reply:?}"),
    }
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    assert_eq!(attempt.await, Err(WorkerError::Busy));
    tokio::time::resume();
    drop(permit);
    assert_eq!(spawned(&calls.workers), 2);
    for (index, rig) in sessions.iter().enumerate() {
        let reply = calls.another(rig, "checklist").await.unwrap();
        assert_eq!(
            reply["output"]["tool"]["Ok"],
            if index == 0 { "3" } else { "2" }
        );
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn saved_lists_survive_worker_replacement_and_failed_withdrawal() {
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let calls = Calls::new();
    assert_eq!(
        saved_edit(&calls, &rig, json!({})).await.unwrap()["output"]["tool"]["Ok"],
        "1"
    );
    let mut withdrawn = rig.record().await;
    withdrawn.selection.extensions.clear();
    assert!(
        rig.kernel
            .deps
            .plugins
            .insert_duplicate_selection(rig.id, withdrawn)
            .await
            .is_err()
    );
    let replacement = Calls::new();
    assert_eq!(
        saved_edit(&replacement, &rig, json!({})).await.unwrap()["output"]["tool"]["Ok"],
        "2"
    );
    rig.change(json!({"extensions":[{"op":"disable","id":"checklist"}]}))
        .await;
    rig.enable(&entry).await;
    assert_eq!(
        saved_edit(&replacement, &rig, json!({})).await.unwrap()["output"]["tool"]["Ok"],
        "3"
    );
    fs::write(rig.dir.path().join("checklist/README.md"), "new root").unwrap();
    let plugins = &rig.kernel.deps.plugins;
    plugins.update("checklist").await.unwrap();
    rig.enable(&plugins.get("checklist").await.unwrap()).await;
    assert_eq!(
        calls.another(&rig, "checklist").await.unwrap()["output"]["tool"]["Ok"],
        "4"
    );
    rig.kernel.shutdown().await;
}

fn watch_panel(rig: &Fixture) -> crate::bus::Subscription {
    let filter = fleet_protocol::SubscriptionFilter {
        sessions: vec![rig.id],
        ..Default::default()
    };
    rig.kernel.bus().subscribe(filter, None).unwrap()
}

async fn panel_events(sub: &mut crate::bus::Subscription) -> usize {
    let mut count = 0;
    while let std::task::Poll::Ready(delivery) = futures::poll!(std::pin::pin!(sub.next())) {
        let Some(crate::bus::Delivery::Event(entry)) = delivery else {
            panic!("expected a journal event");
        };
        count += usize::from(entry.body.type_name() == "session_panel_changed");
    }
    count
}

#[tokio::test]
async fn saved_lists_ignore_an_unchanged_edit_and_refuse_overflow() {
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let calls = Calls::new();
    let mut events = watch_panel(&rig);
    saved_edit(&calls, &rig, json!({})).await.unwrap();
    assert_eq!(panel_events(&mut events).await, 1);
    let db = &rig.kernel.deps.store;
    db.flush().await.unwrap();
    let before = db.stats().ops;
    saved_edit(&calls, &rig, json!({"same":true}))
        .await
        .unwrap();
    assert_eq!(db.stats().ops, before);
    assert_eq!(panel_events(&mut events).await, 0);
    let failed = saved_edit(&calls, &rig, json!({"x":1})).await;
    assert_eq!(failed, Err(WorkerError::StateTooLarge));
    assert_eq!(
        json!(run::failure(&failed.unwrap_err())),
        json!({"kind":"state_too_large"})
    );
    assert_eq!(
        saved_edit(&calls, &rig, json!({})).await.unwrap()["output"]["tool"]["Ok"],
        "2"
    );
    rig.kernel.shutdown().await;
}

async fn saved_wrapper() -> (Fixture, Arc<Scope>, std::path::PathBuf) {
    let rig = Fixture::with_config(
        HarnessKind::Claude,
        DaemonConfig {
            canopy_roots: Some(Vec::new()),
            ..Default::default()
        },
    )
    .await;
    rig.create(HarnessKind::Claude, PermissionMode::FullAccess, None)
        .await;
    let source = rig.dir.path().join("canopy");
    crate::import::tests::write_sample_canopy(&source, &[("search-tool", "Search")]);
    let name = "canopy-mcp-search";
    let wrapper = rig.kernel.deps.paths.home.join("imports/canopy").join(name);
    let tree = wrapper.join("plugin");
    fs::create_dir_all(&tree).unwrap();
    fs::write(
        wrapper.join("import.json"),
        r#"{"version":1,"source":"canopy","items":["mcp:search-tool/default"]}"#,
    )
    .unwrap();
    fs::write(
        tree.join(".mcp.json"),
        r#"{"mcpServers":{"search":{"command":"npx","args":["-y","sample-mcp"]}}}"#,
    )
    .unwrap();
    let entry = Fixture::install_at(&rig.kernel, tree, name).await;
    rig.enable(&entry).await;
    let scope = rig
        .kernel
        .admit_fixture(&rig.ctx(), name, "add", &json!({}))
        .await
        .unwrap()
        .scope;
    rig.kernel
        .deps
        .store
        .write(WriteCmd::SaveExtensionState(
            rig.id,
            name.into(),
            fleet_store::plugins::ExtensionState::default(),
        ))
        .await
        .unwrap();
    (rig, scope, source)
}

async fn migrate_wrapper(rig: &Fixture, source: &std::path::Path) {
    use fleet_core::import::{ImportOptions, ImportOutcome, ImportSourceKind};
    let report = rig
        .kernel
        .imports
        .apply(
            &RequestCtx::internal(),
            ImportSourceKind::Canopy,
            source,
            vec!["mcp_migration:canopy-mcp-search".into()],
            ImportOptions::default(),
        )
        .await
        .unwrap();
    let result = &report.results[0];
    assert_eq!(result.outcome, ImportOutcome::Failed, "{result:?}");
    assert!(result.message.as_ref().unwrap().contains("1 saved list"));
}

#[tokio::test]
async fn saved_lists_refuse_migration_before_retiring_a_live_scope() {
    let (rig, scope, source) = saved_wrapper().await;
    migrate_wrapper(&rig, &source).await;
    assert!(!scope.retired.is_cancelled());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn saved_lists_do_not_wait_for_git_but_removal_and_import_do() {
    let (rig, scope, source) = saved_wrapper().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let plugins = &rig.kernel.deps.plugins;
    let (reached, _release) = plugins.before_clone.arm_any();
    let mut add = Box::pin(plugins.add(PluginSource::Git {
        url: source.display().to_string(),
        rev: None,
        subdir: None,
    }));
    tokio::select! {
        ready = reached => ready.unwrap(),
        _ = &mut add => panic!("Git ingestion did not start"),
    }
    let mut removal = Box::pin(plugins.remove("checklist"));
    let mut import = Box::pin(migrate_wrapper(&rig, &source));
    tokio::select! {
        () = plugins.waiting_for_catalog.notified() => (),
        _ = &mut removal => panic!("removal passed the clone"),
    }
    tokio::select! {
        () = plugins.waiting_for_catalog.notified() => (),
        () = &mut import => panic!("migration passed the clone"),
    }
    let calls = Calls::new();
    tokio::select! {
        edit = saved_edit(&calls, &rig, json!({})) => assert_eq!(edit.unwrap()["output"]["tool"]["Ok"], "1"),
        _ = &mut removal => panic!("removal passed the clone"),
        () = &mut import => panic!("migration passed the clone"),
    }
    drop(add);
    assert_eq!(removal.await.unwrap_err().code, ErrorCode::Conflict);
    import.await;
    assert!(!scope.retired.is_cancelled());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn saved_lists_stop_a_marketplace_before_its_first_write() {
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    saved_edit(&Calls::new(), &rig, json!({})).await.unwrap();
    let path = rig.dir.path().join("market");
    for name in ["aaa", "checklist"] {
        let manifest = path.join(name).join(".claude-plugin");
        fs::create_dir_all(&manifest).unwrap();
        fs::write(
            manifest.join("plugin.json"),
            json!({"name":name}).to_string(),
        )
        .unwrap();
    }
    let plugins = &rig.kernel.deps.plugins;
    let error = plugins
        .add_marketplace(PluginSource::Path { path, root: None }, &[])
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(
        plugins.get("aaa").await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert!(error.message.contains("checklist") && error.message.contains("source"));
    assert!(!error.message.contains("--delete-lists"));
    assert_eq!(plugins.get("checklist").await.unwrap().source, entry.source);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn saved_lists_refuse_removal_and_replacement_before_retiring_a_scope() {
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let calls = Calls::new();
    saved_edit(&calls, &rig, json!({})).await.unwrap();
    let scope = rig
        .kernel
        .admit_fixture(&rig.ctx(), "checklist", "add", &json!({}))
        .await
        .unwrap()
        .scope;
    let plugins = &rig.kernel.deps.plugins;
    assert!(plugins.remove("checklist").await.is_err());
    assert!(!scope.retired.is_cancelled());
    let path = rig.dir.path().join("other");
    fs::create_dir_all(path.join(".claude-plugin")).unwrap();
    fs::write(
        path.join(".claude-plugin/plugin.json"),
        r#"{"name":"checklist"}"#,
    )
    .unwrap();
    assert!(
        plugins
            .add(PluginSource::Path { path, root: None })
            .await
            .is_err()
    );
    assert!(!scope.retired.is_cancelled());
    assert_eq!(plugins.get("checklist").await.unwrap().source, entry.source);
    assert_eq!(
        saved_edit(&calls, &rig, json!({})).await.unwrap()["output"]["tool"]["Ok"],
        "2"
    );
    rig.kernel.shutdown().await;
}

async fn pause_saved_edit(
    rig: &Fixture,
    calls: &Calls,
    gate: &Gate,
    change: impl AsyncFnOnce(),
) -> Result<Value, WorkerError> {
    let (reached, release) = gate.arm(rig.id);
    let mut edit = Box::pin(saved_edit(calls, rig, json!({})));
    tokio::select! {
        ready = reached => ready.unwrap(),
        reply = &mut edit => panic!("edit ended before pause: {reply:?}"),
    }
    change().await;
    let _ = release.send(());
    edit.await
}

#[tokio::test]
async fn saved_lists_reject_a_first_save_after_removal_or_a_source_change() {
    for remove in [false, true] {
        let rig = approved().await;
        let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
        rig.enable(&entry).await;
        let calls = Calls::new();
        let result = pause_saved_edit(&rig, &calls, &AFTER_REPLY, async || {
            if remove {
                rig.kernel.deps.plugins.remove("checklist").await.unwrap();
            }
            let next =
                Fixture::install(&rig.kernel, &rig.dir.path().join("new"), "checklist").await;
            assert_eq!(entry.root, next.root);
            rig.enable(&next).await;
        })
        .await;
        assert_eq!(result, Err(WorkerError::StateNotSaved));
        let id = rig.id;
        assert!(
            rig.kernel
                .deps
                .store
                .read(move |conn| fleet_store::plugins::extension_state(conn, id, "checklist"))
                .await
                .unwrap()
                .is_none()
        );
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn saved_lists_require_current_rights_after_snapshot_and_at_the_writer() {
    for gate in [&AFTER_REPLY, &BEFORE_WRITE] {
        let rig = approved().await;
        let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
        rig.enable(&entry).await;
        let calls = Calls::new();
        let mut events = watch_panel(&rig);
        saved_edit(&calls, &rig, json!({})).await.unwrap();
        assert_eq!(panel_events(&mut events).await, 1);
        let result = pause_saved_edit(&rig, &calls, gate, async || rig.lower().await).await;
        assert_eq!(result, Err(WorkerError::StateNotSaved));
        assert_eq!(panel_events(&mut events).await, 0);
        assert_eq!(
            json!(run::failure(&result.unwrap_err())),
            json!({"kind":"state_not_saved"})
        );
        let id = rig.id;
        let row = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::plugins::extension_state(conn, id, "checklist"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((row.revision, row.data), (1, vec![b'1']));
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn saved_lists_refuse_expiry_at_the_writer_after_the_caller_check() {
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let calls = Calls::new();
    let result = pause_saved_edit(&rig, &calls, &BEFORE_WRITE, async || {
        tokio::time::sleep_until(Instant::now() + fleet_protocol::extension::EXCHANGE_LIMIT).await;
    })
    .await;
    assert_eq!(result, Err(WorkerError::StateNotSaved));
    let id = rig.id;
    assert!(
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::plugins::extension_state(conn, id, "checklist"))
            .await
            .unwrap()
            .is_none()
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn saved_lists_expire_without_ending_the_worker_or_writing() {
    for gate in [&AFTER_WRITE, &AFTER_REPLY] {
        let rig = approved().await;
        let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
        rig.enable(&entry).await;
        let other = approved().await;
        let other_entry = Fixture::install(&other.kernel, other.dir.path(), "checklist").await;
        other.enable(&other_entry).await;
        let calls = Calls::new();
        let ctx = other.ctx();
        let next = other
            .kernel
            .admit_fixture(&ctx, "checklist", "add", &json!({}))
            .await
            .unwrap();
        let mut waiting = Box::pin(calls.workers.invoke(&other.kernel, &ctx, next));
        let result = pause_saved_edit(&rig, &calls, gate, async || {
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            tokio::time::pause();
            tokio::time::advance(fleet_protocol::extension::EXCHANGE_LIMIT).await;
            tokio::time::resume();
        })
        .await;
        assert_eq!(result, Err(WorkerError::StateNotSaved));
        assert_eq!(waiting.await.unwrap()["output"]["tool"]["Ok"], "1");
        other.kernel.shutdown().await;
        let id = rig.id;
        assert!(
            rig.kernel
                .deps
                .store
                .read(move |conn| fleet_store::plugins::extension_state(conn, id, "checklist"))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            saved_edit(&calls, &rig, json!({})).await.unwrap()["output"]["tool"]["Ok"],
            "1"
        );
        assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn saved_lists_drop_a_withdrawn_edit_before_publication() {
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let calls = Calls::new();
    saved_edit(&calls, &rig, json!({})).await.unwrap();
    for gate in [&AFTER_WRITE, &AFTER_REPLY, &BEFORE_WRITE] {
        let result = pause_saved_edit(&rig, &calls, gate, async || {
            rig.change(json!({"extensions":[{"op":"disable","id":"checklist"}]}))
                .await;
        })
        .await;
        assert!(result.is_err());
        rig.enable(&entry).await;
    }
    assert_eq!(
        saved_edit(&calls, &rig, json!({})).await.unwrap()["output"]["tool"]["Ok"],
        "2"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn saved_lists_do_not_overwrite_an_incompatible_version() {
    let rig = approved().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "checklist").await;
    rig.enable(&entry).await;
    let calls = Calls::new();
    let db = &rig.kernel.deps.store;
    db.write(WriteCmd::SaveExtensionState(
        rig.id,
        "checklist".into(),
        fleet_store::plugins::ExtensionState {
            id: None,
            revision: 0,
            data: vec![b'!'],
        },
    ))
    .await
    .unwrap();
    let result = saved_edit(&calls, &rig, json!({})).await;
    assert_eq!(result, Err(WorkerError::StateUnreadable));
    rig.kernel.queue().workers.set(calls.workers).unwrap();
    assert_eq!(
        rig.run(&person(), panel()).await,
        ExtensionOutcome::StateUnreadable
    );
    assert_eq!(
        json!(run::failure(&result.unwrap_err())),
        json!({"kind":"state_unreadable"})
    );
    let id = rig.id;
    let old = db
        .read(move |conn| fleet_store::plugins::extension_state(conn, id, "checklist"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((old.revision, old.data), (1, vec![b'!']));
    rig.kernel.shutdown().await;
}

async fn approve_again(rig: &Fixture) {
    rig.kernel
        .sessions
        .change_plugins(rig.id, rig.approval(true))
        .await
        .unwrap();
}

fn denied(may_have_run: bool) -> Result<Value, WorkerError> {
    Err(WorkerError::Denied { may_have_run })
}

fn busy(result: &ServiceResult<Admission>) -> bool {
    matches!(result, Err(error) if error.code == ErrorCode::ResourceExhausted && error.not_sent)
}

async fn install_probe(rig: &Fixture) {
    let entry = install_unapproved_probe(rig).await;
    enable_probe(rig, &entry).await;
}

const NATIVE: &str = "ext_probe__read";

fn listed(host: &Arc<dyn ToolHost>) -> bool {
    host.tools().iter().any(|tool| tool.name == NATIVE)
}

impl Fixture {
    async fn turn(&self, text: &str) -> Arc<dyn ToolHost> {
        self.run_turn(text).await;
        self.driver.host.lock().clone().unwrap()
    }

    async fn run_turn(&self, text: &str) {
        let sessions = &self.kernel.sessions;
        let input = fleet_core::event::TurnInput::text(text);
        let turn = sessions.send_turn(&person(), self.id, input).await.unwrap();
        self.wait_turn(turn).await;
    }

    async fn wait_turn(&self, turn: fleet_core::TurnId) {
        let sessions = &self.kernel.sessions;
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let row = sessions.get(self.id).await.unwrap();
                if row.state == fleet_core::model::SessionState::Idle
                    && row.last_turn.is_some_and(|last| last.turn == turn)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    async fn reopen_host(&self) -> Arc<dyn ToolHost> {
        let sessions = &self.kernel.sessions;
        let release = sessions.unpinned(self.id).unwrap();
        sessions.park(self.id).await.unwrap();
        // The old lease removes its empty pin directory off-thread.
        tokio::time::timeout(std::time::Duration::from_secs(10), release.cancelled())
            .await
            .unwrap();
        sessions
            .resume(&person(), self.id, fleet_protocol::StopScope::Session)
            .await
            .unwrap();
        self.driver.host.lock().clone().unwrap()
    }

    fn native_worker(&self) {
        self.kernel
            .queue()
            .workers
            .set(crate::ext_worker::tests::built())
            .unwrap();
    }

    async fn native(&self) -> Arc<dyn ToolHost> {
        install_probe(self).await;
        let host = self.reopen_host().await;
        let tools = host.tools();
        let probe = tools.iter().find(|tool| tool.name == NATIVE).unwrap();
        assert_eq!(probe.description, "Return zero.");
        assert_eq!(probe.input_schema, json!({"type":"object"}));
        self.native_worker();
        assert_eq!(native_read(&host).await, ToolOutput::ok("0"));
        host
    }

    async fn remove_probe(&self) {
        self.change(json!({"extensions":[{"op":"disable","id":"probe"}]}))
            .await;
    }
}

async fn native_read(host: &Arc<dyn ToolHost>) -> ToolOutput {
    host.call(fleet_harness::ToolCallCtx::default(), NATIVE, json!({}))
        .await
}

async fn native_refused(host: &Arc<dyn ToolHost>) {
    let expected = ToolOutput::error("Extension tool call refused.");
    assert_eq!(native_read(host).await, expected);
}

async fn unlisted(host: &Arc<dyn ToolHost>) {
    let tools = host.tools();
    assert!(!tools.iter().any(|tool| tool.name == NATIVE));
    let names: Vec<_> = tools.iter().map(|tool| tool.name.as_str()).collect();
    let expected = format!(
        "unknown tool `{NATIVE}`; the fleet tools are: {}",
        names.join(", ")
    );
    let answer = native_read(host).await;
    assert!(answer.is_error);
    let error = serde_json::from_str::<Value>(&answer.text).unwrap();
    assert_eq!(error["error"]["message"], expected);
}

#[tokio::test]
async fn native_restart_uses_authorized_not_shown_mode() {
    use PermissionMode::{FullAccess, Plan};
    for modes in [(Plan, FullAccess), (FullAccess, Plan)] {
        let rig = approved().await;
        let entry = install_unapproved_probe(&rig).await;
        rig.change(json!({"enable":["probe"]})).await;
        let bare = rig.reopen_host().await;
        rig.kernel.sessions.set_test_modes(rig.id, modes);
        enable_probe(&rig, &entry).await;
        let after = rig.turn("apply").await;
        let unchanged = Arc::ptr_eq(&bare, &after);
        assert_eq!(unchanged, modes.1 == Plan, "(shown, authorized): {modes:?}");
        if unchanged {
            unlisted(&after).await;
        } else {
            rig.native_worker();
            assert_eq!(native_read(&after).await, ToolOutput::ok("0"));
        }
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn native_next_turn_tracks_approval_and_withdrawal() {
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use futures::FutureExt;

    let rig = Fixture::new(HarnessKind::Claude).await;
    rig.create(HarnessKind::Claude, PermissionMode::FullAccess, None)
        .await;
    assert_eq!(*rig.driver.fingerprint.lock(), None);
    let entry = install_unapproved_probe(&rig).await;
    rig.change(json!({"enable":["probe"]})).await;
    let bare = rig.reopen_host().await;
    let before = rig.driver.fingerprint.lock().clone();
    let expected = "85abb69327730336a3109ff33362d6245f75dce474cbe284e039a8930d4ef0a5";
    assert_eq!(before.as_deref(), Some(expected));
    let (running, finish) = rig.kernel.sessions.turn_settlement_gate().arm(rig.id);
    let approve = async {
        running.await.unwrap();
        enable_probe(&rig, &entry).await;
        unlisted(&bare).await;
        finish.send(()).unwrap();
    };
    let (held, ()) = tokio::join!(rig.turn("before approval"), approve);
    assert!(Arc::ptr_eq(&held, &bare));
    let listed = rig.turn("approved").await;
    assert!(listed.tools().iter().any(|tool| tool.name == NATIVE));
    rig.native_worker();
    assert_eq!(native_read(&listed).await, ToolOutput::ok("0"));
    let declared = rig.driver.fingerprint.lock().clone();
    assert_ne!(declared, before);
    rig.change(
        json!({"extensions":[{"op":"set_mode","id":"probe","mode":"tools_only",
        "digest":entry.root,"grants":["tools"]}]}),
    )
    .await;
    let listed = rig.turn("tools only").await;
    assert_ne!(*rig.driver.fingerprint.lock(), declared);
    assert_eq!(native_read(&listed).await, ToolOutput::ok("0"));
    rig.remove_probe().await;
    native_refused(&listed).await;
    let mut events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    unlisted(&rig.turn("withdrawn").await).await;
    let mut notices = Vec::new();
    while let Some(Some(delivery)) = events.next().now_or_never() {
        if matches!(delivery, crate::bus::Delivery::Lagged) {
            break;
        }
        if let crate::bus::Delivery::Event(entry) = delivery
            && let EventBody::Session { event, .. } = entry.body.as_ref()
            && event.session == rig.id
            && let EventKind::Notice { notice } = &event.kind
            && notice.code.starts_with("plugin")
        {
            notices.push((notice.code.clone(), notice.message.clone()));
        }
    }
    assert_eq!(
        *rig.driver.fingerprint.lock(),
        before,
        "plugin notices: {notices:?}"
    );
    enable_probe(&rig, &entry).await;
    rig.enable(&install_example(&rig, "checklist").await).await;
    let both = rig.turn("both").await.tools();
    assert!(both.iter().any(|tool| tool.name == NATIVE));
    rig.remove_probe().await;
    let remaining = rig.turn("checklist only").await.tools();
    assert!(!remaining.iter().any(|tool| tool.name == NATIVE));
    for name in ["ext_checklist__add", "ext_checklist__list"] {
        assert!(both.iter().any(|tool| tool.name == name));
        assert!(remaining.iter().any(|tool| tool.name == name));
    }
    rig.kernel.shutdown().await;
}

enum ExtraChange {
    Plugin,
    ManagedServer,
}

#[tokio::test]
async fn native_recovery_defers_only_a_probe_change() {
    for (early, extra) in [
        (true, None),
        (false, None),
        (true, Some(ExtraChange::Plugin)),
        (true, Some(ExtraChange::ManagedServer)),
    ] {
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            Box::pin(recover_probe(early, extra)),
        )
        .await
        .unwrap();
    }
}

async fn recover_probe(early: bool, extra: Option<ExtraChange>) {
    use fleet_core::event::ItemBody;
    use fleet_core::model::{Interruption, InterruptionCause};
    use fleet_protocol::page::PageRequest;
    let rig = approved().await;
    rig.native().await;
    let sessions = &rig.kernel.sessions;
    let store = &rig.kernel.deps.store;
    let id = rig.id;
    let release = sessions.unpinned(id).unwrap();
    sessions.park(id).await.unwrap();
    release.cancelled().await;
    let mut row = sessions.get(id).await.unwrap();
    let at = fleet_core::Timestamp::now();
    row.interrupted = Some(Box::new(Interruption {
        at,
        cause: InterruptionCause::Crash,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    }));
    store.write(WriteCmd::UpsertSession(row)).await.unwrap();
    let (ready, resume) = sessions.reopen_opened_pause().arm(id);
    let mixed = extra.is_some();
    let checked = (!early).then(|| sessions.turn_checks_pause().arm(id));
    let change = async {
        ready.await.unwrap();
        let host = rig.driver.host.lock().clone().unwrap();
        assert!(listed(&host));
        let resume = if let Some((prepared, dispatch)) = checked {
            rig.withdraw().await;
            resume.send(()).unwrap();
            prepared.await.unwrap();
            dispatch
        } else {
            resume
        };
        rig.remove_probe().await;
        match extra {
            Some(ExtraChange::Plugin) => rig.change(json!({"disable":["notes"]})).await,
            Some(ExtraChange::ManagedServer) => enable_docs(&rig).await,
            None => {}
        }
        resume.send(()).unwrap();
        host
    };
    let ctx = RequestCtx::internal();
    let recover = sessions.continue_interrupted_guarded(&ctx, id, at, None, None);
    let (result, host) = tokio::join!(recover, change);
    if mixed {
        assert!(
            result
                .unwrap_err()
                .message
                .contains("closed before continuation")
        );
        assert!(sessions.get(id).await.unwrap().interrupted.is_some());
    } else {
        rig.wait_turn(result.unwrap()).await;
        assert!(sessions.get(id).await.unwrap().interrupted.is_none());
        assert!(Arc::ptr_eq(&host, rig.driver.host.lock().as_ref().unwrap()));
        native_refused(&host).await;
        unlisted(&rig.turn("ordinary").await).await;
        let page = sessions
            .transcript(id, PageRequest::first(50))
            .await
            .unwrap();
        assert_eq!(
            page.items
                .iter()
                .any(|item| matches!(&item.body, ItemBody::Notice(notice)
            if notice.code == "plugins_deferred" && notice.message.contains("next"))),
            early
        );
    }
    let turns = store
        .read(move |conn| fleet_store::turns::list(conn, id, &fleet_store::Page::first(3)))
        .await
        .unwrap();
    assert_eq!(turns.rows.len(), if mixed { 0 } else { 2 });
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_next_turn_after_update_even_if_the_original_files_return() {
    let rig = approved().await;
    let listed = rig.native().await;
    let path = rig.dir.path().join("probe/.claude-plugin/plugin.json");
    let original = fs::read_to_string(&path).unwrap();
    for contents in [format!("{original} "), original] {
        fs::write(&path, contents).unwrap();
        let (_, change) = rig.kernel.deps.plugins.update("probe").await.unwrap();
        rig.kernel
            .sessions
            .plugins_catalog_changed(change.affected_sessions)
            .await;
    }
    assert_eq!(
        rig.kernel.deps.plugins.get("probe").await.unwrap().root,
        PROBE_ROOT
    );
    native_refused(&listed).await;
    unlisted(&rig.turn("updated").await).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_next_turn_defers_for_background_work_and_delegates() {
    for background in [false, true] {
        let rig = approved().await;
        let host = rig.native().await;
        if background {
            rig.turn("!background shell work").await;
        } else {
            rig.kernel.sessions.set_active_delegates(rig.id, 1);
        }
        rig.remove_probe().await;
        let held = rig.turn("!background clear").await;
        assert!(Arc::ptr_eq(&held, &host));
        native_refused(&held).await;
        rig.kernel.sessions.set_active_delegates(rig.id, 0);
        unlisted(&rig.turn("ready").await).await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn native_only_the_current_open_can_call() {
    use fleet_harness::ToolHostResolver;

    let rig = approved().await;
    let routes = rig.kernel.broker.routes();
    routes.set_endpoint("http://127.0.0.1:1/s/mcp");
    let old = rig.native().await;
    let host = rig.reopen_host().await;
    native_refused(&old).await;
    assert_eq!(native_read(&host).await, ToolOutput::ok("0"));
    let http = rig.driver.http.lock().clone().unwrap();
    let route = routes.resolve(&http.bearer).unwrap();
    unlisted(&route).await;
    rig.remove_probe().await;
    native_refused(&host).await;
    enable_probe(&rig, &rig.kernel.deps.plugins.get("probe").await.unwrap()).await;
    assert_eq!(native_read(&host).await, ToolOutput::ok("0"));
    rig.remove_probe().await;
    let bare = rig.reopen_host().await;
    enable_probe(&rig, &rig.kernel.deps.plugins.get("probe").await.unwrap()).await;
    unlisted(&bare).await;
    assert_eq!(
        native_read(&rig.reopen_host().await).await,
        ToolOutput::ok("0")
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_plan_checks_authority_and_live_process_and_session_modes() {
    lower_mode(PermissionMode::Plan).await;
}

#[tokio::test]
async fn native_ask_checks_authority_and_live_process_and_session_modes() {
    lower_mode(PermissionMode::Ask).await;
}

#[tokio::test]
async fn native_accept_edits_checks_authority_and_live_process_and_session_modes() {
    lower_mode(PermissionMode::AcceptEdits).await;
}

async fn lower_mode(mode: PermissionMode) {
    let rig = approved().await;
    let host = rig.native().await;
    let kernel = &rig.kernel;
    let generation = kernel.sessions.run_tool_generation(rig.id).unwrap();
    let ctx = RequestCtx {
        native_extension: Some(Arc::new((rig.id, generation))),
        ..RequestCtx::internal()
    };
    let target = kernel.extension_target(&ctx, None).await.unwrap();
    let authority = || kernel.extension_authority(&ctx, target);
    let live = || {
        let epoch = kernel.deps.credentials.authority_generation();
        kernel.extension_at_epoch(&ctx, target, "probe", epoch, Some(1))
    };
    authority().await.unwrap();
    assert!(live().await.unwrap().is_some());
    rig.kernel
        .sessions
        .update_settings(
            rig.id,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(mode),
            None,
        )
        .await
        .unwrap();
    for error in [authority().await.err(), live().await.err()] {
        let error = error.unwrap();
        assert_eq!(error.code, ErrorCode::Unauthorized);
        assert_eq!(error.message, "extension tool call refused");
    }
    assert!(!listed(&host));
    native_refused(&host).await;
    unlisted(&rig.reopen_host().await).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_list_tracks_the_process_floor_from_open() {
    use fleet_core::Change::Keep;
    let rig = approved().await;
    let host = rig.native().await;
    assert!(*rig.driver.listed_at_open.lock());
    let sessions = &rig.kernel.sessions;
    let (ready, resume) = sessions.before_settings_edit().arm(rig.id);
    let before = async {
        ready.await.unwrap();
        assert!(listed(&host));
        assert_eq!(native_read(&host).await, ToolOutput::ok("0"));
        resume.send(()).unwrap();
    };
    tokio::join!(rig.lower(), before);
    assert!(!listed(&host));
    native_refused(&host).await;
    sessions
        .update_settings(rig.id, Keep, Keep, Some(PermissionMode::FullAccess), None)
        .await
        .unwrap();
    assert!(!listed(&host));
    native_refused(&host).await;
    let reused = rig.reopen_host().await;
    assert!(!*rig.driver.listed_at_open.lock());
    native_refused(&reused).await;
    let mut child = std::process::Command::new("cat")
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    *rig.driver.pid.lock() = Some(child.id());
    let fresh = rig.reopen_host().await;
    assert!(*rig.driver.listed_at_open.lock());
    assert!(listed(&fresh));
    assert_eq!(native_read(&fresh).await, ToolOutput::ok("0"));
    child.wait().unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_codex_has_only_the_base_tools() {
    let rig = Fixture::approved(HarnessKind::Codex, PermissionMode::FullAccess, true).await;
    assert_eq!(*rig.driver.fingerprint.lock(), None);
    let entry = install_unapproved_probe(&rig).await;
    rig.change(json!({"enable":["probe"]})).await;
    let bare = rig.reopen_host().await;
    let before = rig.driver.fingerprint.lock().clone().unwrap();
    enable_probe(&rig, &entry).await;
    assert!(Arc::ptr_eq(&bare, &rig.turn("approved").await));
    unlisted(&rig.reopen_host().await).await;
    assert_eq!(rig.driver.fingerprint.lock().as_ref(), Some(&before));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_unknown_origin_omits_the_tool() {
    let rig = approved().await;
    let host = rig.native().await;
    let invalid = WriteCmd::PutKv {
        key: "remote.slack/fixture".into(),
        value: b"[".to_vec(),
    };
    rig.kernel.deps.store.write(invalid).await.unwrap();
    let remote = rig.kernel.remote_control();
    remote.reset_test_root_import().await;
    assert_eq!(remote.root_mark(rig.id).await.unwrap(), None);
    native_refused(&host).await;
    unlisted(&rig.reopen_host().await).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_requires_local_input() {
    let rig = approved().await;
    let host = rig.native().await;
    rig.kernel
        .remote_control()
        .mark_external_root(rig.id)
        .await
        .unwrap();
    let refusal = ExtensionOutcome::Refused {
        outside_input: true,
    };
    let expected = ToolOutput::error(refusal.error_note().unwrap().1);
    assert_eq!(native_read(&host).await, expected);
    let bare = rig.reopen_host().await;
    unlisted(&bare).await;
    rig.remove_probe().await;
    enable_probe(&rig, &rig.kernel.deps.plugins.get("probe").await.unwrap()).await;
    assert!(Arc::ptr_eq(&bare, &rig.turn("external").await));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_requires_the_fleet_grant() {
    let rig = approved().await;
    let host = rig.native().await;
    GRANT_REMOVED.arm(rig.id);
    native_refused(&host).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_requires_the_tools_grant() {
    let rig = approved().await;
    let host = rig.native().await;
    let mut record = rig.record().await;
    record
        .selection
        .extensions
        .iter_mut()
        .find(|item| item.id == "probe")
        .unwrap()
        .grants
        .clear();
    rig.kernel
        .deps
        .store
        .write(WriteCmd::PutPluginSelection {
            scope: SelectionScope::Session(rig.id),
            record,
        })
        .await
        .unwrap();
    native_refused(&host).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_requires_the_pinned_root_even_after_approval() {
    let rig = approved().await;
    let host = rig.native().await;
    let plugins = &rig.kernel.deps.plugins;
    fs::write(rig.dir.path().join("probe/extra.txt"), "changed").unwrap();
    plugins.update("probe").await.unwrap();
    enable_probe(&rig, &plugins.get("probe").await.unwrap()).await;
    native_refused(&host).await;
    unlisted(&rig.reopen_host().await).await;
    rig.kernel.shutdown().await;
}

async fn install_unapproved_probe(rig: &Fixture) -> PluginEntry {
    install_example(rig, "probe").await
}

async fn install_example(rig: &Fixture, name: &str) -> PluginEntry {
    let path = rig.dir.path().join(name);
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/extensions")
        .join(name);
    fs::create_dir_all(path.join(".claude-plugin")).unwrap();
    if name == "checklist" {
        fs::copy(source.join(".gitattributes"), path.join(".gitattributes")).unwrap();
    }
    for file in [
        ".claude-plugin/plugin.json",
        "fleet-extension.toml",
        "extension.wasm",
    ] {
        fs::copy(source.join(file), path.join(file)).unwrap();
    }
    let plugins = &rig.kernel.deps.plugins;
    let (entry, _) = plugins
        .add(PluginSource::Path {
            path: path.clone(),
            root: None,
        })
        .await
        .unwrap();
    entry
}

async fn enable_probe(rig: &Fixture, entry: &PluginEntry) {
    rig.change(json!({"enable":["probe"],"extensions":[{
        "op":"enable","id":"probe","mode":"declared","digest":entry.root,"grants":["tools"]
    }]}))
    .await;
}

fn probe_call() -> ExtensionAction {
    ExtensionAction::Call {
        extension: "probe".into(),
        tool: "read".into(),
        arguments: from_value(json!({"input":"argument-marker"})).unwrap(),
    }
}

impl Fixture {
    async fn run(&self, ctx: &RequestCtx, action: ExtensionAction) -> ExtensionOutcome {
        let session = matches!(ctx.caller, Caller::Person).then_some(self.id);
        let (outcome, audit) = self
            .kernel
            .run_extension(ctx, RunExtension { session, action }, Some(Instant::now()))
            .await;
        audit.delivered(&outcome);
        outcome
    }
}

fn person() -> RequestCtx {
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Person;
    ctx.direct_proof = true;
    ctx.client.kind = ClientKind::Cli;
    ctx
}

#[tokio::test]
async fn only_direct_clients_can_act_as_a_person() {
    let rig = approved().await;
    install_probe(&rig).await;
    for kind in [
        ClientKind::McpStdio,
        ClientKind::McpHttp,
        ClientKind::Gui,
        ClientKind::Cli,
        ClientKind::Remote,
        ClientKind::Other,
    ] {
        let mut ctx = person();
        ctx.client.kind = kind;
        let eligible = matches!(kind, ClientKind::Gui | ClientKind::Cli);
        let result = rig.run(&ctx, ExtensionAction::List).await;
        if eligible {
            assert!(matches!(result, ExtensionOutcome::Extensions { .. }));
        } else {
            assert_eq!(result, REFUSED, "{kind:?}");
            assert_eq!(rig.run(&ctx, probe_call()).await, REFUSED);
        }
        let mut agent = rig.ctx();
        agent.client.kind = kind;
        if kind != ClientKind::Cli {
            assert_eq!(rig.run(&agent, ExtensionAction::List).await, REFUSED);
        }
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn an_inherited_proof_is_not_a_person_for_extensions() {
    let rig = approved().await;
    let mut ctx = person();
    ctx.direct_proof = false;
    assert!(ctx.is_direct_person());
    assert!(refused(rig.selected(&ctx, Some(rig.id)).await));
    assert_eq!(rig.run(&ctx, ExtensionAction::List).await, REFUSED);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn discovery_refuses_an_approval_retired_while_waiting_for_the_selection_lock() {
    let rig = approved().await;
    install_probe(&rig).await;
    let ctx = person();
    let (read, release) = BEFORE_RECHECK.arm(rig.id);
    let mut pending = Box::pin(rig.run(&ctx, ExtensionAction::List));
    tokio::select! {
        ready = read => ready.unwrap(),
        result = &mut pending => panic!("no discovery read: {result:?}"),
    }
    let guard = rig.kernel.deps.plugins.selection_lock().lock_owned().await;
    release.send(()).unwrap();
    assert!(futures::poll!(&mut pending).is_pending());
    rig.kernel
        .sessions
        .selection_changing(rig.id, &PluginSelection::default());
    drop(guard);
    let outcome = pending.await;
    assert_ne!(
        outcome,
        ExtensionOutcome::Busy,
        "a retired approval is not busy"
    );
    assert_eq!(outcome, REFUSED);
    assert!(rig.kernel.queue().workers.get().is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn service_discovery_checks_selection_and_never_starts_a_worker() {
    use ExtensionAction::{List, Tools};
    let rig = approved().await;
    let person = person();
    let agent = rig.ctx();
    let tools = Tools {
        extension: "probe".into(),
    };
    let empty = ExtensionOutcome::Extensions {
        extensions: vec![],
        temporary: true,
    };
    assert_eq!(rig.run(&agent, List).await, empty);
    let mut no_peer = agent.clone();
    no_peer.list_peer = None;
    let target = rig.kernel.extension_target(&agent, None).await.unwrap();
    let epoch = rig.kernel.deps.credentials.authority_generation();
    let _binding = rig.lower_other_floor();
    let proof = target.check(
        &rig.kernel,
        &no_peer,
        &mut ToolRetry::default(),
        Some(epoch),
        false,
        Some,
    );
    assert!(matches!(proof, Ok(Some(Err(error))) if error.code == ErrorCode::Unauthorized));
    assert_eq!(rig.run(&no_peer, List).await, REFUSED);
    install_probe(&rig).await;
    for ctx in [&person, &agent] {
        assert_eq!(
            rig.run(ctx, List).await,
            ExtensionOutcome::Extensions {
                extensions: vec!["probe".into()],
                temporary: true
            }
        );
        let result = rig.run(ctx, tools.clone()).await;
        assert_eq!(
            serde_json::to_value(result).unwrap(),
            json!({
                "kind":"tools", "temporary":true, "tools":[{
                    "name":"read", "description":"Return zero.", "input_schema":{"type":"object"}
                }]
            })
        );
    }
    let (read, release) = BEFORE_RECHECK.arm(rig.id);
    let mut pending = Box::pin(rig.run(&person, tools.clone()));
    tokio::select! {
        ready = read => ready.unwrap(),
        result = &mut pending => panic!("no discovery read: {result:?}"),
    }
    rig.change(json!({"extensions":[{"op":"disable","id":"probe"}]}))
        .await;
    assert_eq!(rig.run(&agent, List).await, empty);
    enable_probe(&rig, &rig.kernel.deps.plugins.get("probe").await.unwrap()).await;
    release.send(()).unwrap();
    assert_eq!(pending.await, REFUSED);
    rig.lower().await;
    for action in [List, tools, probe_call()] {
        assert_eq!(rig.run(&agent, action).await, REFUSED);
    }
    assert!(rig.kernel.queue().workers.get().is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn service_returns_the_same_refusal_before_install_and_without_approval() {
    let rig = approved().await;
    let ctx = rig.ctx();
    rig.call(&ctx).await.unwrap();
    let output = rig.dir.path().join("audit.jsonl");
    let subscriber = tracing_subscriber::fmt()
        .with_writer(fs::File::create(&output).unwrap())
        .json()
        .finish();
    test_tempdir::keep_log_lines();
    let capture = tracing::subscriber::set_default(subscriber);
    let ask = async || {
        let mut replies = vec![];
        for action in [probe_call(), socket::tools(), ExtensionAction::List] {
            replies.push(json!(rig.run(&ctx, action).await));
        }
        replies
    };
    let absent = ask().await;
    let entry = install_unapproved_probe(&rig).await;
    let never_approved = ask().await;
    enable_probe(&rig, &entry).await;
    rig.change(json!({"extensions":[{"op":"disable","id":"probe"}]}))
        .await;
    let unapproved = ask().await;
    drop(capture);
    assert_eq!(absent[..2], vec![json!({"kind":"refused"}); 2]);
    assert_eq!([never_approved, unapproved], [absent.clone(), absent]);
    let audit: Vec<_> = fs::read_to_string(output)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|entry| {
            entry["target"] == "fleet::audit" && entry["fields"]["message"] == "run_extension"
        })
        .map(|mut entry| entry["fields"].take())
        .collect();
    let fields = json!({
        "message":"run_extension", "caller":"session", "phase":"call", "result":"refused"
    });
    assert_eq!(audit[0], fields);
    assert_eq!(audit, [&audit[..3]; 3].concat());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_stop_before_the_call_is_unavailable_not_refused() {
    let rig = approved().await;
    install_probe(&rig).await;
    let workers = crate::ext_worker::tests::built();
    rig.kernel.queue().workers.set(workers).unwrap();
    for gate in [&DURING_READ, &BEFORE_WRITE] {
        let ctx = rig.ctx();
        let (reached, release) = gate.arm(rig.id);
        let mut call = Box::pin(rig.run(&ctx, probe_call()));
        tokio::select! {
            ready = reached => ready.unwrap(),
            result = &mut call => panic!("early reply: {result:?}"),
        }
        ctx.cancel.cancel();
        release.send(()).unwrap();
        assert_eq!(call.await, ExtensionOutcome::Unavailable);
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn service_audits_results_without_input_or_unchecked_names() {
    let rig = approved().await;
    install_probe(&rig).await;
    let workers = crate::ext_worker::tests::built();
    rig.kernel.queue().workers.set(workers.clone()).unwrap();
    let ctx = rig.ctx();
    let output = rig.dir.path().join("audit.jsonl");
    let subscriber = tracing_subscriber::fmt()
        .with_writer(fs::File::create(&output).unwrap())
        .json()
        .finish();
    test_tempdir::keep_log_lines();
    let capture = tracing::subscriber::set_default(subscriber);
    let bad = ExtensionAction::Tools {
        extension: "unchecked-marker".into(),
    };
    assert_eq!(rig.run(&ctx, bad).await, REFUSED);
    let claim = SessionId::new();
    let mut unverified = person();
    unverified.caller = Caller::Unverified {
        conflicting_session_evidence: false,
    };
    let request = RunExtension {
        session: Some(claim),
        action: ExtensionAction::List,
    };
    let (outcome, audit) = rig
        .kernel
        .run_extension(&person(), request.clone(), Some(Instant::now()))
        .await;
    assert_eq!(outcome, REFUSED);
    audit.delivered(&outcome);
    let _ = rig
        .kernel
        .run_extension(&unverified, request, Some(Instant::now()))
        .await;
    let (reading, release) = DURING_READ.arm(rig.id);
    let mut waiting = Box::pin(rig.run(&ctx, probe_call()));
    tokio::select! {
        event = reading => event.unwrap(),
        result = &mut waiting => panic!("missing read: {result:?}"),
    }
    drop(waiting);
    release.send(()).unwrap();
    assert_eq!(crate::ext_worker::tests::spawned(&workers), 0);
    assert_eq!(
        rig.run(&ctx, probe_call()).await,
        ExtensionOutcome::Result {
            text: "0".into(),
            is_error: false,
            temporary: true
        }
    );
    let request = RunExtension {
        session: None,
        action: probe_call(),
    };
    let (outcome, undelivered) = rig
        .kernel
        .run_extension(&ctx, request, Some(Instant::now()))
        .await;
    assert_eq!(
        outcome,
        ExtensionOutcome::Result {
            text: "0".into(),
            is_error: false,
            temporary: true
        }
    );
    drop(undelivered);
    drop(capture);
    let log = fs::read_to_string(output).unwrap();
    let audit: Vec<_> = log
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|entry| {
            entry["target"] == "fleet::audit" && entry["fields"]["message"] == "run_extension"
        })
        .map(|mut entry| entry["fields"].take())
        .collect();
    assert!(!log.contains(&claim.to_string()));
    let expected = [
        ("session", "tools", "refused", None),
        ("person", "list", "refused", None),
        ("unverified", "list", "abandoned", None),
        ("session", "call", "abandoned", None),
        ("session", "call", "success", Some(rig.id)),
        ("session", "call", "abandoned", Some(rig.id)),
    ];
    assert_eq!(audit.len(), expected.len(), "{audit:?}");
    for (row, (caller, phase, result, session)) in audit.into_iter().zip(expected) {
        let mut fields = json!({
            "message": "run_extension", "caller": caller, "phase": phase, "result": result
        });
        if let Some(id) = session {
            fields["session"] = json!(id.to_string());
        }
        assert_eq!(row, fields);
    }
    assert!(!log.contains("argument-marker") && !log.contains("unchecked-marker"));
    assert_eq!(crate::ext_worker::tests::spawned(&workers), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn service_never_repeats_an_invoke_that_loses_its_reply() {
    use crate::ext_worker::tests::{silent_invoke, spawned};
    let rig = approved().await;
    install_probe(&rig).await;
    let (workers, sent) = silent_invoke(rig.id);
    rig.kernel.queue().workers.set(workers.clone()).unwrap();
    let ctx = rig.ctx();
    let mut call = Box::pin(rig.run(&ctx, probe_call()));
    let observed = tokio::select! {
        observed = sent => observed,
        result = &mut call => panic!("no invoke: {result:?}"),
    };
    let ((), result) = tokio::join!(observed.check(), call);
    assert_eq!(result, ExtensionOutcome::Unknown);
    assert_eq!(spawned(&workers), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn admission_accepts_only_the_original_probe_root_even_after_consent() {
    let rig = approved().await;
    install_probe(&rig).await;
    let plugins = &rig.kernel.deps.plugins;
    let target = rig.kernel.extension_target(&rig.ctx(), None).await.unwrap();
    let call = async || {
        rig.kernel
            .admit_extension(&rig.ctx(), target, "probe", "read", &json!({}))
            .await
    };
    let mut admission = call().await.unwrap();
    assert_eq!(
        admission.component,
        &include_bytes!("../../fleet-ext-host/fixtures/guest.wasm")[..]
    );
    let _second = call().await.unwrap();
    assert!(busy(&call().await));
    assert_eq!(
        rig.run(&rig.ctx(), probe_call()).await,
        ExtensionOutcome::SessionBusy
    );
    admission.charge.leave();
    assert!(call().await.is_ok());
    fs::write(rig.dir.path().join("probe/extra.txt"), "changed").unwrap();
    plugins.update("probe").await.unwrap();
    enable_probe(&rig, &plugins.get("probe").await.unwrap()).await;
    assert!(refused(call().await));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn admission_refuses_an_approved_unpinned_package() {
    let rig = approved().await;
    let target = rig.kernel.extension_target(&rig.ctx(), None).await.unwrap();
    let other = rig
        .kernel
        .admit_extension(&rig.ctx(), target, "notes", "add", &json!({}))
        .await;
    assert!(refused(other));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn checklist_pin_does_not_depend_on_the_probe_manifest() {
    use std::os::unix::fs::PermissionsExt as _;
    let rig = approved().await;
    let probe = install_unapproved_probe(&rig).await;
    enable_probe(&rig, &probe).await;
    rig.enable(&install_example(&rig, "checklist").await).await;
    let plugin = crate::plugins::plugin_ref(&probe).unwrap();
    let root = rig.kernel.deps.plugins.store().root_path(&plugin);
    let path = root.join("fleet-extension.toml");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(path, "invalid manifest").unwrap();
    let ids = json!(rig.run(&rig.ctx(), ExtensionAction::List).await);
    assert_eq!(ids["extensions"], json!(["checklist"]));
    assert_eq!(ids["temporary"], false);
    let host = rig.reopen_host().await;
    assert!(!listed(&host));
    let tools = host.tools();
    assert!(tools.iter().any(|tool| tool.name == "ext_checklist__list"));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn checklist_pin_requires_one_current_approval_for_tools_and_panel() {
    let rig = approved().await;
    let entry = install_example(&rig, "checklist").await;
    rig.change(json!({"enable":["checklist"]})).await;
    rig.native_worker();
    let list = || ExtensionAction::Call {
        extension: "checklist".into(),
        tool: "list".into(),
        arguments: serde_json::Map::new(),
    };
    let denied = async || {
        assert_eq!(rig.run(&rig.ctx(), list()).await, REFUSED);
        assert_eq!(rig.run(&person(), panel()).await, REFUSED);
        let mut tools = rig.reopen_host().await.tools().into_iter();
        assert!(!tools.any(|tool| tool.name.starts_with("ext_checklist__")));
    };
    denied().await;
    rig.enable(&entry).await;
    let mut events = watch_panel(&rig);
    let answer = json!(rig.run(&rig.ctx(), list()).await);
    assert_eq!(answer["is_error"], false);
    assert_eq!(answer["temporary"], false);
    let id = rig.id;
    let db = &rig.kernel.deps.store;
    let row = db
        .read(move |conn| fleet_store::plugins::extension_state(conn, id, "checklist"))
        .await
        .unwrap();
    assert!(row.is_none());
    assert_eq!(panel_events(&mut events).await, 0);
    assert_eq!(json!(rig.run(&person(), panel()).await)["kind"], "panel");
    let host = rig.reopen_host().await;
    for name in ["ext_checklist__add", "ext_checklist__list"] {
        assert!(host.tools().iter().any(|tool| tool.name == name));
    }
    fs::write(rig.dir.path().join("checklist/extra.txt"), "changed").unwrap();
    let plugins = &rig.kernel.deps.plugins;
    plugins.update("checklist").await.unwrap();
    let changed = plugins.get("checklist").await.unwrap();
    assert_ne!(entry.root, changed.root);
    rig.enable(&changed).await;
    denied().await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn admission_gives_one_session_only_two_waiting_places_across_versions() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let first = rig.call(&ctx).await.unwrap();
    rig.update_and_approve().await;
    let (left, right) = tokio::join!(rig.call(&ctx), rig.call(&ctx));
    assert_ne!(busy(&left), busy(&right));
    let _second = left.or(right).unwrap();
    let third = rig.call(&ctx).await;
    assert!(busy(&third));
    assert_eq!(
        third.err().unwrap().unsent_cause,
        Some(crate::error::UnsentCause::Busy)
    );
    let queue = rig.kernel.queue();
    let _other_session = queue.reserve("notes", SessionId::new()).unwrap();
    let _other_extension = queue.reserve("other", rig.id).unwrap();
    drop(first);
    assert!(rig.call(&ctx).await.is_ok());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn queue_limits_share_one_last_place_across_versions_and_extensions() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let mut held = Vec::new();
    let mut fill = |name: &str, count| {
        for _ in 0..count {
            let mut charge = rig.kernel.queue().reserve(name, SessionId::new()).unwrap();
            charge.shrink(1);
            held.push(charge);
        }
    };
    fill("notes", 14);
    let _first = rig.call(&ctx).await.unwrap();
    rig.update_and_approve().await;
    let (left, right) = tokio::join!(rig.call(&ctx), rig.call(&ctx));
    assert_ne!(busy(&left), busy(&right));
    let _last = left.or(right).unwrap();
    assert!(
        rig.kernel
            .queue()
            .reserve("notes", SessionId::new())
            .is_err()
    );
    for name in ["second", "third"] {
        rig.enable(&Fixture::install(&rig.kernel, rig.dir.path(), name).await)
            .await;
    }
    let admit = async |name: &str| {
        rig.kernel
            .admit_fixture(&ctx, name, "add", &json!({}))
            .await
    };
    fill("second", 15);
    let (left, right) = tokio::join!(admit("second"), admit("third"));
    assert_ne!(busy(&left), busy(&right));
    let last = left.or(right).unwrap();
    assert!(busy(&admit("third").await));
    drop(last);
    assert!(admit("third").await.is_ok());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn queue_limits_charge_pending_reads_before_the_component_size_is_known() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let mut reads = Vec::new();
    let queue = rig.kernel.queue();
    let _other_reads: Vec<_> = (0..5)
        .map(|_| queue.reserve("notes", SessionId::new()).unwrap())
        .collect();
    for _ in 0..2 {
        let (reached, release) = DURING_READ.arm(rig.id);
        let mut read = Box::pin(rig.call(&ctx));
        tokio::select! {
            ready = reached => ready.unwrap(),
            _ = &mut read => panic!("the read did not reach the blocking task"),
        }
        reads.push((read, release));
    }
    let (cancelled, hold) = reads.pop().unwrap();
    drop(cancelled);
    assert!(busy(&rig.call(&ctx).await));
    assert!(queue.reserve("notes", SessionId::new()).is_err());
    let (read, release) = reads.pop().unwrap();
    release.send(()).unwrap();
    let small = read.await.unwrap();
    assert!(queue.reserve("notes", SessionId::new()).is_ok());
    assert!(busy(&rig.call(&ctx).await));
    drop(small);
    assert!(rig.call(&ctx).await.is_ok());
    hold.send(()).unwrap();
    drop(reads);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn admission_limits_count_escaped_argument_bytes() {
    let rig = approved().await;
    let args = json!({"text":"\"".repeat(512 * 1024)});
    let result = rig
        .kernel
        .admit_fixture(&rig.ctx(), "notes", "add", &args)
        .await;
    assert!(matches!(result, Err(error) if error.code == ErrorCode::InvalidRequest));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_waiting_head_blocks_a_free_worker_but_not_the_second_call_deadline() {
    use tokio::time::{Duration, advance, pause, resume};

    let rig = approved().await;
    let calls = Calls::new();
    let other = &calls.workers.dispatch[1];
    rig.kernel
        .queue()
        .workers
        .set(calls.workers.clone())
        .unwrap();
    let workers = rig.kernel.extension_workers().await.unwrap();
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "another").await;
    rig.enable(&entry).await;
    let ctx = rig.ctx();
    let first = rig.call(&ctx).await.unwrap();
    let second = rig
        .kernel
        .admit_fixture(&ctx, &entry.name, "add", &json!({}))
        .await
        .unwrap();
    let occupied = calls.hold_notes().await;
    pause();
    let mut head = Box::pin(workers.invoke(&rig.kernel, &ctx, first));
    let mut behind = Box::pin(workers.invoke(&rig.kernel, &ctx, second));
    assert!(futures::poll!(head.as_mut()).is_pending());
    assert!(futures::poll!(behind.as_mut()).is_pending());
    assert!(
        other.0.try_lock().is_ok(),
        "the second call bypassed the head"
    );
    advance(Duration::from_millis(29_999)).await;
    assert!(futures::poll!(behind.as_mut()).is_pending());
    advance(Duration::from_millis(2)).await;
    let expired = Poll::Ready(Err(WorkerError::Busy));
    assert_eq!(futures::poll!(behind.as_mut()), expired);
    drop(occupied);
    assert_eq!(futures::poll!(head.as_mut()), expired);
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 0);
    resume();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn shutdown_wakes_the_head_and_the_call_behind_it_without_a_start() {
    let rig = approved().await;
    let calls = Calls::new();
    let ctx = rig.ctx();
    let _occupied = calls.hold_notes().await;
    let invoke = |call| calls.workers.invoke(&rig.kernel, &ctx, call);
    let mut head = Box::pin(invoke(rig.call(&ctx).await.unwrap()));
    let mut next = Box::pin(invoke(rig.call(&ctx).await.unwrap()));
    assert!(futures::poll!(head.as_mut()).is_pending());
    assert!(futures::poll!(next.as_mut()).is_pending());
    rig.kernel.deps.shutdown.cancel();
    let stopped = Poll::Ready(Err(WorkerError::Ended {
        cause: End::Stopped,
        may_have_run: false,
    }));
    assert_eq!(futures::poll!(next.as_mut()), stopped);
    assert_eq!(futures::poll!(head.as_mut()), stopped);
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_busy_target_row_is_not_a_missing_session() {
    use tokio::time::{advance, pause, resume};

    let rig = approved().await;
    let ctx = rig.ctx();
    pause();
    let mut target = Box::pin(rig.kernel.extension_target(&ctx, None));
    rig.kernel.sessions.hold_tool_row_for_test(rig.id, || {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(target.as_mut().poll(&mut cx).is_pending());
    });
    advance(crate::credentials::TOOL_BUSY_BUDGET).await;
    assert!(matches!(target.await, Err(ExtensionOutcome::Busy)));
    resume();
    assert!(matches!(
        rig.kernel
            .extension_target_at(
                &ctx,
                None,
                Instant::now() - std::time::Duration::from_secs(6),
                true
            )
            .await,
        Err(ExtensionOutcome::Busy)
    ));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_person_loses_rights_before_the_first_byte_or_the_reply() {
    for (gate, sent) in [(&BEFORE_WRITE, false), (&AFTER_REPLY, true)] {
        let rig = approved().await;
        let person = person();
        let call = rig.selected(&person, Some(rig.id)).await.unwrap();
        let calls = Calls::new();
        let (reached, release) = gate.arm(rig.id);
        let mut invoke = Box::pin(calls.workers.invoke(&rig.kernel, &person, call));
        tokio::select! {
            ready = reached => ready.unwrap(),
            result = &mut invoke => panic!("person missed the gate: {result:?}"),
        }
        rig.lower().await;
        release.send(()).unwrap();
        assert_eq!(invoke.await, denied(sent));
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn withdrawal_wins_when_another_session_lowers_its_mode() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let scope = rig.scope().await;
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: rig.kernel.extension_target(&ctx, None).await.unwrap(),
        ctx: &ctx,
        scope: &scope,
    };
    let reached = tokio::sync::Notify::new();
    let mut write = Box::pin(caller.run(|_| {
        reached.notify_one();
        Poll::<()>::Pending
    }));
    tokio::select! {
        () = reached.notified() => {}
        result = &mut write => panic!("no pending write: {result:?}"),
    }
    let _binding = rig.lower_other_floor();
    rig.withdraw().await;
    assert_eq!(
        write.await,
        Err(WorkerError::Denied {
            may_have_run: false
        })
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn external_input_blocks_both_callers_at_admission() {
    let rig = approved().await;
    let remote = rig.kernel.remote_control();
    let root = SessionId::new();
    rig.kernel.sessions.set_extension_test_root(rig.id, root);
    let person = person();
    remote.mark_external_root(SessionId::new()).await.unwrap();
    assert!(rig.selected(&person, Some(rig.id)).await.is_ok());
    remote.mark_external_root(root).await.unwrap();
    assert!(refused(rig.selected(&person, Some(rig.id)).await));
    assert!(refused(rig.call(&rig.ctx()).await));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn external_input_before_invoke_or_reply_refuses_without_retry() {
    for (gate, sent) in [(&BEFORE_WRITE, false), (&AFTER_REPLY, true)] {
        let rig = approved().await;
        let calls = Calls::new();
        let remote = rig.kernel.remote_control();
        let result = calls
            .paused(&rig, gate, async || {
                let _guard = remote.root_lock(rig.id).await;
                remote.mark_external_root(rig.id).await.unwrap();
            })
            .await;
        assert_eq!(result, denied(sent));
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn a_pending_write_releases_the_root_and_checks_it_on_wake() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let scope = rig.scope().await;
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: rig.kernel.extension_target(&ctx, None).await.unwrap(),
        ctx: &ctx,
        scope: &scope,
    };
    let remote = rig.kernel.remote_control();
    let (reached, mut written) = tokio::sync::oneshot::channel();
    let mut first = Some(reached);
    let mut write = Box::pin(caller.run(|cx| {
        if let Some(ready) = first.take() {
            ready.send(()).unwrap();
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(())
    }));
    tokio::select! {
        biased;
        ready = &mut written => ready.unwrap(),
        result = &mut write => panic!("no pending write: {result:?}"),
    }
    let guard = remote.root_lock(rig.id).await;
    remote.mark_external_root(rig.id).await.unwrap();
    drop(guard);
    assert_eq!(
        write.await,
        Err(WorkerError::Denied {
            may_have_run: false
        })
    );
    rig.kernel.shutdown().await;
}

async fn expire_call() {
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(61)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn a_package_read_cannot_extend_the_deadline() {
    assert!(busy(&during_read(async |_| expire_call().await).await));
    let rig = approved().await;
    let ctx = rig.ctx();
    let first = rig.call(&ctx).await.unwrap();
    let (reading, release) = DURING_READ.arm(rig.id);
    let mut second = Box::pin(rig.call(&ctx));
    tokio::select! {
        ready = reading => ready.unwrap(),
        _ = &mut second => panic!("no read"),
    }
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(61)).await;
    assert!(busy(&second.await));
    tokio::time::resume();
    assert!(busy(&rig.call(&ctx).await));
    release.send(()).unwrap();
    drop(first);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn discovery_cannot_return_an_empty_list_after_expiry() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let target = rig
        .kernel
        .extension_target_at(&ctx, None, Instant::now(), true)
        .await
        .unwrap();
    let (selected, release) = BEFORE_DISCOVERY.arm(rig.id);
    let args = json!({});
    let mut read =
        Box::pin(
            rig.kernel
                .read_package(&ctx, target, "probe", None, &args, Kernel::pinned),
        );
    tokio::select! {
        event = selected => event.unwrap(),
        _ = &mut read => panic!("no discovery check"),
    }
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    release.send(()).unwrap();
    assert!(matches!(read.await, Err(error) if error.code == ErrorCode::ResourceExhausted));
    tokio::time::resume();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_root_wait_cannot_restart_or_outlast_the_request() {
    use tokio::time::{Duration, advance, pause, resume};

    let rig = approved().await;
    let ctx = rig.ctx();
    let call = rig.call(&ctx).await.unwrap();
    let lock = rig.kernel.remote_control().root_lock(rig.id).await;
    for (remaining, before_limit_ms) in [(60, 2_999), (1, 999)] {
        pause();
        let caller = CallerCheck {
            kernel: &rig.kernel,
            ctx: &ctx,
            target: Target {
                deadline: Instant::now() + Duration::from_secs(remaining),
                ..call.target
            },
            scope: &call.scope,
        };
        let (reached, _release) = ROOT_WAIT.arm(rig.id);
        let mut check = Box::pin(caller.guarded::<()>(|_| panic!("root is locked")));
        tokio::select! {
            event = reached => event.unwrap(),
            result = &mut check => panic!("no root wait: {result:?}"),
        }
        advance(Duration::from_millis(before_limit_ms)).await;
        assert!(futures::poll!(check.as_mut()).is_pending());
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            futures::poll!(check.as_mut()),
            Poll::Ready(Err(WorkerError::Busy))
        );
        resume();
    }
    drop(lock);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn root_wait_has_its_own_limit_before_and_after_invoke() {
    use tokio::time::{Duration, pause, resume, timeout};

    for (gate, expected) in [
        (&BEFORE_WRITE, WorkerError::Busy),
        (&AFTER_REPLY, WorkerError::ReplyBusy),
    ] {
        let rig = approved().await;
        let other = approved().await;
        let calls = Calls::new();
        let (reached, release) = gate.arm(rig.id);
        let mut first = Box::pin(calls.invoke(&rig));
        tokio::select! {
            event = reached => event.unwrap(),
            result = &mut first => panic!("missed gate: {result:?}"),
        }
        let lock = rig.kernel.remote_control().root_lock(rig.id).await;
        let (reading, proceed) = CALLER_READ.arm(rig.id);
        release.send(()).unwrap();
        tokio::select! {
            event = reading => event.unwrap(),
            result = &mut first => panic!("no check: {result:?}"),
        }
        pause();
        proceed.send(()).unwrap();
        let result = timeout(Duration::from_secs(4), first)
            .await
            .expect("root held dispatch");
        resume();
        assert_eq!(result, Err(expected.clone()));
        calls.count(&other, "1").await;
        drop(lock);
        calls
            .count(
                &rig,
                if expected == WorkerError::Busy {
                    "1"
                } else {
                    "2"
                },
            )
            .await;
        assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
        other.kernel.shutdown().await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn waiting_for_a_root_does_not_start_the_exchange_clock() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let call = rig.call(&ctx).await.unwrap();
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: call.target,
        ctx: &ctx,
        scope: &call.scope,
    };
    let workers = crate::ext_worker::tests::built();
    let mut worker = workers.start(&call.component).await.unwrap();
    let running = crate::ext_worker::tests::clock_running(&worker);
    let guard = rig.kernel.remote_control().root_lock(rig.id).await;
    let open = json!({"op":"open","scope":{"session":1,"activation":1}});
    let mut exchange = Box::pin(worker.guarded(&open, Some(&caller)));
    assert!(futures::poll!(exchange.as_mut()).is_pending());
    assert!(!running());
    drop(guard);
    assert_eq!(exchange.await.unwrap(), json!({"ok":true}));
    worker.stop().await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_stalled_watchdog_blocks_the_first_byte_after_a_root_wait() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let call = rig.call(&ctx).await.unwrap();
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: call.target,
        ctx: &ctx,
        scope: &call.scope,
    };
    let (mut worker, expire, release) =
        crate::ext_worker::tests::stalled_watchdog(&call.component).await;
    let guard = rig.kernel.remote_control().root_lock(rig.id).await;
    let invoke = json!({"op":"invoke"});
    let mut exchange = Box::pin(worker.guarded(&invoke, Some(&caller)));
    assert!(futures::poll!(exchange.as_mut()).is_pending());
    expire();
    drop(guard);
    let result = exchange.await;
    drop(release);
    assert_eq!(
        result,
        Err(WorkerError::Ended {
            cause: crate::ext_worker::End::Unsupervised,
            may_have_run: false,
        })
    );
    worker.stop().await;
    rig.kernel.shutdown().await;
}

async fn refusal_during_authority_change(replace: bool) {
    let rig = approved().await;
    let ctx = rig.ctx();
    let scope = rig.scope().await;
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: rig.kernel.extension_target(&ctx, None).await.unwrap(),
        ctx: &ctx,
        scope: &scope,
    };
    let mut check = Box::pin(caller.run(|_| Poll::Ready(())));
    pending_at_lock(&rig, Some(&scope), check.as_mut()).await;
    let _binding = rig.lower_other_floor();
    let _replacement = if replace {
        Some(rig.kernel.deps.credentials.issue(rig.id))
    } else {
        rig.lower().await;
        None
    };
    assert_eq!(
        check.await,
        Err(WorkerError::Denied {
            may_have_run: false
        })
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn lost_access_refuses_despite_an_unrelated_authority_change() {
    refusal_during_authority_change(false).await;
}

#[tokio::test]
async fn a_replaced_credential_refuses_despite_an_unrelated_authority_change() {
    refusal_during_authority_change(true).await;
}

#[tokio::test]
async fn lost_rights_at_the_first_byte_refuse_without_an_invoke() {
    lose_rights_at(&BEFORE_WRITE, REFUSED).await;
}

#[tokio::test]
async fn lost_rights_at_the_reply_check_give_an_unknown_result() {
    lose_rights_at(&AFTER_REPLY, ExtensionOutcome::Unknown).await;
}

async fn lose_rights_at(gate: &Gate, expected: ExtensionOutcome) {
    for replace in [false, true] {
        let rig = approved().await;
        install_probe(&rig).await;
        let workers = crate::ext_worker::tests::built();
        rig.kernel.queue().workers.set(workers).unwrap();
        let ctx = rig.ctx();
        let (reached, release) = gate.arm(rig.id);
        let (mut sent, resume) = AFTER_WRITE.arm(rig.id);
        resume.send(()).unwrap();
        let mut call = Box::pin(rig.run(&ctx, probe_call()));
        tokio::select! {
            ready = reached => ready.unwrap(),
            result = &mut call => panic!("did not reach the check: {result:?}"),
        }
        let _replacement = if replace {
            Some(rig.kernel.deps.credentials.issue(rig.id))
        } else {
            rig.lower().await;
            None
        };
        let lowering = rig.kernel.deps.credentials.cold_lowering().unwrap();
        release.send(()).unwrap();
        assert_eq!(call.await, expected, "credential replaced: {replace}");
        assert_eq!(
            sent.try_recv().is_ok(),
            expected == ExtensionOutcome::Unknown
        );
        drop(lowering);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn one_deadline_covers_start_invoke_and_reply() {
    let rig = approved().await;
    let mut calls = Calls::new();
    calls.workers.pause_start = Some(rig.id);
    let start = calls.paused(&rig, &DURING_START, expire_call).await;
    assert_eq!(start, Err(WorkerError::Busy));
    assert!(
        calls
            .dispatch
            .0
            .lock()
            .await
            .as_ref()
            .unwrap()
            .stores
            .is_empty()
    );
    let invoke = calls.paused(&rig, &BEFORE_WRITE, expire_call).await;
    assert_eq!(invoke, Err(WorkerError::Busy));
    calls.count(&rig, "1").await;
    let reply = calls.paused(&rig, &AFTER_REPLY, expire_call).await;
    assert_eq!(reply, Err(WorkerError::ReplyBusy));
    calls.count(&rig, "3").await;
    let sent = calls.paused(&rig, &AFTER_WRITE, expire_call).await;
    assert_eq!(sent, Err(WorkerError::ReplyBusy));
    calls.count(&rig, "5").await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn an_earlier_deadline_wins_even_if_the_worker_is_free_at_the_next_poll() {
    use tokio::time::{Duration, advance, pause, resume};

    let rig = approved().await;
    let calls = Calls::new();
    let mut ctx = rig.ctx();
    ctx.meta.deadline_ms = Some(20_000);
    let call = rig.call(&ctx).await.unwrap();
    let occupied = calls.hold_notes().await;
    pause();
    advance(Duration::from_secs(10)).await;
    let mut waiting = Box::pin(calls.workers.invoke(&rig.kernel, &ctx, call));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    advance(Duration::from_secs(10)).await;
    drop(occupied);
    assert_eq!(
        futures::poll!(waiting.as_mut()),
        Poll::Ready(Err(WorkerError::Busy))
    );
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 0);
    resume();
    rig.kernel.shutdown().await;
}

async fn pending_at_lock(
    rig: &Fixture,
    scope: Option<&Scope>,
    mut check: std::pin::Pin<&mut impl Future<Output = Result<(), WorkerError>>>,
) {
    let (mut reached, _release) = ROOT_CHECKED.arm(rig.id);
    std::future::poll_fn(|cx| {
        if let Some(scope) = scope {
            let _gate = scope.gate.lock();
            assert!(check.as_mut().poll(cx).is_pending());
        } else {
            rig.kernel.sessions.hold_tool_row_for_test(rig.id, || {
                assert!(check.as_mut().poll(cx).is_pending());
            });
        }
        std::pin::Pin::new(&mut reached).poll(cx)
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_parallel_caller_waits_for_caller_exit_and_checks_the_grant_again() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let scope = rig.scope().await;
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: rig.kernel.extension_target(&ctx, None).await.unwrap(),
        ctx: &ctx,
        scope: &scope,
    };
    for withdraw in [false, true] {
        let leaving = CallerGone {
            scope: Arc::clone(&scope),
            cancel: ctx.cancel.child_token(),
            finished: false,
        };
        let mut check = Box::pin(caller.run(|_| Poll::Ready(())));
        pending_at_lock(&rig, Some(&scope), check.as_mut()).await;
        drop(leaving);
        rig.kernel.sessions.check_tool_locks_free(rig.id);
        if withdraw {
            rig.withdraw().await;
        }
        let expected = if withdraw {
            Err(WorkerError::Denied {
                may_have_run: false,
            })
        } else {
            Ok(())
        };
        assert_eq!(check.await, expected);
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn busy_answer_when_a_caller_lock_outlasts_its_budget() {
    use tokio::time::{advance, pause, resume};

    let rig = approved().await;
    let ctx = rig.ctx();
    let scope = rig.scope().await;
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: rig.kernel.extension_target(&ctx, None).await.unwrap(),
        ctx: &ctx,
        scope: &scope,
    };
    let deadline = Instant::now() + fleet_protocol::extension::QUEUE_LIMIT;
    let mut check = Box::pin(caller.check_until(deadline));
    pending_at_lock(&rig, Some(&scope), check.as_mut()).await;
    pending_at_lock(&rig, None, check.as_mut()).await;
    pause();
    advance(crate::credentials::TOOL_BUSY_BUDGET).await;
    assert_eq!(check.await, Err(WorkerError::Busy));
    resume();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn busy_answer_when_authority_moves_while_waiting_for_the_scope() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let scope = rig.scope().await;
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: rig.kernel.extension_target(&ctx, None).await.unwrap(),
        ctx: &ctx,
        scope: &scope,
    };
    let deadline = Instant::now() + fleet_protocol::extension::QUEUE_LIMIT;
    let mut check = Box::pin(caller.check_until(deadline));
    pending_at_lock(&rig, Some(&scope), check.as_mut()).await;
    let _binding = rig.lower_other_floor();
    assert_eq!(check.await, Err(WorkerError::Busy));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_scope_gate_that_opens_at_the_deadline_gives_busy() {
    use tokio::time::{Duration, advance, pause, resume};

    let rig = approved().await;
    let ctx = rig.ctx();
    let scope = rig.scope().await;
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: rig.kernel.extension_target(&ctx, None).await.unwrap(),
        ctx: &ctx,
        scope: &scope,
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut check = Box::pin(caller.check_until(deadline));
    pending_at_lock(&rig, Some(&scope), check.as_mut()).await;
    pause();
    advance(deadline - Instant::now()).await;
    assert_eq!(check.await, Err(WorkerError::Busy));
    resume();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_stalled_caller_read_releases_dispatch_at_the_deadline() {
    check_stalled_read(false).await;
}

#[tokio::test]
async fn a_stalled_caller_read_releases_dispatch_at_the_same_deadline_after_drain() {
    check_stalled_read(true).await;
}

async fn check_stalled_read(replace: bool) {
    use crate::ext_worker::tests::spawned;
    use tokio::time::{Duration, advance, pause, resume, timeout};

    let rig = approved().await;
    let calls = Calls::new();
    if replace {
        calls.count(&rig, "1").await;
        rig.update_and_approve().await;
    }
    let (reached, release) = CALLER_READ.arm(rig.id);
    let mut call = Box::pin(calls.invoke(&rig));
    tokio::select! {
        ready = reached => ready.unwrap(),
        result = &mut call => panic!("no caller read: {result:?}"),
    }
    pause();
    advance(Duration::from_secs(20)).await;
    let _held = if replace {
        let (second, hold) = CALLER_READ.arm(rig.id);
        release.send(()).unwrap();
        tokio::select! {
            ready = second => ready.unwrap(),
            result = &mut call => panic!("no second read: {result:?}"),
        }
        hold
    } else {
        release
    };
    assert!(calls.dispatch.0.try_lock().is_err());
    advance(Duration::from_secs(11)).await;
    assert_eq!(
        timeout(Duration::from_secs(1), call).await.unwrap(),
        Err(WorkerError::Busy)
    );
    let free = timeout(Duration::from_secs(1), calls.dispatch.0.lock()).await;
    assert!(free.unwrap().is_none());
    assert_eq!(spawned(&calls.workers), u64::from(replace));
    resume();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn an_idle_stop_counts_only_an_earlier_worker_failure() {
    check_idle_stop::<LATE_SAMPLE>(End::Stopped, false).await;
    check_idle_stop::<LATE_SAMPLE>(End::WorkerEnded, false).await;
}

#[tokio::test]
async fn an_idle_stop_counts_a_watchdog_failure() {
    check_idle_stop::<FAILED_SAMPLE>(End::Unsupervised, true).await;
}

#[tokio::test]
async fn an_idle_stop_waits_for_a_fresh_watchdog_check() {
    check_idle_stop::<LATE_SAMPLE>(End::Stopped, true).await;
}

#[tokio::test]
async fn an_idle_stop_ends_dispatch_when_the_watchdog_stalls() {
    check_idle_stop::<STALLED_SAMPLE>(End::Unsupervised, true).await;
}

async fn check_idle_stop<const SAMPLE: usize>(expected: End, hold_check: bool) {
    use fleet_protocol::extension::{CHECK_LIMIT, WATCH_INTERVAL};
    use tokio::time::{Duration, advance, pause, resume, timeout};

    let rig = approved().await;
    let failure_first = expected != End::Stopped;
    let mut calls = Calls::new();
    if hold_check {
        crate::ext_worker::tests::control_idle_sample::<SAMPLE>(&mut calls.workers);
    }
    // Advancing Tokio time moves the test clock ahead of the worker's clock.
    crate::ext_worker::tests::set_start_limit(&mut calls.workers, Duration::from_secs(120));
    calls.count(&rig, "1").await;
    let (last, watcher) = calls.watch_idle_store().await;
    let (attempt, recorded, released, output, mut held) = {
        let mut slot = calls.dispatch.0.lock().await;
        let running = slot.as_mut().unwrap();
        (
            Arc::clone(&running.attempt),
            crate::ext_worker::tests::recorded_end(&running.worker),
            crate::ext_worker::tests::released(&running.worker),
            crate::ext_worker::tests::idle_output(&mut running.worker),
            if hold_check {
                Some(crate::ext_worker::tests::hold_idle_sample(&running.worker, SAMPLE).await)
            } else {
                None
            },
        )
    };
    pause();
    advance((last + Duration::from_secs(59)).saturating_duration_since(Instant::now())).await;
    let alive_before_deadline = calls.dispatch.0.lock().await.is_some();
    let slot = calls.dispatch.0.lock().await;
    advance(Duration::from_secs(1)).await;
    resume();
    let end = last + Duration::from_secs(65);
    timeout_at(end, calls.dispatch.3.notified()).await.unwrap();
    let output = (expected != End::WorkerEnded).then_some(output);
    drop(slot);
    let waited = !hold_check || (calls.dispatch.0.lock().await.is_some() && recorded().is_none());
    let closed = if SAMPLE == STALLED_SAMPLE {
        pause();
        let result = timeout_at(last + IDLE_LIMIT + CHECK_LIMIT + WATCH_INTERVAL, watcher).await;
        resume();
        result
    } else {
        drop(held.take());
        timeout(Duration::from_secs(5), watcher).await
    };
    drop(output);
    let planned = recorded();
    let blocked = rig.kernel.queue().backoff.blocked(&attempt);

    let leftover = calls.dispatch.0.lock().await.take();
    let removed = leftover.is_none();
    if let Some(leftover) = leftover {
        leftover.worker.stop().await;
    }
    let cause = timeout(Duration::from_secs(5), released)
        .await
        .expect("the supervisor did not return the worker permit");
    assert!(waited, "the idle stop did not wait for the watchdog check");
    assert!(alive_before_deadline, "the worker ended before 60 s");
    closed
        .expect("the idle worker kept its store past the stop deadline")
        .unwrap();
    assert!(removed, "the idle worker kept its dispatch place");
    assert_eq!(planned, Some(expected));
    assert_eq!(cause, expected);
    assert_eq!(attempt.failure.get().is_some(), failure_first);
    assert_eq!(blocked, failure_first);
    if !failure_first {
        calls.count(&rig, "1").await;
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_job_resets_the_idle_worker_timer() {
    use tokio::time::{Duration, advance, pause, resume, timeout};

    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let (first, mut watcher) = calls.watch_idle_store().await;
    pause();
    advance((first + Duration::from_secs(30)).saturating_duration_since(Instant::now())).await;
    resume();
    calls.count(&rig, "2").await;
    let last = calls.dispatch.0.lock().await.as_ref().unwrap().last;

    pause();
    advance((first + Duration::from_secs(60)).saturating_duration_since(Instant::now())).await;
    assert!(
        timeout(Duration::from_millis(100), &mut watcher)
            .await
            .is_err(),
        "the first timer ended a worker that a later job used"
    );
    advance((last + Duration::from_secs(60)).saturating_duration_since(Instant::now())).await;
    timeout(Duration::from_millis(100), watcher)
        .await
        .unwrap()
        .unwrap();
    resume();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_job_that_takes_dispatch_at_idle_expiry_keeps_its_worker() {
    job_at_idle_expiry_keeps_its_worker(false).await;
    job_at_idle_expiry_keeps_its_worker(true).await;
}

async fn job_at_idle_expiry_keeps_its_worker(replace: bool) {
    use tokio::time::{Duration, advance, pause, resume};

    let rig = approved().await;
    let mut calls = Calls::new();
    crate::ext_worker::tests::set_start_limit(&mut calls.workers, IDLE_LIMIT * 3);
    calls.count(&rig, "1").await;
    let last = calls.dispatch.0.lock().await.as_ref().unwrap().last;
    if replace {
        rig.update_and_approve().await;
    }
    let ctx = rig.ctx();
    let mut admission = rig.call(&ctx).await.unwrap();
    admission.target.deadline = last + Duration::from_secs(90);
    let (reached, release) = CALLER_READ.arm(rig.id);
    let mut job = std::pin::pin!(calls.workers.invoke(&rig.kernel, &ctx, admission));

    pause();
    advance((last + Duration::from_secs(55)).saturating_duration_since(Instant::now())).await;
    resume();
    let gated = futures::future::select(&mut job, reached).await;
    assert!(matches!(gated, futures::future::Either::Right((Ok(()), _))));
    let end = last + Duration::from_secs(70);
    timeout_at(end, calls.dispatch.3.notified()).await.unwrap();
    release.send(()).unwrap();

    let (first, next) = if replace { ("1", "2") } else { ("2", "3") };
    assert_eq!(job.await.unwrap()["output"]["tool"]["Ok"], first);
    calls.count(&rig, next).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn shutdown_releases_an_idle_worker_before_its_timer() {
    use tokio::time::{Duration, advance, pause, resume, timeout};

    let rig = approved().await;
    let workers = crate::ext_worker::tests::built_with_stop(rig.kernel.deps.shutdown.clone());
    let calls = Calls::with_workers(workers);
    calls.count(&rig, "1").await;
    let (last, watcher) = calls.watch_idle_store().await;
    pause();
    advance((last + Duration::from_secs(30)).saturating_duration_since(Instant::now())).await;
    resume();

    timeout(Duration::from_secs(10), async {
        rig.kernel.shutdown().await;
        watcher.await.unwrap();
    })
    .await
    .expect("shutdown waited for the idle timer");
    assert!(calls.dispatch.0.lock().await.is_none());
}

#[tokio::test]
async fn an_idle_end_releases_the_store_before_the_next_call() {
    use crate::ext_worker::tests::{all_slots_return, end_idle, hold_release};

    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let (watcher, release) = {
        let mut slot = calls.dispatch.0.lock().await;
        let running = slot.as_mut().unwrap();
        let release = hold_release(&running.worker);
        end_idle(&mut running.worker);
        (running.stores[0].watcher.take().unwrap(), release)
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), watcher)
        .await
        .expect("the ended worker kept its stores")
        .unwrap();
    assert!(calls.dispatch.0.lock().await.is_none());
    assert_eq!(
        calls.invoke(&rig).await,
        Err(WorkerError::Ended {
            cause: crate::ext_worker::End::WorkerEnded,
            may_have_run: false,
        })
    );
    release.send(()).unwrap();
    all_slots_return(&calls.workers).await;
    rig.kernel.queue().backoff.set_remaining(1, 3600);
    assert_eq!(calls.invoke(&rig).await, Err(WorkerError::Busy));
    rig.kernel.queue().backoff.set_remaining(1, 0);
    calls.count(&rig, "1").await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_waiter_gets_the_worker_end_reason_but_never_ran() {
    use crate::ext_worker::End;
    use crate::ext_worker::tests::{all_slots_return, end_during_call, hold_release};

    let rig = approved().await;
    let other = approved().await;
    let calls = Calls::new();
    for cause in [
        End::Stopped,
        End::TimeLimit,
        End::MemoryLimit,
        End::Unsupervised,
        End::WorkerEnded,
        End::Protocol,
    ] {
        calls.count(&rig, "1").await;
        let (end, release) = {
            let slot = calls.dispatch.0.lock().await;
            let worker = &slot.as_ref().unwrap().worker;
            (end_during_call(worker), hold_release(worker))
        };
        let ctx = other.ctx();
        let next = other.call(&ctx).await.unwrap();
        let (sent, _hold) = AFTER_WRITE.arm(rig.id);
        let mut first = Box::pin(calls.invoke(&rig));
        tokio::select! {
            ready = sent => ready.unwrap(),
            result = &mut first => panic!("invoke ended before the pause: {result:?}"),
        }
        let mut waiting = Box::pin(calls.workers.invoke(&other.kernel, &ctx, next));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        end(cause);
        let ended = |may_have_run| {
            Err(WorkerError::Ended {
                cause,
                may_have_run,
            })
        };
        assert_eq!(first.await, ended(true));
        let reap = async {
            release.send(()).unwrap();
            all_slots_return(&calls.workers).await;
        };
        if cause == End::WorkerEnded {
            reap.await;
            assert_eq!(waiting.await, ended(false));
        } else {
            assert_eq!(waiting.await, ended(false));
            reap.await;
        }
        if cause != End::Stopped {
            rig.kernel.queue().backoff.set_remaining(1, 3600);
            assert_eq!(calls.invoke(&rig).await, Err(WorkerError::Busy));
            rig.kernel.queue().backoff.set_remaining(1, 0);
        }
    }
    rig.kernel.shutdown().await;
    other.kernel.shutdown().await;
}

#[tokio::test]
async fn an_update_during_invoke_discards_the_old_reply_before_replacement() {
    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    calls
        .replace(&rig, &AFTER_WRITE, async || rig.update_and_approve().await)
        .await;
    calls.count(&rig, "2").await;
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 2);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn removing_the_old_claim_wakes_the_queue_head_before_replacement_finishes() {
    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "another").await;
    rig.enable(&entry).await;
    let ctx = rig.ctx();
    let notes = rig.call(&ctx).await.unwrap();
    let other = calls.workers.dispatch[1].0.lock().await;
    let (claimed, drain) = CALLER_READ.arm(rig.id);
    let mut replacement = Box::pin(calls.another(&rig, &entry.name));
    tokio::select! {
        ready = claimed => ready.unwrap(),
        result = &mut replacement => panic!("no first check: {result:?}"),
    }
    drop(other);
    let mut head = Box::pin(
        rig.kernel
            .queue()
            .wait(&rig.kernel, &ctx, &notes, &calls.workers),
    );
    assert!(futures::poll!(head.as_mut()).is_pending());
    let (drained, finish) = CALLER_READ.arm(rig.id);
    drain.send(()).unwrap();
    tokio::select! {
        ready = drained => ready.unwrap(),
        result = &mut replacement => panic!("no second check: {result:?}"),
    }
    assert!(matches!(futures::poll!(head), Poll::Ready(Ok(_))));
    finish.send(()).unwrap();
    replacement.await.unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_second_extension_uses_the_free_worker_and_a_third_replaces_the_oldest() {
    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "another").await;
    rig.enable(&entry).await;
    let reply = calls.another(&rig, &entry.name).await.unwrap();
    assert_eq!(reply["output"]["tool"]["Ok"], "1");
    calls.count(&rig, "2").await;
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 2);
    let third = Fixture::install(&rig.kernel, rig.dir.path(), "third").await;
    rig.enable(&third).await;
    let reply = calls.another(&rig, &third.name).await.unwrap();
    assert_eq!(reply["output"]["tool"]["Ok"], "1");
    calls.count(&rig, "3").await;
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 3);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_fifth_session_closes_only_the_least_recently_used_store() {
    let calls = Calls::new();
    let first = approved().await;
    let second = approved().await;
    let third = approved().await;
    let fourth = approved().await;
    let fifth = approved().await;
    for rig in [&first, &second, &third, &fourth] {
        calls.count(rig, "1").await;
    }
    calls.count(&first, "2").await;
    calls.count(&fifth, "1").await;
    calls.count(&first, "3").await;
    calls.count(&third, "2").await;
    calls.count(&fourth, "2").await;
    calls.count(&second, "1").await;
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
    {
        let mut slot = calls.dispatch.0.lock().await;
        let running = slot.as_mut().unwrap();
        let close = json!({"op":"close", "scope":running.stores[0].key});
        assert_eq!(running.worker.exchange(&close).await.unwrap()["ok"], true);
    }
    assert_eq!(
        calls.invoke(&fifth).await,
        Err(WorkerError::Refused(json!({"error":"scope"})))
    );
    assert!(calls.dispatch.0.lock().await.is_none());
    crate::ext_worker::tests::all_slots_return(&calls.workers).await;
    first.kernel.queue().backoff.set_remaining(1, 3600);
    assert_eq!(calls.invoke(&first).await, Err(WorkerError::Busy));
    for rig in [first, second, third, fourth, fifth] {
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn a_waiting_extension_can_use_the_place_of_a_failed_worker() {
    use crate::ext_worker::tests::end_during_call;

    for cause in [End::WorkerEnded, End::TimeLimit] {
        let rig = approved().await;
        let calls = Calls::new();
        let entry = Fixture::install(&rig.kernel, rig.dir.path(), "another").await;
        rig.enable(&entry).await;
        calls.count(&rig, "1").await;
        let end = {
            let slot = calls.dispatch.0.lock().await;
            end_during_call(&slot.as_ref().unwrap().worker)
        };
        let ctx = rig.ctx();
        let other = rig
            .kernel
            .admit_fixture(&ctx, &entry.name, "add", &json!({}))
            .await
            .unwrap();
        let (sent, _hold) = AFTER_WRITE.arm(rig.id);
        let mut first = Box::pin(calls.invoke(&rig));
        tokio::select! {
            ready = sent => ready.unwrap(),
            result = &mut first => panic!("invoke ended before the pause: {result:?}"),
        }
        let _busy = calls.workers.dispatch[1].0.lock().await;
        let mut next = Box::pin(calls.workers.invoke(&rig.kernel, &ctx, other));
        assert!(futures::poll!(next.as_mut()).is_pending());
        end(cause);
        assert_eq!(
            first.await,
            Err(WorkerError::Ended {
                cause,
                may_have_run: true,
            })
        );
        assert_eq!(next.await.unwrap()["output"]["tool"]["Ok"], "1");
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn a_failed_update_leaves_the_empty_place_free_for_another_extension() {
    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    rig.update_and_approve().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "another").await;
    rig.enable(&entry).await;
    let ctx = rig.ctx();
    let mut update = rig.call(&ctx).await.unwrap();
    update.component = Bytes::from_static(b"not a component");
    assert_eq!(
        calls.workers.invoke(&rig.kernel, &ctx, update).await,
        Err(WorkerError::Refused(json!({"error":"compile"})))
    );
    let _busy = calls.workers.dispatch[1].0.lock().await;
    let reply = calls.another(&rig, &entry.name).await.unwrap();
    assert_eq!(reply["output"]["tool"]["Ok"], "1");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_lower_mode_during_drain_prevents_the_replacement_start() {
    use crate::ext_worker::tests::{hold_release, spawned};

    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let (notice, release) = {
        let slot = calls.dispatch.0.lock().await;
        let worker = &slot.as_ref().unwrap().worker;
        (worker.end_notice(), hold_release(worker))
    };
    rig.update_and_approve().await;
    let mut replacement = Box::pin(calls.invoke(&rig));
    tokio::select! {
        () = notice => {}
        result = &mut replacement => panic!("call ended before drain: {result:?}"),
    }
    rig.lower().await;
    release.send(()).unwrap();
    assert_eq!(replacement.await, denied(false));
    assert_eq!(spawned(&calls.workers), 1);
    let other = approved().await;
    let entry = Fixture::install(&other.kernel, other.dir.path(), "another").await;
    other.enable(&entry).await;
    let _busy = calls.workers.dispatch[1].0.lock().await;
    let reply = calls.another(&other, &entry.name).await.unwrap();
    assert_eq!(reply["output"]["tool"]["Ok"], "1");
    other.kernel.shutdown().await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn the_second_worker_waits_for_the_compile_permit() {
    use crate::ext_worker::tests::{built, spawned};

    let rig = approved().await;
    let ctx = rig.ctx();
    let scope = rig.scope().await;
    let caller = CallerCheck {
        kernel: &rig.kernel,
        target: rig.kernel.extension_target(&ctx, None).await.unwrap(),
        ctx: &ctx,
        scope: &scope,
    };
    let mut workers = built();
    workers.pause_start = Some(rig.id);
    let (reached, release) = DURING_START.arm(rig.id);
    let mut first = Box::pin(workers.start(&COMPONENT));
    tokio::select! {
        ready = reached => ready.unwrap(),
        result = &mut first => panic!("start ended before the pause: {result:?}"),
    }
    let deadline = Instant::now() + fleet_protocol::extension::QUEUE_LIMIT;
    let attempt = workers.attempt(&scope.approval.id, &scope.approval.digest);
    let mut next =
        Box::pin(workers.start_for(Some(&attempt), &COMPONENT, Some((&caller, deadline))));
    assert!(futures::poll!(next.as_mut()).is_pending());
    assert_eq!(spawned(&workers), 1);
    release.send(()).unwrap();
    let _first = first.await.unwrap();
    let _second = next.await.unwrap();
    assert_eq!(spawned(&workers), 2);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_free_second_slot_cannot_start_another_version_before_release() {
    use crate::ext_worker::tests::{all_slots_return, hold_release, spawned};
    use tokio::time::{Duration, advance, pause, resume};

    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let (notice, release) = {
        let slot = calls.dispatch.0.lock().await;
        let worker = &slot.as_ref().unwrap().worker;
        (worker.end_notice(), hold_release(worker))
    };
    rig.update_and_approve().await;
    let ctx = rig.ctx();
    let first = rig.call(&ctx).await.unwrap();
    let approval = &first.scope.approval;
    let attempt = calls.workers.attempt(&approval.id, &approval.digest);
    let mut next = Box::pin(calls.workers.invoke(&rig.kernel, &ctx, first));
    tokio::select! {
        () = notice => {}
        result = &mut next => panic!("update ended before drain: {result:?}"),
    }
    let call = rig.call(&ctx).await.unwrap();
    pause();
    let second = Box::pin(calls.workers.invoke(&rig.kernel, &ctx, call));
    for mut waiting in [next, second] {
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        advance(Duration::from_secs(31)).await;
        assert_eq!(waiting.await, Err(WorkerError::Busy));
        assert!(!rig.kernel.queue().backoff.blocked(&attempt));
        assert_eq!(spawned(&calls.workers), 1);
    }
    resume();
    release.send(()).unwrap();
    all_slots_return(&calls.workers).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_busy_update_does_not_lose_its_place_to_another_extension() {
    use crate::ext_worker::tests::{hold_release, spawned};

    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let (notice, release) = {
        let slot = calls.dispatch.0.lock().await;
        let worker = &slot.as_ref().unwrap().worker;
        (worker.end_notice(), hold_release(worker))
    };
    rig.update_and_approve().await;
    let entry = Fixture::install(&rig.kernel, rig.dir.path(), "another").await;
    rig.enable(&entry).await;
    let mut update = Box::pin(calls.invoke(&rig));
    tokio::select! {
        () = notice => {}
        result = &mut update => panic!("update ended before drain: {result:?}"),
    }
    let result = calls.another(&rig, &entry.name).await.unwrap();
    assert_eq!(result["output"]["tool"]["Ok"], "1");
    assert!(futures::poll!(update.as_mut()).is_pending());
    assert_eq!(spawned(&calls.workers), 2);
    release.send(()).unwrap();
    assert_eq!(update.await.unwrap()["output"]["tool"]["Ok"], "1");
    assert_eq!(spawned(&calls.workers), 3);
    rig.kernel.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn backoff_limits_restarts_per_approved_component() {
    use std::time::Duration;

    let history = queue::Backoff::default();
    let key = |id: &str, digest: &str| Attempt {
        id: id.into(),
        digest: digest.into(),
        failure: std::sync::OnceLock::new(),
    };
    let notes = key("notes", "one");
    for milliseconds in [999, 1_999, 59_999, 59_999] {
        history.failed(&notes);
        assert!(!history.blocked(&key("notes", "two")));
        assert!(!history.blocked(&key("other", "one")));
        tokio::time::advance(Duration::from_millis(milliseconds)).await;
        assert!(history.blocked(&notes));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!history.blocked(&notes));
    }
    history.clear(&notes);
    history.failed(&notes);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!history.blocked(&notes));
    history.failed(&notes);
    for index in 0..63 {
        history.failed(&key("other", &index.to_string()));
    }
    assert!(history.blocked(&notes));
    history.failed(&key("other", "last"));
    assert!(!history.blocked(&notes));
}

#[tokio::test]
async fn failed_starts_delay_only_the_failed_digest() {
    use crate::ext_worker::tests::{all_slots_return, spawned};

    let rig = approved().await;
    let calls = Calls::new();
    let backoff = &rig.kernel.queue().backoff;
    for (attempts, delay) in [(1, 1), (2, 2), (3, 60), (4, 60)] {
        let ctx = rig.ctx();
        let mut call = rig.call(&ctx).await.unwrap();
        call.component = Bytes::from_static(b"not a component");
        let result = calls.workers.invoke(&rig.kernel, &ctx, call).await;
        assert_eq!(
            result,
            Err(WorkerError::Refused(json!({"error":"compile"})))
        );
        all_slots_return(&calls.workers).await;
        backoff.set_remaining(delay, 3600);
        assert_eq!(calls.invoke(&rig).await, Err(WorkerError::Busy));
        assert_eq!(spawned(&calls.workers), attempts);
        if attempts < 4 {
            backoff.set_remaining(delay, 0);
        }
    }
    rig.update_and_approve().await;
    calls.count(&rig, "1").await;
    assert_eq!(spawned(&calls.workers), 5);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_permission_refusal_does_not_delay_a_new_approval() {
    let rig = approved().await;
    let calls = Calls::new();
    let ctx = rig.ctx();
    let call = rig.call(&ctx).await.unwrap();
    let approval = &call.scope.approval;
    let attempt = calls.workers.attempt(&approval.id, &approval.digest);
    let held = calls
        .workers
        .start_for(Some(&attempt), &call.component, None)
        .await
        .unwrap();
    let log = rig.dir.path().join("start.log");
    let subscriber = tracing_subscriber::fmt()
        .with_writer(fs::File::create(&log).unwrap())
        .finish();
    test_tempdir::keep_log_lines();
    let _capture = tracing::subscriber::set_default(subscriber);
    let blocked = "previous extension worker still holds its slot";
    let start = calls.workers.invoke(&rig.kernel, &ctx, call);
    tokio::pin!(start);
    tokio::select! {
        () = async {
            while !fs::read_to_string(&log).unwrap().contains(blocked) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        } => {}
        result = &mut start => panic!("start ended before the slot wait: {result:?}"),
    }
    rig.withdraw().await;
    assert_eq!(start.await, denied(false));
    assert!(!rig.kernel.queue().backoff.blocked(&attempt));
    held.stop().await;
    approve_again(&rig).await;
    calls.count(&rig, "1").await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_waiter_before_the_start_reservation_does_not_retry_a_failed_start() {
    use crate::ext_worker::tests::{all_slots_return, spawned};

    let rig = approved().await;
    let calls = Calls::new();
    let ctx = rig.ctx();
    let invoke = |mut call: Admission| {
        call.component = Bytes::from_static(b"not a component");
        calls.workers.invoke(&rig.kernel, &ctx, call)
    };
    let occupied = calls.hold_notes().await;
    let mut first = Box::pin(invoke(rig.call(&ctx).await.unwrap()));
    let mut second = Box::pin(invoke(rig.call(&ctx).await.unwrap()));
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert_eq!(spawned(&calls.workers), 0);
    drop(occupied);
    let failure = Err(WorkerError::Refused(json!({"error":"compile"})));
    assert_eq!(first.await, failure);
    all_slots_return(&calls.workers).await;
    assert_eq!(second.await, failure);
    assert_eq!(spawned(&calls.workers), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_departing_waiter_returns_its_turn_without_an_invoke() {
    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let ctx = rig.ctx();
    let dispatch = &calls.dispatch;
    let occupied = dispatch.0.lock().await;
    for cancel in [true, false] {
        let ctx = RequestCtx {
            cancel: ctx.cancel.child_token(),
            ..ctx.clone()
        };
        let call = rig.call(&ctx).await.unwrap();
        let mut waiting = Box::pin(calls.workers.invoke(&rig.kernel, &ctx, call));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        if cancel {
            ctx.cancel.cancel();
            assert_eq!(waiting.await, denied(false));
        }
    }
    drop(occupied);
    calls.count(&rig, "2").await;
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_dropped_call_without_a_reply_ends_at_its_first_deadline_after_one_invoke() {
    use crate::ext_worker::tests::{all_slots_return, silent_invoke, spawned};

    let rig = approved().await;
    let ctx = rig.ctx();
    let mut call = rig.call(&ctx).await.unwrap();
    call.component = Bytes::from_static(include_bytes!("../../fleet-ext-host/fixtures/guest.wasm"));
    let (workers, sent) = silent_invoke(rig.id);
    let mut invoke = Box::pin(workers.invoke(&rig.kernel, &ctx, call));
    let observed = tokio::select! {
        observed = sent => observed,
        result = &mut invoke => panic!("call ended before invoke: {result:?}"),
    };
    drop(invoke);
    observed.check().await;
    all_slots_return(&workers).await;
    assert_eq!(spawned(&workers), 1);
    assert!(workers.dispatch[0].0.lock().await.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_tool_error_keeps_both_stores_but_a_trap_resets_only_one() {
    let rig = approved().await;
    let other = approved().await;
    let calls = Calls::new();
    calls.count(&other, "1").await;
    calls.count(&rig, "1").await;
    let ctx = rig.ctx();
    let invoke = async |mode: &str| {
        let args = json!({"op":mode});
        let call = rig
            .kernel
            .admit_fixture(&ctx, "notes", "add", &args)
            .await
            .unwrap();
        calls.workers.invoke(&rig.kernel, &ctx, call).await.unwrap()
    };
    let error = invoke("error").await;
    assert_eq!(error["output"]["tool"]["Err"], "2");
    assert_eq!(
        run::reply(error, true),
        ExtensionOutcome::Result {
            text: "2".into(),
            is_error: true,
            temporary: true
        }
    );
    calls.count(&rig, "3").await;
    let trap = invoke("trap").await;
    assert_eq!(trap["error"], "trap");
    assert!(matches!(
        run::reply(trap, true),
        ExtensionOutcome::Result { is_error: true, .. }
    ));
    calls.count(&rig, "1").await;
    calls.count(&other, "2").await;
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
    rig.kernel.shutdown().await;
    other.kernel.shutdown().await;
}

mod reply_mapping {
    use super::*;
    use crate::ext_scope::run::{failure, reply};
    use fleet_protocol::response::ExtensionOutcome as Outcome;

    #[test]
    fn a_possible_invoke_never_returns_a_pre_call_failure() {
        for cause in [
            End::Stopped,
            End::TimeLimit,
            End::MemoryLimit,
            End::Unsupervised,
            End::WorkerEnded,
            End::Protocol,
        ] {
            let ended = |may_have_run| {
                failure(&WorkerError::Ended {
                    cause,
                    may_have_run,
                })
            };
            assert_eq!(ended(false), Outcome::Unavailable);
            assert_eq!(ended(true), Outcome::Unknown);
        }
        let denied = |may_have_run| failure(&WorkerError::Denied { may_have_run });
        assert_eq!(denied(false), REFUSED);
        assert_eq!(denied(true), Outcome::Unknown);
        assert_eq!(failure(&WorkerError::ReplyBusy), Outcome::ReplyBusy);
        assert_eq!(failure(&WorkerError::Busy), Outcome::Busy);
        assert_eq!(failure(&WorkerError::InvalidInput), Outcome::InvalidInput);
        assert_eq!(failure(&WorkerError::EarlierWorker), Outcome::EarlierWorker);
        assert_eq!(failure(&WorkerError::Start), Outcome::StartFailed);
        assert_eq!(
            failure(&WorkerError::Refused(json!({"error":"compile"}))),
            Outcome::ComponentRefused
        );
    }

    #[test]
    fn only_component_errors_report_component_refusal() {
        let refused = |code| failure(&WorkerError::Refused(json!({"error":code})));
        for code in ["compile", "contract", "import", "instantiate", "capacity"] {
            assert_eq!(refused(code), Outcome::ComponentRefused);
        }
        assert_eq!(refused("engine"), Outcome::StartFailed);
        for code in [
            "size", "digest", "protocol", "scope", "trap", "output", "unknown",
        ] {
            assert_eq!(refused(code), Outcome::Unavailable);
        }
    }

    #[tokio::test]
    async fn a_full_worker_at_open_is_busy_until_a_store_closes() {
        let first = approved().await;
        let second = approved().await;
        let calls = Calls::new();
        calls.count(&first, "1").await;
        let scope = |number: usize| json!({"session": number, "activation": u64::MAX});
        {
            let mut slot = calls.dispatch.0.lock().await;
            let worker = &mut slot.as_mut().unwrap().worker;
            for number in 1..fleet_protocol::extension::MAX_STORES {
                let open = json!({"op": "open", "scope": scope(number)});
                assert_eq!(worker.exchange(&open).await.unwrap()["ok"], true);
            }
        }
        let error = calls.invoke(&second).await.unwrap_err();
        assert_eq!(failure(&error), Outcome::Busy);
        {
            let mut slot = calls.dispatch.0.lock().await;
            let worker = &mut slot.as_mut().unwrap().worker;
            let close = json!({"op": "close", "scope": scope(1)});
            assert_eq!(worker.exchange(&close).await.unwrap()["ok"], true);
        }
        calls.count(&second, "1").await;
        assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
        first.kernel.shutdown().await;
        second.kernel.shutdown().await;
    }

    #[test]
    fn invoke_errors_never_claim_the_tool_did_not_run() {
        for code in fleet_protocol::extension::ERRORS.split_whitespace() {
            let result = reply(json!({"error":code}), true);
            let text = match code {
                "trap" => "Extension tool trapped.",
                "output" => "Extension reply too large.",
                _ => {
                    assert_eq!(result, Outcome::Unknown, "{code}");
                    continue;
                }
            };
            let expected = Outcome::Result {
                text: text.into(),
                is_error: true,
                temporary: true,
            };
            assert_eq!(result, expected);
            assert_eq!(
                reply(
                    json!({"error":code,"message":"guest-marker","invalidated":true}),
                    true
                ),
                expected
            );
        }
    }
}

#[test]
fn service_discards_an_invalid_result_and_replaces_an_oversized_reply() {
    for output in [
        json!(0),
        json!({"tool":{"Ok":"a","Err":"b"}}),
        json!({"panel":[]}),
    ] {
        assert_eq!(
            run::reply(json!({"output":output,"invalidated":false}), true),
            ExtensionOutcome::Unknown
        );
    }
    let large = json!({"error":"output","invalidated":false,"message":"guest-marker"});
    assert_eq!(
        run::reply(large, false),
        ExtensionOutcome::Result {
            text: "Extension reply too large.".into(),
            is_error: true,
            temporary: false
        }
    );
}

#[tokio::test]
async fn a_second_session_waiting_for_the_same_start_gets_its_failure() {
    let rig = approved().await;
    let other = approved().await;
    let mut calls = Calls::new();
    calls.workers.pause_start = Some(rig.id);
    let first_ctx = rig.ctx();
    let next_ctx = other.ctx();
    let mut first = rig.call(&first_ctx).await.unwrap();
    let mut next = other.call(&next_ctx).await.unwrap();
    first.component = Bytes::from_static(b"not a component");
    next.component = first.component.clone();
    let (reached, release) = DURING_START.arm(rig.id);
    let mut start = Box::pin(calls.workers.invoke(&rig.kernel, &first_ctx, first));
    tokio::select! {
        ready = reached => ready.unwrap(),
        result = &mut start => panic!("start ended before the pause: {result:?}"),
    }
    let mut waiting = Box::pin(calls.workers.invoke(&other.kernel, &next_ctx, next));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    release.send(()).unwrap();
    let failure = Err(WorkerError::Refused(json!({"error":"compile"})));
    assert_eq!(start.await, failure);
    assert_eq!(waiting.await, failure);
    crate::ext_worker::tests::all_slots_return(&calls.workers).await;
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
    rig.kernel.shutdown().await;
    other.kernel.shutdown().await;
}

#[tokio::test]
async fn admission_limits_count_escaped_frame_bytes() {
    let rig = approved().await;
    let calls = Calls::new();
    let ctx = rig.ctx();
    let args = json!({"text":"\\".repeat(fleet_protocol::extension::MAX_FRAME / 4)});
    let call = rig
        .kernel
        .admit_fixture(&ctx, "notes", "add", &args)
        .await
        .unwrap();
    let result = calls.workers.invoke(&rig.kernel, &ctx, call).await;
    assert_eq!(result, Err(WorkerError::InvalidInput));
    assert!(calls.dispatch.0.lock().await.is_none());
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_departure_before_invoke_preserves_the_worker_without_running_the_tool() {
    for gate in [&DURING_START, &AFTER_WRITE] {
        let rig = approved().await;
        let mut calls = Calls::new();
        calls.workers.pause_start = Some(rig.id);
        calls.leave_at(&rig, gate).await;
        calls.workers.pause_start = None;
        calls.count(&rig, "1").await;
        assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn dropping_a_caller_preserves_both_stores_and_never_replays_an_invoke() {
    let rig = approved().await;
    let other = approved().await;
    let calls = Calls::new();
    calls.count(&other, "1").await;
    calls.leave_at(&rig, &BEFORE_WRITE).await;
    calls.count(&rig, "1").await;
    calls.leave_at(&rig, &AFTER_WRITE).await;
    calls.count(&other, "2").await;
    calls.count(&rig, "3").await;
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 1);
    rig.kernel.shutdown().await;
    other.kernel.shutdown().await;
}

#[tokio::test]
async fn a_withdrawal_during_worker_start_prevents_open() {
    let rig = approved().await;
    let mut calls = Calls::new();
    calls.workers.pause_start = Some(rig.id);
    let (mut sent, release) = AFTER_WRITE.arm(rig.id);
    release.send(()).unwrap();
    let result = calls
        .paused(&rig, &DURING_START, async || rig.withdraw().await)
        .await;
    assert_eq!(result, denied(false));
    assert!(sent.try_recv().is_err(), "the worker got an open");
    let slot = calls.dispatch.0.lock().await;
    assert!(slot.as_ref().unwrap().stores.is_empty());
    drop(slot);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn busy_answer_before_the_first_byte_preserves_the_store() {
    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let mut lowering = None;
    let result = calls
        .paused(&rig, &BEFORE_WRITE, async || {
            lowering = Some(rig.kernel.deps.credentials.cold_lowering().unwrap());
        })
        .await;
    assert_eq!(result, Err(WorkerError::Busy));
    assert!(busy(&rig.call(&rig.ctx()).await));
    drop(lowering);
    calls.count(&rig, "2").await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn busy_answer_bounds_the_reply_check_while_a_parallel_call_runs() {
    use tokio::time::{pause, resume, timeout};

    let rig = approved().await;
    let calls = Calls::new();
    let (reply, release) = AFTER_REPLY.arm(rig.id);
    let mut first = Box::pin(calls.invoke(&rig));
    tokio::select! {
        ready = reply => ready.unwrap(),
        result = &mut first => panic!("no reply: {result:?}"),
    }
    let (reading, _hold) = CALLER_READ.arm(rig.id);
    release.send(()).unwrap();
    tokio::select! {
        ready = reading => ready.unwrap(),
        result = &mut first => panic!("no reply check: {result:?}"),
    }
    calls.count(&rig, "2").await;
    pause();
    let result = timeout(fleet_protocol::extension::EXCHANGE_LIMIT, first)
        .await
        .expect("the stalled reply check exceeded its deadline");
    assert_eq!(result, Err(WorkerError::ReplyBusy));
    resume();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_withdrawal_before_the_first_byte_wins() {
    let rig = approved().await;
    let calls = Calls::new();
    let (mut sent, release) = AFTER_WRITE.arm(rig.id);
    let result = calls
        .paused(&rig, &BEFORE_WRITE, async || {
            rig.withdraw().await;
            release.send(()).unwrap();
        })
        .await;
    assert!(sent.try_recv().is_err(), "the worker got an invoke");
    assert_eq!(result, denied(false));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_withdrawal_during_a_call_drops_the_reply() {
    let rig = approved().await;
    let other = approved().await;
    let calls = Calls::new();
    calls.count(&other, "1").await;
    let result = calls
        .paused(&rig, &AFTER_REPLY, async || rig.withdraw().await)
        .await;
    assert_eq!(result, denied(true));
    calls.count(&other, "2").await;
    rig.kernel.shutdown().await;
    other.kernel.shutdown().await;
}

#[tokio::test]
async fn a_lower_mode_during_a_call_drops_the_reply() {
    let rig = approved().await;
    let calls = Calls::new();
    let scope = rig.scope().await;
    let result = calls
        .paused(&rig, &AFTER_REPLY, async || rig.lower().await)
        .await;
    assert_eq!(result, denied(true));
    assert!(!scope.retired.is_cancelled());
    assert_eq!(
        calls.dispatch.0.lock().await.as_ref().unwrap().stores.len(),
        1
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_lower_mode_before_the_first_byte_refuses() {
    let rig = approved().await;
    let calls = Calls::new();
    let result = calls
        .paused(&rig, &BEFORE_WRITE, async || rig.lower().await)
        .await;
    assert_eq!(result, denied(false));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_withdrawn_call_that_is_too_slow_stops_the_worker() {
    let rig = approved().await;
    let calls = Calls::new();
    let (sent, _hold) = AFTER_WRITE.arm(rig.id);
    let mut call = Box::pin(calls.invoke(&rig));
    tokio::select! {
        ready = sent => ready.unwrap(),
        result = &mut call => panic!("call did not reach the worker: {result:?}"),
    }
    rig.withdraw().await;
    assert_eq!(
        call.await,
        Err(WorkerError::Ended {
            cause: crate::ext_worker::End::TimeLimit,
            may_have_run: true,
        })
    );
    crate::ext_worker::tests::all_slots_return(&calls.workers).await;
    assert!(calls.dispatch.0.lock().await.is_none());
    assert!(refused(rig.call(&rig.ctx()).await));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_withdrawal_returns_while_the_call_runs() {
    let rig = approved().await;
    let calls = Calls::new();
    let result = calls
        .paused(&rig, &AFTER_WRITE, async || {
            tokio::time::pause();
            tokio::time::advance(fleet_protocol::extension::QUEUE_LIMIT).await;
            tokio::time::resume();
            rig.withdraw().await;
        })
        .await;
    assert_eq!(result, denied(true));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn an_approval_given_again_never_uses_the_old_store() {
    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    approve_again(&rig).await;
    calls.count(&rig, "2").await;
    calls
        .replace(&rig, &AFTER_REPLY, async || {
            rig.withdraw().await;
            approve_again(&rig).await;
        })
        .await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_reopened_session_never_gets_the_old_reply() {
    let rig = approved().await;
    let calls = Calls::new();
    calls
        .replace(&rig, &AFTER_REPLY, async || {
            rig.kernel.sessions.park(rig.id).await.unwrap();
            rig.kernel
                .sessions
                .resume(
                    &RequestCtx::internal(),
                    rig.id,
                    fleet_protocol::StopScope::Session,
                )
                .await
                .unwrap();
        })
        .await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn an_idle_withdrawal_closes_its_store() {
    let rig = approved().await;
    let calls = Calls::new();
    calls.count(&rig, "1").await;
    let watcher = {
        let mut slot = calls.dispatch.0.lock().await;
        slot.as_mut().unwrap().stores[0].watcher.take().unwrap()
    };
    rig.withdraw().await;
    watcher.await.expect("the retirement watcher did not run");
    let slot = calls.dispatch.0.lock().await;
    assert!(slot.as_ref().unwrap().stores.is_empty());
    drop(slot);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn repeated_approvals_do_not_exhaust_store_capacity() {
    let rig = approved().await;
    let calls = Calls::new();
    for _ in 0..=fleet_protocol::extension::MAX_STORES {
        calls.count(&rig, "1").await;
        rig.withdraw().await;
        approve_again(&rig).await;
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn each_missing_condition_refuses() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let saved = rig.record().await;
    let mut missed = Vec::new();
    for case in [
        "absent", "off", "stale", "mode", "field", "digest", "grants", "panel",
    ] {
        let mut record = saved.clone();
        let approval = &mut record.selection.extensions[0];
        match case {
            "absent" => record.selection.extensions.clear(),
            "off" => record.selection.enabled.clear(),
            "stale" => approval.stale = true,
            "mode" => approval.mode = ExtensionMode::Unknown("future".into()),
            "field" => {
                approval.extra.insert("restriction".into(), json!(true));
            }
            "digest" => approval.digest = "0".repeat(64),
            "grants" => approval.grants.truncate(1),
            _ => approval.mode = ExtensionMode::StampedPanelOnly,
        }
        rig.kernel
            .deps
            .store
            .write(WriteCmd::PutPluginSelection {
                scope: SelectionScope::Session(rig.id),
                record: record.clone(),
            })
            .await
            .unwrap();
        if !refused(rig.call(&rig.ctx()).await) {
            missed.push(case);
        }
        assert_eq!(rig.record().await, record);
    }
    rig.kernel.shutdown().await;
    assert!(missed.is_empty(), "{missed:?}");
}

#[tokio::test]
async fn raw_run_extension_cannot_start_a_worker_even_with_consent() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let before = rig.kernel.deps.supervisor.spawned_total();
    for ctx in [rig.ctx(), RequestCtx::internal()] {
        let body = from_value(json!({"method":"run_extension","params":{"action":{
            "kind":"call","extension":"notes","tool":"add","arguments":{}
        }}}))
        .unwrap();
        let error = rig.kernel.handle(&ctx, body).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthorized);
    }
    assert!(rig.kernel.extension_queue.get().is_none());
    assert_eq!(rig.kernel.deps.supervisor.spawned_total(), before);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_switch_alone_starts_nothing() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, false).await;
    let off = refused(rig.call(&rig.ctx()).await);
    let change = SelectionChange::Patch(from_value(json!({"enable":["notes"]})).unwrap());
    rig.kernel
        .sessions
        .change_plugins_from(rig.id, change, &rig.ctx().caller)
        .await
        .unwrap();
    let children = rig.kernel.deps.supervisor.children();
    assert!(children.iter().all(|child| child.label != "fleet-ext-host"));
    rig.call(&rig.ctx()).await.unwrap();
    rig.kernel.shutdown().await;
    assert!(off);
}

#[tokio::test]
async fn a_pending_copy_is_refused_until_idle() {
    let rig = Fixture::new(HarnessKind::Claude).await;
    rig.native_worker();
    let (project, worktree) = rig.project().await;
    let probe = install_unapproved_probe(&rig).await;
    let patch = json!({"enable":["probe"],"extensions":[{
        "op":"enable","id":"probe","mode":"declared","digest":probe.root,"grants":["tools"]
    }]});
    rig.kernel
        .deps
        .plugins
        .change_project_selection(project, SelectionChange::Patch(from_value(patch).unwrap()))
        .await
        .unwrap();
    rig.kernel
        .deps
        .plugins
        .change_project_selection(project, rig.approval(true))
        .await
        .unwrap();
    let gate = rig.kernel.sessions.starting_gate();
    let (starting, resume) = gate.arm(rig.id);
    let check = async {
        starting.await.unwrap();
        let (ready, publish) = gate.arm(rig.id);
        resume.send(()).unwrap();
        ready.await.unwrap();
        assert_eq!(
            rig.record().await.selection.extensions[0]
                .stamp
                .pending_from,
            Some(project)
        );
        let host = rig.driver.host.lock().clone().unwrap();
        assert!(host.tools().iter().any(|tool| tool.name == NATIVE));
        let (mut reading, release) = DURING_READ.arm(rig.id);
        tokio::select! {
            () = native_refused(&host) => {}
            _ = &mut reading => panic!("pending approval reached the package read"),
        }
        drop(release);
        let denied = refused(rig.call(&rig.ctx()).await);
        publish.send(()).unwrap();
        (denied, host, reading)
    };
    let create = rig.create(
        HarnessKind::Claude,
        PermissionMode::FullAccess,
        Some(worktree),
    );
    let ((), (denied, host, mut reading)) = tokio::join!(Box::pin(create), Box::pin(check));
    assert!(Arc::ptr_eq(&host, &rig.turn("inherited").await));
    enable_probe(&rig, &probe).await;
    assert!(Arc::ptr_eq(&host, &rig.turn("same approval").await));
    assert_eq!(native_read(&host).await, ToolOutput::ok("0"));
    reading.try_recv().unwrap();
    rig.call(&rig.ctx()).await.unwrap();
    rig.kernel.shutdown().await;
    assert!(denied);
}

#[tokio::test]
async fn a_project_change_does_not_reach_a_ready_session() {
    let rig = Fixture::new(HarnessKind::Claude).await;
    let (project, worktree) = rig.project().await;
    rig.create(
        HarnessKind::Claude,
        PermissionMode::FullAccess,
        Some(worktree),
    )
    .await;
    rig.kernel
        .sessions
        .change_plugins(
            rig.id,
            SelectionChange::Patch(from_value(json!({"enable":["notes"]})).unwrap()),
        )
        .await
        .unwrap();
    let before = rig.record().await;
    rig.kernel
        .deps
        .plugins
        .change_project_selection(project, rig.approval(true))
        .await
        .unwrap();
    assert_eq!(rig.record().await, before);
    assert!(refused(rig.call(&rig.ctx()).await));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn only_declared_tools_are_admitted() {
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let mut missed = Vec::new();
    for (tool, args) in [
        ("other", json!({})),
        ("add", json!([])),
        ("add", json!(null)),
    ] {
        if !refused(
            rig.kernel
                .admit_fixture(&rig.ctx(), "notes", tool, &args)
                .await,
        ) {
            missed.push((tool, args));
        }
    }
    rig.kernel.shutdown().await;
    assert!(missed.is_empty(), "{missed:?}");
}

#[tokio::test]
async fn the_complete_root_must_match() {
    use std::os::unix::fs::PermissionsExt as _;
    let rig = Fixture::approved(HarnessKind::Claude, PermissionMode::FullAccess, true).await;
    let plugin = crate::plugins::plugin_ref(&rig.entry).unwrap();
    let root = rig.kernel.deps.plugins.store().root_path(&plugin);
    let mut missed = Vec::new();
    for name in [
        "extension.wasm",
        "fleet-extension.toml",
        ".claude-plugin/plugin.json",
    ] {
        let path = root.join(name);
        let original = fs::read(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(&path, [&original[..], b"\n"].concat()).unwrap();
        if !refused(rig.call(&rig.ctx()).await) {
            missed.push(name);
        }
        fs::write(&path, original).unwrap();
    }
    rig.kernel.shutdown().await;
    assert!(missed.is_empty(), "{missed:?}");
}

#[tokio::test]
async fn only_a_person_can_select_an_explicit_extension_target() {
    let rig = approved().await;
    let person = person();
    let agent = rig.ctx();
    let mixed = RequestCtx {
        tool_credential_generation: agent.tool_credential_generation,
        ..person.clone()
    };
    assert!(refused(rig.selected(&mixed, Some(rig.id)).await));
    assert!(matches!(
        rig.kernel.extension_target(&person, None).await,
        Err(ExtensionOutcome::MissingSession)
    ));
    for id in [rig.id, SessionId::new()] {
        assert!(matches!(
            rig.kernel.extension_target(&agent, Some(id)).await,
            Err(ExtensionOutcome::SessionOverride)
        ));
    }
    for caller in [
        Caller::Internal,
        Caller::Remote(RemoteCaller { controller: None }),
        Caller::Unverified {
            conflicting_session_evidence: false,
        },
    ] {
        let ctx = RequestCtx {
            caller,
            ..person.clone()
        };
        assert!(refused(rig.selected(&ctx, Some(rig.id)).await));
    }
    assert!(refused(rig.selected(&person, Some(SessionId::new())).await));
    let call = rig.selected(&person, Some(rig.id)).await.unwrap();
    let calls = Calls::new();
    assert_eq!(
        calls.workers.invoke(&rig.kernel, &agent, call).await,
        denied(false)
    );
    let call = rig.call(&agent).await.unwrap();
    assert_eq!(
        calls.workers.invoke(&rig.kernel, &person, call).await,
        denied(false)
    );
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 0);
    let call = rig.selected(&person, Some(rig.id)).await.unwrap();
    let reply = calls
        .workers
        .invoke(&rig.kernel, &person, call)
        .await
        .unwrap();
    assert_eq!(reply["output"]["tool"]["Ok"], "1");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_second_binding_blocks_both_callers_before_start() {
    let rig = approved().await;
    let person = person();
    let agent = rig.ctx();
    let chosen = rig.selected(&person, Some(rig.id)).await.unwrap();
    let own = rig.call(&agent).await.unwrap();
    let _binding = rig.kernel.deps.credentials.register_process(
        own.target.binding.unwrap().process,
        SessionId::new(),
        PermissionMode::FullAccess,
    );
    let calls = Calls::new();
    for (ctx, call) in [(&person, chosen), (&agent, own)] {
        assert_eq!(
            calls.workers.invoke(&rig.kernel, ctx, call).await,
            denied(false)
        );
    }
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_person_cannot_follow_a_reopen_during_the_read() {
    for gate in [&DURING_READ, &BEFORE_RECHECK] {
        person_reopen(gate).await;
    }
}

async fn person_reopen(gate: &Gate) {
    let rig = approved().await;
    let person = person();
    let (reached, release) = gate.arm(rig.id);
    let mut reading = Box::pin(rig.selected(&person, Some(rig.id)));
    tokio::select! {
        ready = reached => ready.unwrap(),
        _ = &mut reading => panic!("the read ended before the second check"),
    }
    rig.kernel.sessions.park(rig.id).await.unwrap();
    assert!(refused(rig.selected(&person, Some(rig.id)).await));
    rig.kernel
        .sessions
        .resume(&person, rig.id, fleet_protocol::StopScope::Session)
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(refused(reading.await));
    assert!(rig.selected(&person, Some(rig.id)).await.is_ok());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn admission_requires_claude_even_with_one_dedicated_process() {
    let rig = approved().await;
    let ctx = rig.ctx();
    let first = rig.call(&ctx).await.unwrap();
    rig.kernel.sessions.change_list_kind(rig.id);
    assert!(refused(rig.call(&ctx).await));
    let person = person();
    assert!(refused(rig.selected(&person, Some(rig.id)).await));
    let calls = Calls::new();
    assert_eq!(
        calls.workers.invoke(&rig.kernel, &ctx, first).await,
        denied(false)
    );
    assert_eq!(crate::ext_worker::tests::spawned(&calls.workers), 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn only_the_verified_full_access_session_is_admitted() {
    use PermissionMode::{AcceptEdits, Ask, FullAccess, Plan};
    let mut missed = Vec::new();
    for (kind, mode) in [
        (HarnessKind::Claude, Plan),
        (HarnessKind::Claude, Ask),
        (HarnessKind::Claude, AcceptEdits),
        (HarnessKind::Codex, FullAccess),
        (HarnessKind::Acp, FullAccess),
    ] {
        let rig = Fixture::approved(kind, mode, true).await;
        if !refused(rig.call(&rig.ctx()).await) {
            missed.push(format!("{kind:?} {mode:?}"));
        }
        let person = person();
        if !refused(rig.selected(&person, Some(rig.id)).await) {
            missed.push(format!("person {kind:?} {mode:?}"));
        }
        rig.kernel.shutdown().await;
    }
    let rig = Fixture::approved(HarnessKind::Claude, FullAccess, true).await;
    let ctx = rig.ctx();
    let Caller::Session(session) = ctx.caller.clone() else {
        unreachable!()
    };
    for caller in [
        Caller::Person,
        Caller::Internal,
        Caller::Remote(RemoteCaller { controller: None }),
        Caller::Unverified {
            conflicting_session_evidence: false,
        },
        Caller::Session(SessionCaller {
            evidence: Evidence::Tree,
            ..session.clone()
        }),
        Caller::Session(SessionCaller {
            evidence: Evidence::Credential,
            ..session.clone()
        }),
        Caller::Session(SessionCaller {
            session: Some(SessionId::new()),
            ..session
        }),
    ] {
        if !refused(
            rig.call(&RequestCtx {
                caller: caller.clone(),
                ..ctx.clone()
            })
            .await,
        ) {
            missed.push(format!("{caller:?}"));
        }
    }
    if !refused(
        rig.call(&RequestCtx {
            list_peer: None,
            ..ctx.clone()
        })
        .await,
    ) {
        missed.push("missing peer".into());
    }
    let _replacement = rig.kernel.deps.credentials.issue(rig.id);
    if !refused(rig.call(&ctx).await) {
        missed.push("reissued".into());
    }
    rig.kernel.shutdown().await;
    assert!(missed.is_empty(), "{missed:?}");
}
