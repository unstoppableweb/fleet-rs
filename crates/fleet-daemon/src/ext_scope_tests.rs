use std::fs;
use std::sync::{Arc, LazyLock};

use fleet_core::model::{HarnessKind, PermissionMode, ProjectSource};
use fleet_core::plugins::{ExtensionMode, PluginEntry, PluginSource, SelectionRecord};
use fleet_core::{ProjectId, SessionId, WorktreeId};
use fleet_harness::{
    EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec, fake::FakeDriver,
};
use fleet_protocol::{CreateSession, ErrorCode};
use fleet_store::{SelectionScope, WriteCmd};
use serde_json::{from_value, json};

use super::*;
use crate::ctx::{Caller, Evidence, ProcessIdentity, RemoteCaller, SessionCaller};
use crate::plugins::SelectionChange;
use crate::test_gate::{Gate, Switch};
use crate::{DaemonConfig, DriverRegistry, Paths, test_support, test_tempdir};

const COMPONENT: &[u8] = b"\0asm\x0d\0\x01\0";
pub(super) static BEFORE_RECHECK: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static AFTER_REFUSAL: LazyLock<Gate> = LazyLock::new(Gate::default);
pub(super) static GRANT_REMOVED: LazyLock<Switch> = LazyLock::new(Switch::default);

struct Driver(HarnessKind, FakeDriver);

#[async_trait::async_trait]
impl HarnessDriver for Driver {
    fn kind(&self) -> HarnessKind {
        self.0
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        self.1.capabilities(agent)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        spec.on_process.as_ref().unwrap()(std::process::id());
        self.1.open(spec, sink).await
    }
}

struct Fixture {
    kernel: Arc<Kernel>,
    id: SessionId,
    entry: PluginEntry,
    dir: test_tempdir::TempDir,
}

impl Fixture {
    async fn new(kind: HarnessKind) -> Self {
        Self::with_config(kind, DaemonConfig::default()).await
    }

    async fn with_config(kind: HarnessKind, config: DaemonConfig) -> Self {
        let dir = test_tempdir::tempdir().unwrap();
        let kernel = test_support::open(
            Paths::new(dir.path().join("home")),
            config,
            DriverRegistry::new().with(Arc::new(Driver(kind, FakeDriver::default()))),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let path = dir.path().join("notes");
        fs::create_dir_all(path.join(".claude-plugin")).unwrap();
        fs::write(
            path.join(".claude-plugin/plugin.json"),
            r#"{"name":"notes"}"#,
        )
        .unwrap();
        fs::write(path.join("extension.wasm"), COMPONENT).unwrap();
        let manifest = r"
            api = '0.1'
            grants = ['tools', 'ui.session_panel']
            [[tools]]
            name = 'add'
            description = 'Add a note.'
            input_schema = {type='object'}
        ";
        fs::write(path.join("fleet-extension.toml"), manifest).unwrap();
        let entry = kernel
            .deps
            .plugins
            .add(PluginSource::Path { path, root: None })
            .await
            .unwrap()
            .0;
        Self {
            kernel,
            id: SessionId::new(),
            entry,
            dir,
        }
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
            ..RequestCtx::internal()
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
            .admit_extension(ctx, "notes", "add", &json!({}))
            .await
    }

    async fn withdraw(&self) {
        let patch = json!({"extensions":[{"op":"disable","id":"notes"}]});
        self.kernel
            .sessions
            .change_plugins(self.id, SelectionChange::Patch(from_value(patch).unwrap()))
            .await
            .unwrap();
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
        && error.message.contains("Fleet tool grant"))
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
    let result = during_read(async |rig| {
        use fleet_core::Change;
        let row = rig
            .kernel
            .sessions
            .update_settings(
                rig.id,
                Change::Keep,
                Change::Keep,
                Some(PermissionMode::Ask),
                None,
            )
            .await
            .unwrap();
        assert_eq!(row.permission_mode, PermissionMode::Ask);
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
        Some(admission.session),
        rig.ctx().tool_credential_generation
    );
    assert_ne!(admission.activation, 0);
    assert_eq!(admission.component, COMPONENT);
    assert_eq!(admission.tool, "add");
    assert_eq!(admission.arguments, "{}");
    assert_eq!(rig.record().await, before);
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
    let (project, worktree) = rig.project().await;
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
        let denied = refused(rig.call(&rig.ctx()).await);
        publish.send(()).unwrap();
        denied
    };
    let create = rig.create(
        HarnessKind::Claude,
        PermissionMode::FullAccess,
        Some(worktree),
    );
    let ((), denied) = tokio::join!(Box::pin(create), Box::pin(check));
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
                .admit_extension(&rig.ctx(), "notes", tool, &args)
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
async fn only_the_verified_full_access_session_is_admitted() {
    use PermissionMode::{AcceptEdits, Ask, FullAccess, Plan};
    let mut missed = Vec::new();
    for (kind, mode) in [
        (HarnessKind::Claude, Plan),
        (HarnessKind::Claude, Ask),
        (HarnessKind::Claude, AcceptEdits),
        (HarnessKind::Codex, FullAccess),
    ] {
        let rig = Fixture::approved(kind, mode, true).await;
        if !refused(rig.call(&rig.ctx()).await) {
            missed.push(format!("{kind:?} {mode:?}"));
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
