//! Caller authority from a harness process's lifetime floor, active sessions,
//! and lifetime session history.

use std::sync::Arc;

use fleet_core::SessionId;
use fleet_core::model::PermissionMode;
use fleet_protocol::error::ErrorCode;
use futures::future::BoxFuture;

use crate::credentials::{Credentials, Liveness};
use crate::ctx::{Caller, ProcessIdentity};
use crate::error::{ServiceError, ServiceResult};
use crate::sessions::SessionManager;

/// The Remote Control mode floor: no cap (the owner's decision O18,
/// 2026-11-17, "no cap, allow full access"). A remote caller may open and
/// send to sessions up to `full_access`, but it is still never the person:
/// `policy` refuses it every person-only method. Remote controllers own no
/// local sessions or process tree.
pub const REMOTE_FLOOR: PermissionMode = PermissionMode::FullAccess;

pub(crate) const FILES_REFUSED: &str = "This caller cannot attach a file by path. Write the path into the text, or the person can attach the file in the app or with the CLI.";

/// The authority of one request; credentials never raise a process's floor.
#[derive(Debug, Clone)]
pub struct CallerAuthority {
    /// `None` means unlimited authority (the person or internal automation).
    pub floor: Option<PermissionMode>,
    /// The sessions currently served by the caller's harness process.
    pub tree: Vec<SessionId>,
    /// The harness identity captured when the connection was classified.
    pub process: Option<ProcessIdentity>,
    /// The sessions that count as the caller's own for approvals: every
    /// session its harness processes have served, retained until a process
    /// exits. Asked when an approval is checked, not copied here.
    pub own: OwnSessions,
}

/// Who counts as the caller's own for approvals (see [`CallerAuthority::own`]):
/// the calling session itself, and every session its harness processes have
/// served. The process history is read only when an approval is checked
/// (`Credentials::served_or_unknown`), so a request that never answers one
/// copies nothing.
#[derive(Debug, Clone, Default)]
pub struct OwnSessions {
    /// The session calling through its own tools, if any.
    pub session: Option<SessionId>,
    /// The harness processes whose history counts.
    pub processes: Vec<ProcessIdentity>,
    diagnostics: Option<(&'static str, &'static str)>,
}

impl OwnSessions {
    /// Whether `target` is one of the caller's own sessions. A process that
    /// can no longer be confirmed counts it as its own (fail closed).
    fn contains(&self, credentials: &Credentials, target: SessionId) -> bool {
        self.session == Some(target)
            || self
                .processes
                .iter()
                .any(|&identity| credentials.served_or_unknown(identity, target))
    }
}

/// The harness processes a live session runs in.
#[derive(Debug, Clone, Default)]
pub struct HarnessProcesses {
    /// The identified ones.
    pub identities: Vec<ProcessIdentity>,
    /// A reported process could not be identified (its start time could not
    /// be read): authority from this session fails closed to `plan`.
    pub unresolved: bool,
}

/// Authority retained by a queued tool message; delivery can only lower it.
#[derive(Debug, Clone)]
pub(crate) struct QueuedAuthority {
    pub(crate) floor: PermissionMode,
    pub(crate) processes: HarnessProcesses,
    /// Every session whose text is in the queued item: one, until messages
    /// from several senders are merged. Each one's current row floor counts
    /// at delivery (see [`Reach::queued_sender_floor`]). With the first words of its own follow-up.
    pub(crate) senders: Vec<(SessionId, String)>,
    pub(crate) followups: Vec<uuid::Uuid>,
}

impl QueuedAuthority {
    /// Merged text must satisfy every contributing sender's and process's
    /// authority: any one of them refused refuses the whole item.
    pub(crate) fn merge(&mut self, other: Self) {
        for sender in other.senders {
            if !self.senders.iter().any(|(id, _)| *id == sender.0) {
                self.senders.push(sender);
            }
        }
        self.floor = lower(self.floor, other.floor);
        self.followups.extend(other.followups);
        self.processes.unresolved |= other.processes.unresolved;
        for identity in other.processes.identities {
            if !self.processes.identities.contains(&identity) {
                self.processes.identities.push(identity);
            }
        }
    }
}

/// Rechecks authorization immediately before each attempt to start a turn.
pub type SendGuard = Arc<dyn Fn() -> BoxFuture<'static, ServiceResult<()>> + Send + Sync>;
pub type Grant = (PermissionMode, HarnessProcesses);
pub(crate) type CommitCheck = fleet_harness::spi::CommitGate;

/// Shared authority checks for socket requests and scheduled delivery.
#[derive(Debug)]
pub struct Reach {
    credentials: Arc<Credentials>,
    sessions: Arc<SessionManager>,
}

impl Reach {
    /// Builds the authority service from the daemon's shared registries.
    #[must_use]
    pub fn new(credentials: Arc<Credentials>, sessions: Arc<SessionManager>) -> Arc<Self> {
        Arc::new(Self {
            credentials,
            sessions,
        })
    }

    /// Resolves authority from the process tree, never the attributed session.
    pub async fn authority(&self, caller: &Caller) -> CallerAuthority {
        let mut auth = CallerAuthority {
            floor: Some(PermissionMode::Plan),
            tree: Vec::new(),
            process: None,
            own: OwnSessions::default(),
        };
        let evidence = match caller {
            Caller::Session(session) => match session.evidence {
                crate::ctx::Evidence::Credential => "credential",
                crate::ctx::Evidence::Tree => "tree",
                crate::ctx::Evidence::Both => "both",
            },
            Caller::Unverified {
                conflicting_session_evidence: true,
            } => "conflicting",
            _ => "unknown",
        };
        auth.own.diagnostics = Some((caller.kind(), evidence));
        match caller {
            Caller::Person | Caller::Internal => auth.floor = None,
            Caller::Unverified { .. } => {}
            Caller::Remote(_) => auth.floor = Some(REMOTE_FLOOR),
            Caller::Session(caller) => {
                auth.process = caller.harness;
                if let Some(identity) = caller.harness
                    && let Some((tree, sticky)) = self.credentials.process_authority(identity)
                {
                    auth.floor = Some(self.creator_floor(&tree, sticky, Some(identity)).await);
                    auth.own.processes.push(identity);
                    auth.tree = tree;
                    // A process that disappeared while cold rows were read is unknown.
                    if self.credentials.sticky_floor(identity).is_none() {
                        auth.floor = Some(PermissionMode::Plan);
                        auth.tree.clear();
                    }
                }
            }
        }
        auth
    }

    /// The authority of a session calling through its own fleet tools (the
    /// delegation broker's caller, known by the session its tool route
    /// serves). It is held to what a socket caller from the same harness
    /// process would be: the lowest of the session's own autonomy floor and,
    /// for each harness process it runs in, that process's sticky floor and
    /// the live floors of the sessions it serves. A session that is gone is
    /// `plan`.
    pub async fn session_authority(&self, session: SessionId) -> CallerAuthority {
        let processes = self.sessions.harness_identities(session);
        self.session_authority_from(session, &processes).await
    }

    /// [`Reach::session_authority`] for the harness processes `processes`,
    /// captured when the call arrived. A check made later (a guard at
    /// delivery) must use them: once the calling session stops, its current
    /// identities are gone, and its own row could then read higher than the
    /// process that made the call. A captured identity that is gone or cannot
    /// be confirmed is `plan`.
    pub async fn session_authority_from(
        &self,
        session: SessionId,
        processes: &HarnessProcesses,
    ) -> CallerAuthority {
        let plan = |session| CallerAuthority {
            floor: Some(PermissionMode::Plan),
            tree: vec![session],
            process: None,
            own: OwnSessions {
                session: Some(session),
                processes: Vec::new(),
                diagnostics: None,
            },
        };
        let Ok(row) = self.sessions.get(session).await else {
            return plan(session);
        };
        let mut auth = CallerAuthority {
            floor: Some(self.sessions.autonomy(session, row.permission_mode).floor),
            tree: vec![session],
            process: None,
            own: OwnSessions {
                session: Some(session),
                processes: processes.identities.clone(),
                diagnostics: None,
            },
        };
        // A harness that reported a process fleetd could not identify is held
        // to `plan`, like an unidentified socket caller. One that reports no
        // process at all keeps the session's own floor.
        if processes.unresolved {
            return plan(session);
        }
        for &identity in &processes.identities {
            auth.process.get_or_insert(identity);
            // A reported process that is gone, or cannot be confirmed (see
            // `Credentials::process_authority`), fails closed.
            let Some((served, sticky)) = self.credentials.process_authority(identity) else {
                return plan(session);
            };
            let floor = self.creator_floor(&served, sticky, Some(identity)).await;
            auth.floor = Some(lower(auth.floor.unwrap_or(floor), floor));
            for served in served {
                if !auth.tree.contains(&served) {
                    auth.tree.push(served);
                }
            }
        }
        // The floors above were read across awaits: a process that went away
        // meanwhile fails closed, as in `authority`.
        if processes
            .identities
            .iter()
            .any(|&identity| self.credentials.sticky_floor(identity).is_none())
        {
            return plan(session);
        }
        auth
    }

    /// Queued work keeps its recorded cap, lowered by the sender's current
    /// autonomy and current captured processes. A proven exit contributes no
    /// authority; an unresolved or unknown identity fails closed (`None`,
    /// held to `plan`).
    pub(crate) async fn queued_sender_floor(
        &self,
        sender: SessionId,
        auth: &QueuedAuthority,
    ) -> Option<PermissionMode> {
        // Every sender whose text the item holds: the one it was queued
        // under and any merged in after it. A sender that is gone is `plan`.
        let mut floor = auth.floor;
        for sender in std::iter::once(sender).chain(auth.senders.iter().map(|s| s.0)) {
            let Ok(row) = self.sessions.get(sender).await else {
                return None;
            };
            floor = lower(
                floor,
                self.sessions.autonomy(sender, row.permission_mode).floor,
            );
        }
        if auth.processes.unresolved {
            return None;
        }
        for &identity in &auth.processes.identities {
            match self.credentials.queued_process_floor(identity) {
                (Liveness::Current, Some(sticky)) => floor = lower(floor, sticky),
                (Liveness::Gone, _) => {}
                (Liveness::Current | Liveness::Unknown, _) => return None,
            }
        }
        Some(floor)
    }

    /// Cheap extra filter under the broker lock. This can only refuse more;
    /// every retained mail item also carries the async queued-sender guard.
    pub(crate) fn queued_floor_backstop(
        &self,
        sender: SessionId,
        authority: &QueuedAuthority,
    ) -> PermissionMode {
        let mut floor = authority.floor;
        if authority.processes.unresolved {
            floor = lower(floor, PermissionMode::Plan);
        }
        // The recorded floor, with no OS probe under the broker lock: the
        // async guard every retained item carries probes anyway (and holds a
        // process of unknown liveness to `plan`, which this filter does not
        // see).
        for &identity in &authority.processes.identities {
            if let Some(sticky) = self.credentials.recorded_floor(identity) {
                floor = lower(floor, sticky);
            }
        }
        if let Some(live) = self.sessions.live_floor(sender) {
            floor = lower(floor, live);
        }
        floor
    }

    pub(crate) fn authority_settled(&self, epoch: u64) -> bool {
        self.credentials.authority_settled(epoch)
    }

    /// Runs `check` until no autonomy floor was lowered while it ran
    /// (`Credentials::settled_check`): the caller acts on an `Ok` with no
    /// await in between.
    pub(crate) async fn settled_check<F, Fut>(&self, check: F) -> ServiceResult<u64>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = ServiceResult<()>>,
    {
        self.credentials.settled_check(check).await
    }

    /// Refuses a target that could run with more autonomy than this caller.
    pub async fn check_reach(
        &self,
        auth: &CallerAuthority,
        target: SessionId,
    ) -> ServiceResult<()> {
        if auth.floor.is_none() {
            return Ok(());
        }
        let row = self.sessions.get(target).await?;
        let ceiling = self.sessions.autonomy(target, row.permission_mode).ceiling;
        Self::check_target_mode(auth, target, ceiling)
    }

    pub(crate) fn verified_sender(&self, caller: &Caller, auth: &CallerAuthority) -> bool {
        use crate::ctx::{Evidence, SessionCaller};
        matches!(caller, Caller::Session(SessionCaller { session: Some(id), harness: Some(process),
            evidence: Evidence::Tree | Evidence::Both }) if auth.tree.contains(id)
            && self.credentials.serves_now(*process, *id))
    }

    pub(crate) fn check_target_mode(
        auth: &CallerAuthority,
        target: SessionId,
        ceiling: PermissionMode,
    ) -> ServiceResult<()> {
        match auth.floor {
            Some(floor) if !ceiling.within(floor) => {
                let action = format!("act on session {target}");
                Err(refusal(&action, ceiling, floor, auth))
            }
            _ => Ok(()),
        }
    }

    /// Caps a requested mode at the caller's floor. `action` says what was
    /// asked, naming the session when there is one ("resume session ses_…"),
    /// for the refusal's words.
    pub fn check_mode(
        auth: &CallerAuthority,
        mode: PermissionMode,
        action: &str,
    ) -> ServiceResult<()> {
        match auth.floor {
            Some(floor) if !mode.within(floor) => Err(refusal(action, mode, floor, auth)),
            _ => Ok(()),
        }
    }

    /// Only full-access callers may approve an in-reach session their process
    /// has never served.
    pub async fn check_approval(
        &self,
        auth: &CallerAuthority,
        target: SessionId,
    ) -> ServiceResult<()> {
        let Some(floor) = auth.floor else {
            return Ok(());
        };
        self.check_reach(auth, target).await?;
        let own = auth.own.contains(&self.credentials, target);
        if !own && floor == PermissionMode::FullAccess {
            return Ok(());
        }
        let row = self.sessions.get(target).await?;
        let ceiling = self.sessions.autonomy(target, row.permission_mode).ceiling;
        let reason = if own {
            "answer an approval (its process served it, or is not at full_access) for session"
        } else {
            "answer an approval without a full_access caller floor for session"
        };
        Err(refusal(&format!("{reason} {target}"), ceiling, floor, auth))
    }

    /// Refuses files by path unless the caller and the root of its work have full access.
    pub(crate) async fn check_files(&self, auth: &CallerAuthority, any: bool) -> ServiceResult<()> {
        let (Some(floor), true) = (auth.floor, any) else {
            return Ok(());
        };
        let refused = || ServiceError::invalid(FILES_REFUSED).not_sent();
        let mut all = auth.tree.clone();
        for &id in &auth.tree {
            let row = self.sessions.get(id).await.map_err(|_| refused())?;
            all.push(row.root);
        }
        // Without a session there is no mode to read.
        if all.is_empty() {
            return Err(refused());
        }
        if self.creator_floor(&all, floor, auth.process).await == PermissionMode::FullAccess {
            return Ok(());
        }
        Err(refused())
    }

    pub(crate) fn replacement_floor(
        &self,
        session: SessionId,
        previous: ProcessIdentity,
        recorded: PermissionMode,
    ) -> Option<PermissionMode> {
        match self.credentials.process_authority(previous) {
            Some((served, _)) if served.contains(&session) => None,
            Some((_, sticky)) => Some(lower(recorded, sticky)),
            None => Some(recorded),
        }
    }

    /// Rechecks a scheduled send's recorded authority against current floors.
    pub async fn creator_floor(
        &self,
        tree: &[SessionId],
        recorded: PermissionMode,
        process: Option<ProcessIdentity>,
    ) -> PermissionMode {
        let mut floor = recorded;
        for &session in tree {
            let current = match self.sessions.get(session).await {
                Ok(row) => self.sessions.autonomy(session, row.permission_mode).floor,
                Err(_) => PermissionMode::Plan,
            };
            floor = lower(floor, current);
        }
        if let Some(sticky) = process.and_then(|id| self.credentials.sticky_floor(id)) {
            floor = lower(floor, sticky);
        }
        floor
    }
}

fn lower(a: PermissionMode, b: PermissionMode) -> PermissionMode {
    if a.within(b) { a } else { b }
}

fn refusal(
    what: &str,
    target: PermissionMode,
    caller: PermissionMode,
    auth: &CallerAuthority,
) -> ServiceError {
    let name = |mode| match mode {
        PermissionMode::Plan => "plan",
        PermissionMode::Ask => "ask",
        PermissionMode::AcceptEdits => "accept_edits",
        PermissionMode::FullAccess => "full_access",
    };
    let (class, evidence) = auth.own.diagnostics.unwrap_or(("unknown", "unknown"));
    let floor = name(caller);
    tracing::warn!(target: "fleet::audit", caller = class, evidence,
        caller_floor = floor, target_ceiling = name(target), "refused: reach");
    let reason = match (floor, class, evidence, auth.process) {
        ("plan", "session", "credential", None) => "The credential-only session caller stays at plan because a credential does not prove membership in a live harness process tree.".to_owned(),
        ("plan", "session", ..) if auth.own.processes.is_empty() => format!("The session caller has {evidence} evidence, but no live harness binding confirms its authority, so the floor stays at plan."),
        ("plan", "unverified", "conflicting", _) => "Fleet cannot confirm who the caller is, so the floor stays at plan. If you are the person, use the fleet app or a new terminal window.".to_owned(),
        ("plan", ..) => format!("The {class} caller has {evidence} evidence, so the floor stays at plan."),
        _ => format!("The {class} caller has {evidence} evidence, so the floor is {floor}."),
    };
    ServiceError::new(
        ErrorCode::Unauthorized,
        format!(
            "Refused to {what} (target mode {}, caller floor {}): this would act with more \
             autonomy than this caller has. Ask the person to do it themselves (in their own \
             terminal or in the fleet app); do not try to work around this. Reason: {reason}",
            name(target),
            name(caller),
        ),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::VecDeque;
    use std::path::Path;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, Session};
    use fleet_harness::fake::{FakeConfig, FakeDriver};
    use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
    use fleet_proc::{Supervisor, process_start_time};
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::CreateSession;
    use tokio::process::Command;

    use super::{CallerAuthority, OwnSessions, Reach};
    use crate::credentials::Credentials;
    use crate::ctx::{Caller, Evidence, ProcessIdentity, RequestCtx, SessionCaller};
    use crate::test_tempdir as tempfile;
    use crate::{DaemonConfig, DriverRegistry, Kernel, Paths};

    #[derive(Debug)]
    struct PooledFakeDriver {
        fake: FakeDriver,
        process_ids: Mutex<VecDeque<u32>>,
    }

    impl PooledFakeDriver {
        fn new(process_ids: impl IntoIterator<Item = u32>) -> Self {
            Self {
                fake: FakeDriver::new(FakeConfig::default()),
                process_ids: Mutex::new(process_ids.into_iter().collect()),
            }
        }
    }

    #[async_trait]
    impl HarnessDriver for PooledFakeDriver {
        fn kind(&self) -> HarnessKind {
            HarnessKind::Fake
        }

        fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
            self.fake.capabilities(agent)
        }

        async fn open(
            &self,
            spec: SessionSpec,
            sink: EventSink,
        ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
            let pid = self
                .process_ids
                .lock()
                .expect("process id queue")
                .pop_front()
                .expect("process id for open");
            if let Some(on_process) = &spec.on_process {
                on_process(pid);
            }
            self.fake.open(spec, sink).await
        }
    }

    async fn session(kernel: &Kernel, home: &Path, mode: PermissionMode) -> Session {
        kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    select: None,
                    harness: HarnessRef {
                        kind: HarnessKind::Fake,
                        agent: None,
                    },
                    worktree: None,
                    cwd: Some(home.to_owned()),
                    model: None,
                    reasoning_effort: None,
                    permission_mode: Some(mode),
                    endpoint: None,
                    title: None,
                    no_endpoint: false,
                    plugins: None,
                    disabled_skills: Vec::new(),
                    initial_prompt: None,
                    speed: None,
                    mcp_servers: None,
                },
            )
            .await
            .expect("session")
    }

    #[tokio::test]
    async fn remote_has_no_mode_cap_and_no_local_session_authority() {
        use crate::ctx::RemoteCaller;
        use fleet_core::event::Provenance;
        use fleet_core::remote::RemoteKind;
        use fleet_protocol::handshake::RemoteController;

        let home = tempfile::tempdir().expect("home");
        let kernel = crate::test_support::open(
            Paths::new(home.path()),
            DaemonConfig::default(),
            DriverRegistry::new(),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        for controller in [
            None,
            Some(RemoteController {
                device: "test-device".into(),
                kind: RemoteKind::Hosted,
                session: "remote-session".into(),
                delegated: false,
            }),
        ] {
            let caller = Caller::Remote(RemoteCaller { controller });
            let auth = kernel.reach.authority(&caller).await;
            assert_eq!(auth.floor, Some(PermissionMode::FullAccess));
            assert_eq!(auth.tree, Vec::<fleet_core::SessionId>::new());
            assert!(auth.process.is_none());
            assert!(auth.own.session.is_none());
            assert_eq!(
                auth.own.processes,
                Vec::<crate::ctx::ProcessIdentity>::new()
            );
            assert!(!caller.is_person());
            assert!(caller.session().is_none());
            assert_eq!(caller.provenance(), Provenance::System);
            assert_eq!(caller.view().kind, fleet_protocol::CallerKind::Remote);
            assert!(caller.view().session.is_none());
            assert_eq!(caller.kind(), "remote");
            assert!(Reach::check_mode(&auth, PermissionMode::FullAccess, "create session").is_ok());
        }
        kernel.shutdown().await;
    }

    /// The first read of a session fails and every later read works. The root
    /// of that session has less than full access.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_session_read_refuses_files() {
        let home = tempfile::tempdir().expect("home");
        let kernel = crate::test_support::open(
            Paths::new(home.path()),
            DaemonConfig::default(),
            DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        let root = session(&kernel, home.path(), PermissionMode::Ask).await;
        let mut row = root.clone();
        row.id = fleet_core::SessionId::new();
        row.parent = Some(root.id);
        row.depth = 1;
        row.permission_mode = PermissionMode::FullAccess;
        row.state = fleet_core::model::SessionState::Stopped;
        row.native = fleet_core::model::NativeRef::default();
        let auth = CallerAuthority {
            floor: Some(PermissionMode::FullAccess),
            tree: vec![row.id],
            process: None,
            own: OwnSessions::default(),
        };
        let (reach, store) = (Arc::clone(&kernel.reach), kernel.deps.store.clone());
        // Store reads run on the blocking threads of the runtime that asks.
        // This one has a single thread, so its reads run one after the other.
        let checked = tokio::task::spawn_blocking(move || {
            tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(1)
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let (open, gate) = std::sync::mpsc::channel::<()>();
                    let held = tokio::task::spawn_blocking(move || gate.recv());
                    let mut check = Box::pin(reach.check_files(&auth, true));
                    let waits = std::future::poll_fn(|cx| {
                        std::task::Poll::Ready(check.as_mut().poll(cx).is_pending())
                    });
                    assert!(waits.await, "the first read waits for the thread");
                    open.send(()).expect("open the gate");
                    held.await.expect("gate thread").expect("gate");
                    // The first read stands in line before this empty task.
                    let read = tokio::task::spawn_blocking(|| ());
                    read.await.expect("the first read ended without a row");
                    store
                        .write(fleet_store::WriteCmd::UpsertSession(row))
                        .await
                        .expect("the row is there for the next read");
                    check.await
                })
        });
        let error = checked
            .await
            .expect("check")
            .expect_err("an unread mode refuses the file");
        assert_eq!(error.message, super::FILES_REFUSED);
        assert!(error.not_sent);
        kernel.shutdown().await;
    }

    /// The liveness `approval_fails_closed_when_the_process_is_unknown` gives
    /// its fake process: 0 current, 1 unknown.
    static APPROVER_LIVENESS: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

    fn approver_probe(_: ProcessIdentity) -> crate::credentials::Liveness {
        match APPROVER_LIVENESS.load(std::sync::atomic::Ordering::SeqCst) {
            0 => crate::credentials::Liveness::Current,
            _ => crate::credentials::Liveness::Unknown,
        }
    }

    /// A full-access caller may approve a session its process never served,
    /// but only while that process is confirmed current: once its liveness
    /// is unknown, every session counts as its own, and the approval is
    /// refused.
    #[tokio::test]
    async fn approval_fails_closed_when_the_process_is_unknown() {
        let home = tempfile::tempdir().expect("home");
        let kernel = crate::test_support::open(
            Paths::new(home.path()),
            DaemonConfig::default(),
            DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        let credentials = Credentials::with_probe(approver_probe);
        let reach = Reach::new(Arc::clone(&credentials), Arc::clone(&kernel.sessions));
        let current = session(&kernel, home.path(), PermissionMode::FullAccess).await;
        let stranger = session(&kernel, home.path(), PermissionMode::FullAccess).await;
        // A real child, so that no code ever sees a made-up pid; the probe
        // decides its liveness.
        let (_child, identity) = child_process();
        let _binding = credentials.bind_process(
            identity.pid,
            identity.start_time,
            current.id,
            PermissionMode::FullAccess,
        );
        let auth = CallerAuthority {
            floor: Some(PermissionMode::FullAccess),
            tree: vec![current.id],
            process: Some(identity),
            own: OwnSessions {
                session: None,
                processes: vec![identity],
                diagnostics: None,
            },
        };
        APPROVER_LIVENESS.store(0, std::sync::atomic::Ordering::SeqCst);
        reach
            .check_approval(&auth, stranger.id)
            .await
            .expect("a current full-access process approves a session it never served");
        APPROVER_LIVENESS.store(1, std::sync::atomic::Ordering::SeqCst);
        let refused = reach
            .check_approval(&auth, stranger.id)
            .await
            .expect_err("an unknown process approves nothing");
        assert_eq!(refused.code, ErrorCode::Unauthorized);
        kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn approval_is_refused_for_a_session_its_process_served_before_reopen_elsewhere() {
        let home = tempfile::tempdir().expect("home");
        let kernel = crate::test_support::open(
            Paths::new(home.path()),
            DaemonConfig::default(),
            DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        let credentials = Credentials::new();
        let reach = Reach::new(Arc::clone(&credentials), Arc::clone(&kernel.sessions));
        let formerly_served = session(&kernel, home.path(), PermissionMode::FullAccess).await;
        let current = session(&kernel, home.path(), PermissionMode::FullAccess).await;

        let pid = std::process::id();
        let identity = ProcessIdentity {
            pid,
            start_time: process_start_time(pid).expect("current process start time"),
        };
        let prior_binding = credentials.bind_process(
            identity.pid,
            identity.start_time,
            formerly_served.id,
            PermissionMode::FullAccess,
        );
        drop(prior_binding);
        assert_eq!(
            credentials.process_authority(identity),
            Some((Vec::new(), PermissionMode::FullAccess))
        );

        let mut reopened_process = Command::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .expect("reopened process");
        let reopened_pid = reopened_process.id().expect("reopened pid");
        let reopened_identity = ProcessIdentity {
            pid: reopened_pid,
            start_time: process_start_time(reopened_pid).expect("reopened process start time"),
        };
        let reopened_binding = credentials.bind_process(
            reopened_identity.pid,
            reopened_identity.start_time,
            formerly_served.id,
            PermissionMode::FullAccess,
        );
        let current_binding = credentials.bind_process(
            identity.pid,
            identity.start_time,
            current.id,
            PermissionMode::FullAccess,
        );

        let auth = reach
            .authority(&Caller::Session(SessionCaller {
                session: Some(current.id),
                harness: Some(identity),
                evidence: Evidence::Tree,
            }))
            .await;
        assert_eq!(auth.floor, Some(PermissionMode::FullAccess));
        assert_eq!(auth.tree, vec![current.id]);
        assert!(auth.own.contains(&reach.credentials, formerly_served.id));
        assert_eq!(
            reach
                .check_approval(&auth, formerly_served.id)
                .await
                .expect_err("historically served session remains the caller's own")
                .code,
            ErrorCode::Unauthorized
        );

        drop(current_binding);
        reopened_process
            .kill()
            .await
            .expect("kill reopened process");
        reopened_process
            .wait()
            .await
            .expect("wait for reopened process");
        drop(reopened_binding);
        kernel.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_authority_refuses_approval_for_a_historically_served_session() {
        let home = tempfile::tempdir().expect("home");
        let (mut pooled_process, pooled_identity) = child_process();
        let (mut reopened_process, reopened_identity) = child_process();
        let driver = PooledFakeDriver::new([
            pooled_identity.pid,
            pooled_identity.pid,
            reopened_identity.pid,
        ]);
        let kernel = crate::test_support::open(
            Paths::new(home.path()),
            DaemonConfig::default(),
            DriverRegistry::new().with(Arc::new(driver)),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        let reach = Reach::new(
            Arc::clone(&kernel.deps.credentials),
            Arc::clone(&kernel.sessions),
        );
        let formerly_served = session(&kernel, home.path(), PermissionMode::FullAccess).await;
        kernel
            .sessions
            .park(formerly_served.id)
            .await
            .expect("release pooled process");
        assert_eq!(
            kernel.deps.credentials.process_authority(pooled_identity),
            Some((Vec::new(), PermissionMode::FullAccess))
        );

        let current = session(&kernel, home.path(), PermissionMode::FullAccess).await;
        assert_eq!(
            kernel.deps.credentials.process_authority(pooled_identity),
            Some((vec![current.id], PermissionMode::FullAccess))
        );
        kernel
            .sessions
            .resume(
                &RequestCtx::internal(),
                formerly_served.id,
                fleet_protocol::request::StopScope::Session,
            )
            .await
            .expect("reopen target under another live process");
        assert!(
            kernel
                .sessions
                .harness_identities(formerly_served.id)
                .identities
                .contains(&reopened_identity)
        );

        let auth = reach.session_authority(current.id).await;
        assert_eq!(auth.floor, Some(PermissionMode::FullAccess));
        assert_eq!(auth.tree, vec![current.id]);
        assert!(auth.own.contains(&reach.credentials, formerly_served.id));
        assert_eq!(
            reach
                .check_approval(&auth, formerly_served.id)
                .await
                .expect_err("historically served session remains the caller's own")
                .code,
            ErrorCode::Unauthorized
        );

        kernel.shutdown().await;
        pooled_process.kill().await.expect("kill pooled process");
        pooled_process.wait().await.expect("wait pooled process");
        reopened_process
            .kill()
            .await
            .expect("kill reopened process");
        reopened_process
            .wait()
            .await
            .expect("wait reopened process");
    }

    pub(crate) fn child_process() -> (tokio::process::Child, ProcessIdentity) {
        let child = Command::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .expect("process");
        let pid = child.id().expect("pid");
        let identity = ProcessIdentity {
            pid,
            start_time: process_start_time(pid).expect("process start time"),
        };
        (child, identity)
    }
}
