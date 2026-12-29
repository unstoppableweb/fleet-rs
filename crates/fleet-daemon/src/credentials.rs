//! Session credentials and the harness-process map (ARCHITECTURE §4,
//! "Callers").
//!
//! Each harness open is issued a [`SessionCredential`]: a random secret that
//! lives only in this registry and in the agent's environment
//! (`FLEET_SESSION_CREDENTIAL`). A client inside the session proves it in the
//! handshake (`Auth.session`), which **attributes** the connection to that
//! session. It is never authority: every same-uid process can read another's
//! environment, so the daemon also maps each harness process's pid to the
//! sessions it serves, and the peer's process tree decides what the caller may
//! do (`server::peer`).
//!
//! Both halves are owned by guards the session's admission holds
//! ([`CredentialGuard`], [`ProcessGuard`]): they are revoked when the harness
//! is gone (open failed, parked, stopped, failed, daemon shutdown), at the
//! same moment as the broker's tool-route bearer.
//!
//! A daemon started *inside* an agent session (an agent's test daemon in
//! another `FLEET_HOME`) inherits its creator's credential. It keeps it as
//! [`Credentials::inherited`]: a proof made with it is the agent that owns
//! this daemon. That holds only when the inherited `FLEET_SESSION_HOME`
//! names another data root; a daemon of the same home was restarted from an
//! agent, and the inherited credential is then just an unknown proof.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::model::PermissionMode;
use fleet_core::session_credential::{
    SESSION_SECRET_LEN, SessionCredential, same_dir, session_homes_from_env,
};
use fleet_proc::{StartTime, process_start_time};
use fleet_protocol::{Nonce, SessionProof};
use parking_lot::Mutex;
use tokio::time::{Instant, Sleep};

use crate::ctx::{Caller, Evidence, ProcessIdentity, SessionCaller};
use crate::error::{ServiceError, ServiceResult};

/// The sessions one harness process serves: one for Claude, several for a
/// Codex `app-server` or an ACP adapter process.
pub type Served = Vec<SessionId>;

/// A try-lock failed before the guarded callback ran. Drop all guards and re-probe.
#[derive(Debug)]
pub(crate) struct ToolBusy;

/// Allow short lock handoffs without spending the whole request or write deadline.
pub(crate) const TOOL_BUSY_BUDGET: Duration = Duration::from_millis(50);

/// Give the lock owner time to run before repeating the process probe.
const TOOL_BUSY_DELAY: Duration = Duration::from_millis(1);

/// One authorization attempt, including its original binding ceiling across retries.
/// Discard this state after `Err`; only a successful check can start another attempt.
#[derive(Default)]
pub(crate) struct ToolRetry {
    latest_binding: Option<u64>,
    wait: Option<(Instant, Pin<Box<Sleep>>)>,
}

impl ToolRetry {
    pub(crate) fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        refused: fn() -> ServiceError,
        check: impl FnOnce(&mut Self, &mut Context<'_>) -> Result<Option<T>, ToolBusy>,
    ) -> Poll<ServiceResult<T>> {
        if let Some((deadline, delay)) = &mut self.wait {
            ready!(delay.as_mut().poll(cx));
            if Instant::now() >= *deadline {
                return Poll::Ready(Err(ServiceError::unavailable("tool caller check is busy")));
            }
        }
        if let Ok(result) = check(self, cx) {
            *self = Self::default();
            return Poll::Ready(result.ok_or_else(refused));
        }
        let now = Instant::now();
        let (deadline, delay) = self.wait.get_or_insert_with(|| {
            let deadline = now + TOOL_BUSY_BUDGET;
            (deadline, Box::pin(tokio::time::sleep_until(deadline)))
        });
        delay.as_mut().reset((*deadline).min(now + TOOL_BUSY_DELAY));
        if delay.as_mut().poll(cx).is_ready() {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

/// Unlocked liveness evidence. A later binding cannot replace the one we sampled.
pub(crate) struct ProbedToolCaller<'a> {
    credentials: &'a Credentials,
    session: SessionId,
    root: ProcessIdentity,
    generation: u64,
    latest_binding: u64,
}

impl ProbedToolCaller<'_> {
    /// Recheck the credential and binding under the final lock, without waiting.
    pub(crate) fn try_with_authority<T>(
        &self,
        full_access: bool,
        use_authority: impl FnOnce() -> Option<T>,
    ) -> Result<Option<T>, ToolBusy> {
        let inner = self.credentials.inner.try_lock().ok_or(ToolBusy)?;
        let Some(bound) = inner.processes.get(&self.root) else {
            return Ok(None);
        };
        if full_access
            && (bound.len() != 1
                || inner
                    .served_ever
                    .get(&self.root)
                    .is_none_or(|ids| ids.len() != 1)
                || inner.floor(self.root) != Some(PermissionMode::FullAccess))
        {
            return Ok(None);
        }
        let issued = inner.issued.get(&self.session);
        if issued.is_none_or(|entry| entry.generation != self.generation)
            || !bound.iter().any(|&(session, binding)| {
                session == self.session && binding <= self.latest_binding
            })
        {
            return Ok(None);
        }
        Ok(use_authority())
    }
}

/// What a session proof turned out to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProofCheck {
    /// A live credential of this daemon.
    Valid(SessionId, u64),
    /// The credential this daemon inherited from the agent that started it
    /// (another home only; see the module docs).
    Inherited,
    /// Unknown, revoked or wrong: never authenticates, and never makes the
    /// caller the person.
    Unknown,
}

/// The registry. One per daemon, shared through `Deps`.
#[derive(Debug)]
pub struct Credentials {
    inner: Mutex<Inner>,
    inherited: Option<SessionCredential>,
    /// The `FLEET_SESSION_HOME` chain for this daemon's agents: its own root
    /// (absolute), then the chain it inherited.
    agent_homes: Vec<std::path::PathBuf>,
    /// Asks the OS whether a process identity is still the same process
    /// ([`os_liveness`]; a fake one in tests, to inject lookup failures).
    probe: fn(ProcessIdentity) -> Liveness,
    /// The authority generation, shared with `Inner`: see
    /// [`AUTHORITY_STEP`]. A guarded input reads it before its last checks
    /// and acts only on a settled snapshot ([`Credentials::authority_settled`]).
    generation: Arc<AuthorityClock>,
}

#[derive(Debug, Default)]
struct AuthorityClock {
    counter: Arc<AtomicU64>,
    fork_claim: Arc<Mutex<()>>,
}

impl AuthorityClock {
    fn advance(&self, step: u64) {
        let _claim = self.fork_claim.lock();
        self.counter
            .fetch_add(step, std::sync::atomic::Ordering::SeqCst);
    }
}

/// One step of the authority generation. The counter's high
/// bits count every lowering of an autonomy floor: a lowered process sticky
/// floor, a process observed gone (its authority falls to `plan`), a lowered
/// live session mode (under the row lock, as it is made). Its low 16 bits
/// count cold lowerings in progress: a session mode lowered in a store
/// write is marked from before the write until after it, and a snapshot
/// taken while one is in progress is never settled. So no guard can read a
/// row from before a lowering and still match a snapshot after it.
const AUTHORITY_STEP: u64 = 1 << 16;

/// The low bits of the authority generation: cold lowerings in progress.
const AUTHORITY_IN_PROGRESS: u64 = AUTHORITY_STEP - 1;

/// How many times a guarded check runs again because an autonomy floor was
/// lowered while it ran, before the input is refused.
pub(crate) const AUTHORITY_RECHECKS: u32 = 3;

/// The refusal of an input whose last checks never settled: floors kept
/// being lowered while they ran.
pub(crate) fn authority_unsettled() -> crate::error::ServiceError {
    crate::error::ServiceError::new(
        fleet_protocol::error::ErrorCode::Unauthorized,
        "Refused: the permissions of a Fleet session changed at the same moment, possibly of a \
         session that has nothing to do with this request. The request was not completed, and no \
         message was sent. Try again.",
    )
}

/// A cold lowering in progress (see [`AUTHORITY_STEP`]): marked when made,
/// and finished (with one more step) when dropped, after the store write.
#[derive(Debug)]
pub(crate) struct ColdLowering(Arc<AuthorityClock>);

impl Drop for ColdLowering {
    fn drop(&mut self) {
        // One step up and one lowering in progress less, in one change.
        self.0.advance(AUTHORITY_STEP - 1);
    }
}

/// What the OS says about a process identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Liveness {
    /// The pid runs, with this start time: the same process.
    Current,
    /// Proven gone: the process exited, or its PID names a later process.
    Gone,
    /// The lookup failed (the platform could not say). Nothing is concluded:
    /// its history is kept, and it is authorized as `plan` meanwhile.
    Unknown,
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static DURING_LIVENESS: Box<dyn Fn() -> Liveness>;
}

/// [`Liveness`] from the OS. A missing start time is `Gone` only when the OS
/// proves the pid absent (`ESRCH` on Unix, `process_exists == Some(false)` on
/// Windows); any other failure to read it is `Unknown`, never taken for an
/// exit.
pub(crate) fn os_liveness(identity: ProcessIdentity) -> Liveness {
    #[cfg(test)]
    if let Ok(answer) = DURING_LIVENESS.try_with(|check| check()) {
        return answer;
    }
    #[cfg(any(target_os = "macos", windows))]
    let observation = fleet_proc::process_start_time_and_exit(identity.pid);
    #[cfg(not(any(target_os = "macos", windows)))]
    let observation = process_start_time(identity.pid).map(|start| (start, false));
    match observation {
        Some((start, exited)) if start != identity.start_time || exited => Liveness::Gone,
        #[cfg(target_os = "linux")]
        Some(_) => match fleet_proc::process_is_zombie(identity.pid) {
            Some(true) => Liveness::Gone,
            Some(false) => Liveness::Current,
            None => Liveness::Unknown,
        },
        #[cfg(not(target_os = "linux"))]
        Some(_) => Liveness::Current,
        None => {
            #[cfg(unix)]
            {
                let Some(pid) = i32::try_from(identity.pid)
                    .ok()
                    .and_then(rustix::process::Pid::from_raw)
                else {
                    return Liveness::Unknown;
                };
                match rustix::process::test_kill_process(pid) {
                    Err(errno) if errno == rustix::io::Errno::SRCH => Liveness::Gone,
                    _ => Liveness::Unknown,
                }
            }
            #[cfg(windows)]
            {
                missing_start_liveness(fleet_proc::process_exists(identity.pid))
            }
            #[cfg(not(any(unix, windows)))]
            {
                Liveness::Unknown
            }
        }
    }
}

#[cfg(windows)]
const fn missing_start_liveness(exists: Option<bool>) -> Liveness {
    match exists {
        Some(false) => Liveness::Gone,
        Some(true) | None => Liveness::Unknown,
    }
}

/// The lowest authority and latest binding generation for one process identity.
#[derive(Debug)]
struct ProcessFloor {
    mode: PermissionMode,
    /// Started this history. After a prune, a new binding starts another one.
    first_binding: u64,
    last_binding: u64,
}

#[derive(Debug, Default)]
struct Inner {
    /// Live credentials, by session. The generation tells a guard from an
    /// older open apart from the current one.
    issued: HashMap<SessionId, Issued>,
    /// Harness process identity → the sessions it currently serves, each
    /// with the generation of the binding, so a guard from an earlier open
    /// cannot remove a later binding.
    processes: HashMap<ProcessIdentity, Vec<(SessionId, u64)>>,
    /// Both the sticky floor and `last_binding` survive unbinding until the
    /// process exits, even when `processes` has no active binding.
    process_floors: HashMap<ProcessIdentity, ProcessFloor>,
    /// Every distinct session each process identity has served. It shares the
    /// floor's lifetime so approvals remain tied to the process across reopens.
    served_ever: HashMap<ProcessIdentity, HashSet<SessionId>>,
    next_generation: u64,
    /// The authority generation (`Credentials::generation`), so a prune
    /// made under this lock advances it.
    authority: Arc<AuthorityClock>,
}

impl Inner {
    /// Forgets a process proven gone. Its authority fell (to `plan`, for a
    /// live guard that captured it), so the authority generation moves,
    /// under this lock.
    fn prune(&mut self, identity: ProcessIdentity) {
        self.processes.remove(&identity);
        let had_floor = self.process_floors.remove(&identity).is_some();
        self.served_ever.remove(&identity);
        if had_floor {
            self.authority.advance(AUTHORITY_STEP);
        }
    }

    fn last_binding(&self, identity: ProcessIdentity) -> Option<u64> {
        self.process_floors
            .get(&identity)
            .map(|floor| floor.last_binding)
    }

    fn floor(&self, identity: ProcessIdentity) -> Option<PermissionMode> {
        self.process_floors.get(&identity).map(|floor| floor.mode)
    }

    fn checked_floor(&self, identity: ProcessIdentity, status: Liveness) -> Option<PermissionMode> {
        let floor = self.floor(identity)?;
        match status {
            Liveness::Current => Some(floor),
            Liveness::Unknown => Some(PermissionMode::Plan),
            Liveness::Gone => None,
        }
    }
}

#[derive(Debug)]
struct Issued {
    secret: [u8; SESSION_SECRET_LEN],
    generation: u64,
}

impl Issued {
    /// Zeroes the secret where it lies. Called on the map's own slot before
    /// the entry leaves it: removing or replacing moves the value out and
    /// leaves the old bytes in the table's memory.
    fn wipe(&mut self) {
        self.secret.fill(0);
        std::hint::black_box(&mut self.secret);
    }
}

impl Drop for Issued {
    fn drop(&mut self) {
        self.wipe();
    }
}

impl Credentials {
    /// A registry with no inherited credential.
    #[must_use]
    pub fn new() -> Arc<Self> {
        let generation = Arc::<AuthorityClock>::default();
        Arc::new(Self {
            inner: Mutex::new(Inner {
                authority: Arc::clone(&generation),
                ..Inner::default()
            }),
            inherited: None,
            agent_homes: Vec::new(),
            probe: os_liveness,
            generation,
        })
    }

    /// A registry for the daemon of `home`, keeping the credential it
    /// inherited from its environment when that credential was issued for
    /// another data root (see the module docs).
    #[must_use]
    pub fn from_env(home: &Path) -> Arc<Self> {
        Self::with_inherited(
            SessionCredential::from_env(),
            &session_homes_from_env(),
            home,
        )
    }

    /// A registry for the daemon of `home` that started with `inherited` in
    /// its environment, under the daemons of `issuer_homes` (the inherited
    /// `FLEET_SESSION_HOME` chain). The credential is kept only when that
    /// chain is known and none of it is this daemon's own root.
    #[must_use]
    pub fn with_inherited(
        inherited: Option<SessionCredential>,
        issuer_homes: &[std::path::PathBuf],
        home: &Path,
    ) -> Arc<Self> {
        let own_root_above = issuer_homes.iter().any(|issuer| same_dir(issuer, home));
        let inherited = inherited.filter(|_| !issuer_homes.is_empty() && !own_root_above);
        if inherited.is_some() {
            tracing::info!("started inside an agent session of another fleet home");
        }
        let mut agent_homes =
            vec![std::path::absolute(home).unwrap_or_else(|_| home.to_path_buf())];
        for issuer in issuer_homes {
            if !agent_homes.iter().any(|known| same_dir(known, issuer)) {
                agent_homes.push(issuer.clone());
            }
        }
        let generation = Arc::<AuthorityClock>::default();
        Arc::new(Self {
            inner: Mutex::new(Inner {
                authority: Arc::clone(&generation),
                ..Inner::default()
            }),
            inherited,
            agent_homes,
            probe: os_liveness,
            generation,
        })
    }

    /// A registry whose process lookups go to `probe` (fault injection).
    #[cfg(test)]
    pub(crate) fn with_probe(probe: fn(ProcessIdentity) -> Liveness) -> Arc<Self> {
        let generation = Arc::<AuthorityClock>::default();
        Arc::new(Self {
            inner: Mutex::new(Inner {
                authority: Arc::clone(&generation),
                ..Inner::default()
            }),
            inherited: None,
            agent_homes: Vec::new(),
            probe,
            generation,
        })
    }

    /// The `FLEET_SESSION_HOME` chain this daemon gives its agents: its own
    /// root, then every root above it (empty for a registry built with
    /// [`Credentials::new`]).
    #[must_use]
    pub fn agent_homes(&self) -> &[std::path::PathBuf] {
        &self.agent_homes
    }

    /// Issues a fresh credential for one open of `session`, replacing any
    /// earlier one. Dropping the guard revokes it.
    #[must_use]
    pub fn issue(self: &Arc<Self>, session: SessionId) -> (SessionCredential, CredentialGuard) {
        self.sweep_exited();
        let credential = SessionCredential::generate(session);
        let mut inner = self.inner.lock();
        inner.next_generation += 1;
        let generation = inner.next_generation;
        if let Some(old) = inner.issued.get_mut(&session) {
            old.wipe();
        }
        let replaced = inner.issued.insert(
            session,
            Issued {
                secret: *credential.secret(),
                generation,
            },
        );
        drop(replaced);
        drop(inner);
        let guard = CredentialGuard {
            registry: Arc::downgrade(self),
            session,
            generation,
        };
        (credential, guard)
    }

    /// Records that harness process `(pid, start_time)` serves `session` at
    /// `floor`, until the guard is dropped. The process floor remains after
    /// unbinding and can only move downward.
    #[must_use]
    pub fn bind_process(
        self: &Arc<Self>,
        pid: u32,
        start_time: StartTime,
        session: SessionId,
        floor: PermissionMode,
    ) -> ProcessGuard {
        let identity = ProcessIdentity { pid, start_time };
        self.register_process(identity, session, floor)
    }

    /// Registers a binding without probing; exited history is reclaimed at
    /// credential issue and unbind.
    #[must_use]
    pub(crate) fn register_process(
        self: &Arc<Self>,
        identity: ProcessIdentity,
        session: SessionId,
        floor: PermissionMode,
    ) -> ProcessGuard {
        let mut inner = self.inner.lock();
        inner.next_generation += 1;
        let generation = inner.next_generation;
        inner
            .processes
            .entry(identity)
            .or_default()
            .push((session, generation));
        let sticky = inner
            .process_floors
            .entry(identity)
            .or_insert(ProcessFloor {
                mode: floor,
                first_binding: generation,
                last_binding: generation,
            });
        sticky.last_binding = generation;
        if floor.within(sticky.mode) && floor != sticky.mode {
            sticky.mode = floor;
            // A lower session joined the process: its floor fell (see
            // `lower_floor`).
            self.floor_lowered();
        }
        inner
            .served_ever
            .entry(identity)
            .or_default()
            .insert(session);
        ProcessGuard {
            registry: Arc::downgrade(self),
            identity,
            session,
            generation,
        }
    }

    /// The sessions harness process `pid` serves, if it is one.
    #[must_use]
    pub fn served_by(&self, pid: u32) -> Option<Served> {
        let identity = ProcessIdentity {
            pid,
            start_time: process_start_time(pid)?,
        };
        let inner = self.inner.lock();
        let bindings = inner.processes.get(&identity)?;
        let mut served: Served = Vec::with_capacity(bindings.len());
        for (session, _) in bindings {
            if !served.contains(session) {
                served.push(*session);
            }
        }
        Some(served)
    }

    /// Probes without the lock, then checks the binding generation again.
    /// Only a confirmed exit can remove a previously recorded generation.
    /// A session that joins the same running process says nothing new about it.
    fn probed_process(
        &self,
        identity: ProcessIdentity,
    ) -> (parking_lot::MutexGuard<'_, Inner>, Liveness) {
        let binding = self.inner.lock().last_binding(identity);
        let os = (self.probe)(identity);
        let mut inner = self.inner.lock();
        let now = inner.process_floors.get(&identity);
        let (status, reason) = match now.map(|floor| (floor.first_binding, floor.last_binding)) {
            None if binding.is_some() => (Liveness::Gone, "gone"),
            Some((first, _)) if os == Liveness::Current && Some(first) <= binding => (os, ""),
            Some((first, _)) if Some(first) > binding => (Liveness::Unknown, "reused"),
            Some((_, last)) if os == Liveness::Gone && Some(last) != binding => {
                (Liveness::Unknown, "changed")
            }
            _ => (os, "no answer"),
        };
        if status == Liveness::Gone {
            inner.prune(identity);
        } else if status == Liveness::Unknown && now.is_some() {
            tracing::warn!(target: "fleet::audit", reason, "could not check a process");
        }
        (inner, status)
    }

    pub(crate) fn serves_now(&self, process: ProcessIdentity, session: SessionId) -> bool {
        let (inner, status) = self.probed_process(process);
        let bindings = inner.processes.get(&process);
        status == Liveness::Current
            && bindings.is_some_and(|list| list.iter().any(|(id, _)| *id == session))
    }

    /// Atomically snapshots a process's active sessions and sticky floor.
    /// Returns `None` when the identity has no history or the OS proves it is
    /// gone. An unknown lookup keeps its history and returns a `plan` floor.
    #[must_use]
    pub fn process_authority(&self, identity: ProcessIdentity) -> Option<(Served, PermissionMode)> {
        let (inner, status) = self.probed_process(identity);
        let floor = inner.checked_floor(identity, status)?;
        let served = inner
            .processes
            .get(&identity)
            .map(|bindings| {
                let mut served = Served::with_capacity(bindings.len());
                for (session, _) in bindings {
                    if !served.contains(session) {
                        served.push(*session);
                    }
                }
                served
            })
            .unwrap_or_default();
        Some((served, floor))
    }

    /// The sticky floor recorded for a process, without asking the OS
    /// whether it is still current. For a session's own harness processes,
    /// which its admission keeps bound, and for cheap filters whose
    /// refusals come on top of a full check (the broker's backstop, under a
    /// lock that must not wait on the OS: an unknown liveness is not seen
    /// here, and the rider's queued guard holds it to `plan`); never for
    /// authorizing a caller.
    #[must_use]
    pub fn recorded_floor(&self, identity: ProcessIdentity) -> Option<PermissionMode> {
        self.inner.lock().floor(identity)
    }

    /// Returns the distinct sessions this process identity has served, while
    /// its history remains valid. An unknown OS lookup retains and returns
    /// the history; only a proven exit or pid reuse prunes it. (Approvals
    /// ask `served_or_unknown` instead, which copies nothing.)
    #[cfg(test)]
    #[must_use]
    pub(crate) fn served_ever(&self, identity: ProcessIdentity) -> Served {
        let (inner, _) = self.probed_process(identity);
        inner
            .served_ever
            .get(&identity)
            .map(|sessions| sessions.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Whether session `session` counts as one process `identity` has
    /// served, for approvals: it has served it, or the process is not
    /// confirmed current with a recorded history (fail closed: such a
    /// process is treated as its own approver, which is refused). One OS
    /// lookup, no history copied.
    /// Below full access the process may answer nothing, so every session counts.
    /// One lock for both: a session that just joined is in the floor, too.
    pub(crate) fn served_or_unknown(&self, identity: ProcessIdentity, session: SessionId) -> bool {
        let (inner, status) = self.probed_process(identity);
        status != Liveness::Current
            || inner.floor(identity) != Some(PermissionMode::FullAccess)
            || inner
                .served_ever
                .get(&identity)
                .is_none_or(|sessions| sessions.contains(&session))
    }

    /// Returns a process's sticky floor while its identity is current.
    #[must_use]
    pub fn sticky_floor(&self, identity: ProcessIdentity) -> Option<PermissionMode> {
        let (inner, status) = self.probed_process(identity);
        inner.checked_floor(identity, status)
    }

    /// Snapshots liveness and the sticky floor together, without a second OS
    /// probe that could mistake an exit between checks for unknown authority.
    /// A confirmed exit returns `(Gone, None)` because it removes the floor.
    pub(crate) fn queued_process_floor(
        &self,
        identity: ProcessIdentity,
    ) -> (Liveness, Option<PermissionMode>) {
        let (inner, status) = self.probed_process(identity);
        (status, inner.floor(identity))
    }

    /// Lowers a process's sticky floor. A floor can never be raised again for
    /// the same process identity. This synchronous map update avoids an OS
    /// lookup on each session transition; stale identities are pruned by the
    /// identity-validated query methods.
    pub fn lower_floor(&self, identity: ProcessIdentity, floor: PermissionMode) {
        let mut inner = self.inner.lock();
        let Some(sticky_floor) = inner.process_floors.get_mut(&identity) else {
            return;
        };
        if floor.within(sticky_floor.mode) && floor != sticky_floor.mode {
            sticky_floor.mode = floor;
            // Under the lock every floor reader takes: no reader sees the
            // lower floor before the generation moved.
            self.floor_lowered();
        }
    }

    /// The authority generation now (see [`AUTHORITY_STEP`]): a snapshot to
    /// check against with [`Credentials::authority_settled`].
    #[must_use]
    pub fn authority_generation(&self) -> u64 {
        self.generation
            .counter
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether no autonomy floor was lowered since snapshot `seen`, and none
    /// was being lowered then: a verdict reached after `seen` is current.
    #[must_use]
    pub fn authority_settled(&self, seen: u64) -> bool {
        seen & AUTHORITY_IN_PROGRESS == 0 && self.authority_generation() == seen
    }

    /// Runs `check` until its verdict is settled: no autonomy floor lowered
    /// while it ran ([`AUTHORITY_RECHECKS`] reruns at most, then refused).
    /// The caller acts on an `Ok` with no await in between; it holds the
    /// settled snapshot, for a later check at dispatch
    /// ([`Credentials::authority_epoch`]).
    pub(crate) async fn settled_check<F, Fut>(&self, check: F) -> crate::error::ServiceResult<u64>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = crate::error::ServiceResult<()>>,
    {
        self.settled_check_within(check, &mut 0).await
    }

    /// [`Credentials::settled_check`], drawing its reruns from `rechecks`, a
    /// budget the caller shares with its other reruns (a dispatch the
    /// adapter refused for a moved epoch), so that all of them together run
    /// at most [`AUTHORITY_RECHECKS`] times.
    pub(crate) async fn settled_check_within<F, Fut>(
        &self,
        check: F,
        rechecks: &mut u32,
    ) -> crate::error::ServiceResult<u64>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = crate::error::ServiceResult<()>>,
    {
        loop {
            let seen = self.authority_generation();
            check().await?;
            if self.authority_settled(seen) {
                return Ok(seen);
            }
            if *rechecks >= AUTHORITY_RECHECKS {
                return Err(authority_unsettled());
            }
            *rechecks += 1;
        }
    }

    /// Marks a cold lowering (a session mode lowered in a store write) in
    /// progress until the returned value is dropped, after the write (see
    /// [`AUTHORITY_STEP`]). Refused, with nothing changed, while
    /// [`AUTHORITY_IN_PROGRESS`] lowerings are already in progress: one more
    /// would carry into the generation bits.
    pub(crate) fn cold_lowering(&self) -> crate::error::ServiceResult<ColdLowering> {
        use std::sync::atomic::Ordering::SeqCst;
        let _claim = self.generation.fork_claim.lock();
        self.generation
            .counter
            .try_update(SeqCst, SeqCst, |value| {
                (value & AUTHORITY_IN_PROGRESS != AUTHORITY_IN_PROGRESS)
                    .then(|| value.wrapping_add(AUTHORITY_STEP + 1))
            })
            .map_err(|_| {
                crate::error::ServiceError::unavailable(
                    "too many autonomy changes are being stored at once; try again",
                )
            })?;
        Ok(ColdLowering(Arc::clone(&self.generation)))
    }

    /// The authority epoch at settled snapshot `seen`, for the harness
    /// adapter's check where it commits the input: it
    /// is current while the generation still equals `seen`, so any lowering
    /// since, finished or in progress, refuses the input.
    #[must_use]
    pub fn authority_epoch(&self, seen: u64) -> fleet_harness::AuthorityEpoch {
        debug_assert_eq!(seen & AUTHORITY_IN_PROGRESS, 0, "a settled snapshot");
        fleet_harness::AuthorityEpoch::at(Arc::clone(&self.generation.counter), seen)
    }

    pub(crate) fn fork_authority(&self, seen: u64) -> fleet_store::forks::ForkAuthority {
        let epoch = self.authority_epoch(seen);
        fleet_store::forks::ForkAuthority::new(Arc::clone(&self.generation.fork_claim), move || {
            epoch.is_current()
        })
    }

    /// Advances the authority generation: an autonomy floor was lowered.
    pub(crate) fn floor_lowered(&self) {
        self.generation.advance(AUTHORITY_STEP);
    }

    /// Checks a session proof over `nonce` in constant time per candidate.
    #[must_use]
    pub fn check(&self, proof: &SessionProof, nonce: &Nonce) -> ProofCheck {
        if let Some(inherited) = &self.inherited
            && inherited.session() == &proof.session
            && proof.proof.verify(inherited.secret(), nonce)
        {
            return ProofCheck::Inherited;
        }
        let issued = self
            .inner
            .lock()
            .issued
            .get(&proof.session)
            .map(|issued| (issued.secret, issued.generation));
        match issued {
            Some((secret, generation)) if proof.proof.verify(&secret, nonce) => {
                ProofCheck::Valid(proof.session, generation)
            }
            _ => ProofCheck::Unknown,
        }
    }

    /// Computes the server-side session proof when `session` is inherited or currently issued.
    #[must_use]
    pub fn prove_session(
        &self,
        session: SessionId,
        client_nonce: &Nonce,
        server_nonce: &Nonce,
        daemon_pid: u32,
    ) -> Option<fleet_protocol::Proof> {
        if let Some(inherited) = &self.inherited
            && *inherited.session() == session
        {
            return Some(fleet_protocol::server_session_proof(
                inherited.secret(),
                client_nonce,
                server_nonce,
                daemon_pid,
            ));
        }
        let inner = self.inner.lock();
        inner.issued.get(&session).map(|issued| {
            fleet_protocol::server_session_proof(
                &issued.secret,
                client_nonce,
                server_nonce,
                daemon_pid,
            )
        })
    }

    pub(crate) fn job_claim(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.generation.fork_claim.lock()
    }

    pub(crate) fn with_job_authority<T>(
        &self,
        session: SessionId,
        generation: u64,
        root: ProcessIdentity,
        tree_only: bool,
        epoch: u64,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        let (inner, status) = self.probed_process(root);
        let bound = inner.processes.get(&root)?;
        // Agent jobs stat the directory before these locks. Hold inner then the
        // epoch claim through one /usr/bin/env start, never through the job.
        let _claim = self.job_claim();
        (inner.issued.get(&session)?.generation == generation
            && inner.checked_floor(root, status) == Some(PermissionMode::FullAccess)
            && bound.iter().any(|(id, _)| *id == session)
            && (!tree_only || bound.iter().all(|(id, _)| *id == session))
            && self.authority_settled(epoch))
        .then(action)
    }

    /// Sample the process without locks on each attempt. Busy is not a refusal.
    pub(crate) fn with_tool_probe<T>(
        &self,
        retry: &mut ToolRetry,
        caller: &Caller,
        generation: u64,
        check: impl FnOnce(&ProbedToolCaller<'_>) -> Result<Option<T>, ToolBusy>,
    ) -> Result<Option<T>, ToolBusy> {
        let Caller::Session(SessionCaller {
            session: Some(session),
            harness: Some(root),
            evidence: Evidence::Both,
        }) = caller
        else {
            return Ok(None);
        };
        self.with_bound_probe(retry, session, root, generation, check)
    }

    /// Proves the target only. The caller must be verified first.
    pub(crate) fn with_bound_probe<T>(
        &self,
        retry: &mut ToolRetry,
        session: &SessionId,
        root: &ProcessIdentity,
        generation: u64,
        check: impl FnOnce(&ProbedToolCaller<'_>) -> Result<Option<T>, ToolBusy>,
    ) -> Result<Option<T>, ToolBusy> {
        let latest_binding = {
            let inner = self.inner.try_lock().ok_or(ToolBusy)?;
            if inner
                .issued
                .get(session)
                .is_none_or(|entry| entry.generation != generation)
            {
                return Ok(None);
            }
            let Some(bound) = inner.processes.get(root) else {
                return Ok(None);
            };
            let Some((_, binding)) = bound.iter().rfind(|(id, binding)| {
                id == session
                    && retry
                        .latest_binding
                        .is_none_or(|ceiling| *binding <= ceiling)
            }) else {
                return Ok(None);
            };
            *retry.latest_binding.get_or_insert(*binding)
        };
        if (self.probe)(*root) != Liveness::Current {
            return Ok(None);
        }
        let probed = ProbedToolCaller {
            credentials: self,
            session: *session,
            root: *root,
            generation,
            latest_binding,
        };
        check(&probed)
    }

    fn revoke(&self, session: &SessionId, generation: u64) {
        let mut inner = self.inner.lock();
        if let Some(issued) = inner.issued.get_mut(session)
            && issued.generation == generation
        {
            issued.wipe();
            drop(inner.issued.remove(session));
        }
    }

    #[cfg(test)]
    pub(crate) fn try_revoke_for_test(&self, session: SessionId) -> Option<()> {
        let mut inner = self.inner.try_lock()?;
        let Some(issued) = inner.issued.get_mut(&session) else {
            panic!("missing credential");
        };
        issued.wipe();
        drop(inner.issued.remove(&session));
        Some(())
    }

    fn unbind(&self, identity: ProcessIdentity, session: &SessionId, generation: u64) -> bool {
        let mut inner = self.inner.lock();
        if let Some(bindings) = inner.processes.get_mut(&identity) {
            bindings.retain(|binding| *binding != (*session, generation));
            if bindings.is_empty() {
                inner.processes.remove(&identity);
                return true;
            }
        }
        false
    }

    /// Forgets the floor history of processes that serve no session and no
    /// longer run (their pid is gone or names a later process), so history
    /// does not pile up as harness processes come and go. A live process with
    /// no sessions (an idle pooled one) keeps its floor. The OS is asked with
    /// the lock released. Remove an entry only if it is still unbound and
    /// has not been rebound since the snapshot.
    pub(crate) fn sweep_exited(&self) {
        let mut candidates: Vec<_> = {
            let inner = self.inner.lock();
            inner
                .process_floors
                .iter()
                .filter(|(identity, _)| !inner.processes.contains_key(identity))
                .map(|(&identity, floor)| (identity, floor.last_binding))
                .collect()
        };
        candidates.retain(|&(identity, _)| (self.probe)(identity) == Liveness::Gone);
        if candidates.is_empty() {
            return;
        }
        let mut inner = self.inner.lock();
        for (identity, binding) in candidates {
            if inner.last_binding(identity) == Some(binding)
                && !inner.processes.contains_key(&identity)
            {
                inner.prune(identity);
            }
        }
    }

    /// How many process identities have floor history (tests and metrics).
    #[must_use]
    pub fn process_history_len(&self) -> usize {
        self.inner.lock().process_floors.len()
    }
}

/// Revokes a credential when dropped (held by the session's admission).
#[derive(Debug)]
pub struct CredentialGuard {
    registry: Weak<Credentials>,
    session: SessionId,
    pub(crate) generation: u64,
}

impl Drop for CredentialGuard {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            registry.revoke(&self.session, self.generation);
        }
    }
}

/// Removes a session from its harness process's entry when dropped.
#[derive(Debug)]
pub struct ProcessGuard {
    registry: Weak<Credentials>,
    identity: ProcessIdentity,
    session: SessionId,
    generation: u64,
}

impl ProcessGuard {
    pub(crate) fn unregister(&mut self) -> Option<Arc<Credentials>> {
        let registry = std::mem::take(&mut self.registry).upgrade()?;
        registry
            .unbind(self.identity, &self.session, self.generation)
            .then_some(registry)
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        if let Some(registry) = self.unregister() {
            registry.sweep_exited();
        }
    }
}

#[cfg(test)]
mod tests {
    //! The credential registry is a security boundary: who a proof makes the
    //! caller, and for how long.

    use std::path::Path;
    use std::process::Command;

    use fleet_core::SessionId;
    use fleet_core::model::PermissionMode;
    use fleet_core::session_credential::SessionCredential;
    use fleet_proc::process_start_time;
    use fleet_protocol::{Nonce, Proof, SessionProof};

    use super::{Credentials, Liveness, ProofCheck};
    use crate::ctx::ProcessIdentity;

    fn current_process() -> ProcessIdentity {
        let pid = std::process::id();
        ProcessIdentity {
            pid,
            start_time: process_start_time(pid).expect("the current process has a start time"),
        }
    }

    fn during_probe<T: Send>(
        answer: Liveness,
        query: impl FnOnce() -> T + Send,
        update: impl FnOnce(),
    ) -> T {
        use std::sync::mpsc::sync_channel;
        use std::time::Duration;

        let (started, ready) = sync_channel(1);
        let (resume, wait) = sync_channel(1);
        let timeout = Duration::from_secs(10);
        std::thread::scope(move |scope| {
            let reader = scope.spawn(move || {
                let probe = move || {
                    started.send(()).unwrap();
                    wait.recv_timeout(timeout).unwrap();
                    answer
                };
                super::DURING_LIVENESS.sync_scope(Box::new(probe), query)
            });
            ready.recv_timeout(timeout).unwrap();
            update();
            resume.send(()).unwrap();
            reader.join().unwrap()
        })
    }

    #[test]
    fn process_probes_read_the_latest_floor_without_blocking_lowering() {
        use PermissionMode::{FullAccess, Plan};

        let identity = current_process();
        let session = SessionId::new();
        let registry = Credentials::new();
        let _guard = registry.bind_process(identity.pid, identity.start_time, session, FullAccess);
        let query = || registry.process_authority(identity);
        let expected = Some((vec![session], Plan));
        assert_eq!(during_probe(Liveness::Unknown, query, || {}), expected);
        assert_eq!(registry.recorded_floor(identity), Some(FullAccess));
        let lower = || {
            assert!(registry.inner.try_lock().is_some());
            registry.lower_floor(identity, Plan);
        };
        assert_eq!(during_probe(Liveness::Current, query, lower), expected);
        assert_eq!(during_probe(Liveness::Gone, query, || {}), None);
        assert_eq!(registry.recorded_floor(identity), None);
    }

    #[test]
    fn queued_process_probes_recheck_the_floor_and_liveness() {
        use PermissionMode::{FullAccess, Plan};

        let identity = current_process();
        let registry = Credentials::new();
        let _guard = registry.bind_process(
            identity.pid,
            identity.start_time,
            SessionId::new(),
            FullAccess,
        );
        let query = || registry.queued_process_floor(identity);
        assert_eq!(
            during_probe(Liveness::Unknown, query, || {}).0,
            Liveness::Unknown
        );
        assert_eq!(registry.recorded_floor(identity), Some(FullAccess));
        let lower = || {
            assert!(registry.inner.try_lock().is_some());
            registry.lower_floor(identity, Plan);
        };
        assert_eq!(
            during_probe(Liveness::Current, query, lower),
            (Liveness::Current, Some(Plan))
        );
        assert_eq!(
            during_probe(Liveness::Gone, query, || {}),
            (Liveness::Gone, None)
        );
        assert_eq!(registry.recorded_floor(identity), None);
    }

    #[test]
    fn process_probes_cannot_prune_a_rebound_identity() {
        let registry = Credentials::new();
        let identity = current_process();
        let bind = || {
            registry.bind_process(
                identity.pid,
                identity.start_time,
                SessionId::new(),
                PermissionMode::Ask,
            )
        };
        drop(bind());
        let rebind = || {
            assert!(registry.inner.try_lock().is_some());
            drop(bind());
        };
        during_probe(Liveness::Gone, || registry.sweep_exited(), rebind);
        assert_eq!(registry.recorded_floor(identity), Some(PermissionMode::Ask));
        let result = during_probe(
            Liveness::Gone,
            || registry.queued_process_floor(identity),
            rebind,
        );
        assert_eq!(result.0, Liveness::Unknown);
        assert_eq!(registry.recorded_floor(identity), Some(PermissionMode::Ask));
    }

    #[test]
    fn only_a_restarted_history_makes_a_running_process_unknown() {
        use Liveness::{Current, Gone};
        use PermissionMode::{Ask, FullAccess, Plan};

        let identity = current_process();
        let registry = Credentials::new();
        let bind = |mode| registry.register_process(identity, SessionId::new(), mode);
        let floor = || registry.process_authority(identity).map(|(_, floor)| floor);
        let parent = bind(FullAccess);
        for joins in [FullAccess, Ask] {
            let seen = during_probe(Current, floor, || drop(bind(joins)));
            assert_eq!(seen, Some(joins));
        }
        drop(parent);

        // The process ends and its ID is bound again: the Ask floor is lost.
        let reuse = || {
            super::DURING_LIVENESS.sync_scope(Box::new(|| Gone), || registry.sweep_exited());
            drop(bind(FullAccess));
        };
        for os in [Current, Gone] {
            assert_eq!(during_probe(os, floor, reuse), Some(Plan));
        }
    }

    #[test]
    fn process_probes_respect_a_concurrent_confirmed_exit() {
        use Liveness::{Current, Gone, Unknown};

        let registry = Credentials::new();
        let identity = current_process();
        let sweep = || {
            super::DURING_LIVENESS.sync_scope(Box::new(|| Gone), || registry.sweep_exited());
            assert_eq!(registry.recorded_floor(identity), None);
        };
        let results = [Current, Unknown, Gone].map(|answer| {
            drop(registry.register_process(identity, SessionId::new(), PermissionMode::Ask));
            assert_eq!(registry.recorded_floor(identity), Some(PermissionMode::Ask));
            during_probe(answer, || registry.queued_process_floor(identity), sweep)
        });
        assert_eq!(results, [(Gone, None); 3]);
    }

    fn proof(credential: &SessionCredential, nonce: &Nonce) -> SessionProof {
        SessionProof {
            session: *credential.session(),
            proof: Proof::compute(credential.secret(), nonce),
        }
    }

    #[test]
    fn an_issued_credential_is_valid_until_its_guard_drops() {
        let registry = Credentials::new();
        let session = SessionId::new();
        let nonce = Nonce::random();
        let (credential, guard) = registry.issue(session);
        assert_eq!(
            registry.check(&proof(&credential, &nonce), &nonce),
            ProofCheck::Valid(session, guard.generation)
        );
        // A reopen issues a new credential; the old open's guard must not
        // revoke it.
        let (again, newer) = registry.issue(session);
        drop(guard);
        assert_eq!(
            registry.check(&proof(&again, &nonce), &nonce),
            ProofCheck::Valid(session, newer.generation)
        );
        assert_eq!(
            registry.check(&proof(&credential, &nonce), &nonce),
            ProofCheck::Unknown
        );
        drop(newer);
        assert_eq!(
            registry.check(&proof(&again, &nonce), &nonce),
            ProofCheck::Unknown
        );
    }

    #[test]
    fn a_reopen_on_the_same_process_keeps_its_binding() {
        let registry = Credentials::new();
        let identity = current_process();
        let session = SessionId::new();
        let first = registry.bind_process(
            identity.pid,
            identity.start_time,
            session,
            PermissionMode::Ask,
        );
        let second = registry.bind_process(
            identity.pid,
            identity.start_time,
            session,
            PermissionMode::Ask,
        );
        drop(first);
        assert_eq!(registry.served_by(identity.pid), Some(vec![session]));
        drop(second);
        assert_eq!(registry.served_by(identity.pid), None);
    }

    #[test]
    fn process_floor_keeps_the_lowest_bound_floor_after_all_sessions_leave() {
        let registry = Credentials::new();
        let identity = current_process();
        let full_access = registry.bind_process(
            identity.pid,
            identity.start_time,
            SessionId::new(),
            PermissionMode::FullAccess,
        );
        let ask = registry.bind_process(
            identity.pid,
            identity.start_time,
            SessionId::new(),
            PermissionMode::Ask,
        );
        drop(full_access);
        drop(ask);
        assert_eq!(registry.sticky_floor(identity), Some(PermissionMode::Ask));
        assert_eq!(
            registry.process_authority(identity),
            Some((Vec::new(), PermissionMode::Ask))
        );

        let rebound_session = SessionId::new();
        let rebound = registry.bind_process(
            identity.pid,
            identity.start_time,
            rebound_session,
            PermissionMode::FullAccess,
        );
        assert_eq!(registry.sticky_floor(identity), Some(PermissionMode::Ask));
        assert_eq!(
            registry.process_authority(identity),
            Some((vec![rebound_session], PermissionMode::Ask))
        );
        drop(rebound);
    }

    #[test]
    fn served_history_survives_last_unbind_and_rebind() {
        let registry = Credentials::new();
        let identity = current_process();
        let first = SessionId::new();
        let binding = registry.bind_process(
            identity.pid,
            identity.start_time,
            first,
            PermissionMode::FullAccess,
        );

        assert_eq!(registry.served_ever(identity), vec![first]);
        drop(binding);

        assert_eq!(
            registry.process_authority(identity),
            Some((Vec::new(), PermissionMode::FullAccess))
        );
        assert_eq!(registry.served_ever(identity), vec![first]);

        let second = SessionId::new();
        let rebound = registry.bind_process(
            identity.pid,
            identity.start_time,
            second,
            PermissionMode::FullAccess,
        );
        let history = registry.served_ever(identity);
        assert_eq!(history.len(), 2);
        assert!(history.contains(&first));
        assert!(history.contains(&second));
        drop(rebound);
    }

    #[test]
    fn process_floor_can_be_lowered_but_never_raised() {
        let registry = Credentials::new();
        let identity = current_process();
        let _binding = registry.bind_process(
            identity.pid,
            identity.start_time,
            SessionId::new(),
            PermissionMode::FullAccess,
        );
        registry.lower_floor(identity, PermissionMode::Ask);
        registry.lower_floor(identity, PermissionMode::FullAccess);
        assert_eq!(registry.sticky_floor(identity), Some(PermissionMode::Ask));
    }

    #[test]
    fn a_mismatched_start_time_is_unknown_without_pruning_the_valid_identity() {
        let registry = Credentials::new();
        let identity = current_process();
        let session = SessionId::new();
        let _binding = registry.bind_process(
            identity.pid,
            identity.start_time,
            session,
            PermissionMode::FullAccess,
        );
        let wrong = ProcessIdentity {
            start_time: identity.start_time.wrapping_add(1),
            ..identity
        };
        let stale = registry.bind_process(
            wrong.pid,
            wrong.start_time,
            SessionId::new(),
            PermissionMode::Plan,
        );
        assert_eq!(registry.served_by(identity.pid), Some(vec![session]));
        assert_eq!(registry.process_authority(wrong), None);
        assert_eq!(registry.sticky_floor(wrong), None);
        assert_eq!(
            registry.process_authority(identity),
            Some((vec![session], PermissionMode::FullAccess))
        );
        drop(stale);
    }

    #[test]
    fn querying_an_exited_process_prunes_its_history() {
        let registry = Credentials::new();
        let mut child = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn child process");
        let pid = child.id();
        let identity = ProcessIdentity {
            pid,
            start_time: process_start_time(pid).expect("child start time"),
        };
        let binding = registry.bind_process(
            identity.pid,
            identity.start_time,
            SessionId::new(),
            PermissionMode::Ask,
        );
        drop(binding);

        child.kill().expect("kill child process");
        child.wait().expect("wait for child process");

        assert_eq!(registry.process_authority(identity), None);
        let inner = registry.inner.lock();
        assert!(!inner.processes.contains_key(&identity));
        assert!(!inner.process_floors.contains_key(&identity));
    }

    #[test]
    fn exited_processes_history_is_reclaimed_without_being_queried() {
        let registry = Credentials::new();
        let spawn = || {
            let child = Command::new("sleep")
                .arg("30")
                .spawn()
                .expect("spawn child process");
            let pid = child.id();
            let identity = ProcessIdentity {
                pid,
                start_time: process_start_time(pid).expect("child start time"),
            };
            (child, identity)
        };
        let bind = |identity: ProcessIdentity| {
            registry.bind_process(
                identity.pid,
                identity.start_time,
                SessionId::new(),
                PermissionMode::Ask,
            )
        };
        // Exits while still bound: its last unbind reclaims it.
        let (mut first, first_id) = spawn();
        let binding = bind(first_id);
        first.kill().expect("kill child");
        first.wait().expect("wait child");
        drop(binding);
        let (mut second, second_id) = spawn();
        drop(bind(second_id));
        let _opening = registry.issue(SessionId::new());
        let launch = registry.authority_generation();
        second.kill().expect("kill child");
        second.wait().expect("wait child");
        let idle_id = current_process();
        let idle_binding = bind(idle_id);
        assert!(registry.authority_settled(launch));
        let _next = registry.issue(SessionId::new());
        assert!(!registry.authority_settled(launch));
        assert_eq!(registry.process_history_len(), 1);
        drop(idle_binding);
        assert_eq!(registry.process_history_len(), 1, "only the idle live one");
        assert_eq!(registry.sticky_floor(idle_id), Some(PermissionMode::Ask));
    }

    #[test]
    fn shared_job_serializes_the_epoch_through_commit() {
        let registry = Credentials::new();
        let root = current_process();
        let session = SessionId::new();
        let (_, open) = registry.issue(session);
        let bind = |owner| {
            registry.bind_process(root.pid, root.start_time, owner, PermissionMode::FullAccess)
        };
        let _owner = bind(session);
        let _peer = bind(SessionId::new());
        let epoch = registry.authority_generation();
        let commit = || {
            registry.with_job_authority(session, open.generation, root, false, epoch, || {
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| registry.generation.fork_claim.try_lock().is_none())
                        .join()
                        .unwrap()
                })
            })
        };
        assert_eq!(commit(), Some(true));
        registry.floor_lowered();
        assert_eq!(commit(), None);
    }

    /// What the fake probe answers, for the one test that drives it.
    /// A snapshot settles only when no lowering happened since it was taken
    /// and none was in progress then: a cold lowering is in progress from
    /// its start until its end.
    #[test]
    fn a_cold_lowering_in_progress_settles_no_snapshot() {
        let registry = Credentials::new();
        let before = registry.authority_generation();
        assert!(registry.authority_settled(before));
        let lowering = registry.cold_lowering().unwrap();
        let during = registry.authority_generation();
        assert!(
            !registry.authority_settled(before),
            "started after `before`"
        );
        assert!(
            !registry.authority_settled(during),
            "in progress at `during`"
        );
        drop(lowering);
        assert!(!registry.authority_settled(during), "ended after `during`");
        let after = registry.authority_generation();
        assert!(registry.authority_settled(after));
        registry.floor_lowered();
        assert!(!registry.authority_settled(after));
    }

    /// The in-progress count stops at its largest value: one more cold
    /// lowering is refused, with nothing changed, rather than carry into
    /// the generation; one that ends makes room again.
    #[test]
    fn cold_lowerings_in_progress_stop_at_the_count_limit() {
        let registry = Credentials::new();
        let mut held: Vec<super::ColdLowering> = (0..super::AUTHORITY_IN_PROGRESS)
            .map(|_| registry.cold_lowering().expect("room for one more"))
            .collect();
        let full = registry.authority_generation();
        assert_eq!(
            full & super::AUTHORITY_IN_PROGRESS,
            super::AUTHORITY_IN_PROGRESS
        );
        assert!(registry.cold_lowering().is_err(), "the count is full");
        assert_eq!(
            registry.authority_generation(),
            full,
            "a refusal changes nothing"
        );
        held.pop();
        let room = registry.cold_lowering().expect("room again");
        drop(room);
        drop(held);
        let after = registry.authority_generation();
        assert_eq!(after & super::AUTHORITY_IN_PROGRESS, 0, "all ended");
        assert!(registry.authority_settled(after));
    }

    static FAKE_LIVENESS: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

    fn fake_probe(_: ProcessIdentity) -> Liveness {
        match FAKE_LIVENESS.load(std::sync::atomic::Ordering::SeqCst) {
            0 => Liveness::Current,
            1 => Liveness::Unknown,
            _ => Liveness::Gone,
        }
    }

    #[test]
    fn unknown_lookups_keep_floor_and_served_history_until_proven_exit() {
        use std::sync::atomic::Ordering::SeqCst;
        let registry = Credentials::with_probe(fake_probe);
        // A real child, so that no code ever sees a made-up pid; the probe
        // decides its liveness.
        let mut child = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn child process");
        let identity = ProcessIdentity {
            pid: child.id(),
            start_time: process_start_time(child.id()).expect("child start time"),
        };
        let first = SessionId::new();
        FAKE_LIVENESS.store(0, SeqCst);
        let binding = registry.bind_process(
            identity.pid,
            identity.start_time,
            first,
            PermissionMode::Ask,
        );
        assert_eq!(
            registry.process_authority(identity),
            Some((vec![first], PermissionMode::Ask))
        );
        assert_eq!(registry.served_ever(identity), vec![first]);

        // The lookup fails: authorized as `plan` (what delivery folds in
        // through `sticky_floor`), its tree kept, and nothing reclaimed, not
        // by a query and not by the sweep its last unbind runs.
        FAKE_LIVENESS.store(1, SeqCst);
        assert_eq!(
            registry.process_authority(identity),
            Some((vec![first], PermissionMode::Plan))
        );
        assert_eq!(registry.sticky_floor(identity), Some(PermissionMode::Plan));
        assert_eq!(registry.served_ever(identity), vec![first]);
        // An unknown process cannot say "not mine" for approvals: every
        // session counts as its own (fail closed).
        assert!(registry.served_or_unknown(identity, SessionId::new()));
        drop(binding);
        assert_eq!(registry.process_history_len(), 1);
        assert_eq!(registry.served_ever(identity), vec![first]);
        // A rebind while it is unknown cannot raise the recorded floor.
        let second = SessionId::new();
        let rebound = registry.bind_process(
            identity.pid,
            identity.start_time,
            second,
            PermissionMode::FullAccess,
        );
        assert_eq!(registry.sticky_floor(identity), Some(PermissionMode::Plan));

        // The lookup recovers: the floor is the one recorded, never raised.
        FAKE_LIVENESS.store(0, SeqCst);
        assert_eq!(
            registry.process_authority(identity),
            Some((vec![second], PermissionMode::Ask))
        );
        let history = registry.served_ever(identity);
        assert_eq!(history.len(), 2);
        assert!(history.contains(&first));
        assert!(history.contains(&second));
        // Approvals ask the history without copying it.
        let stranger = SessionId::new();
        assert!(registry.served_or_unknown(identity, first));
        assert!(registry.served_or_unknown(identity, stranger), "at ask");

        // Only a proven exit reclaims it, and that moves the authority
        // generation: a live guard that captured it now reads `plan`.
        let before = registry.authority_generation();
        FAKE_LIVENESS.store(2, SeqCst);
        // A process that cannot be confirmed any more counts every session as
        // its own for approvals: fail closed (an own approval is refused).
        assert!(registry.served_or_unknown(identity, stranger));
        assert!(
            !registry.authority_settled(before),
            "the prune moved the generation"
        );
        assert_eq!(registry.process_authority(identity), None);
        assert_eq!(registry.served_ever(identity), Vec::<SessionId>::new());
        drop(rebound);
        assert_eq!(registry.process_history_len(), 0);
        assert!(!registry.inner.lock().served_ever.contains_key(&identity));
        FAKE_LIVENESS.store(0, SeqCst);
        child.kill().expect("kill child process");
        child.wait().expect("wait for child process");
    }

    #[test]
    fn run_tool_requires_current_process_liveness() {
        use Change::{DropNewer, DropOlder, Keep, Replace};

        use crate::ctx::{Caller, Evidence, SessionCaller};

        enum Change {
            Keep,
            Replace,
            DropOlder,
            DropNewer,
        }

        let session = SessionId::new();
        let identity = current_process();
        let caller = Caller::Session(SessionCaller {
            evidence: Evidence::Both,
            session: Some(session),
            harness: Some(identity),
        });
        let authorize = |probe, change| {
            let registry = Credentials::with_probe(probe);
            let (_, guard) = registry.issue(session);
            let bind = || {
                registry.bind_process(
                    identity.pid,
                    identity.start_time,
                    session,
                    PermissionMode::Ask,
                )
            };
            let mut binding = Some(bind());
            let mut newer = matches!(change, DropOlder | DropNewer).then(bind);
            let mut called = false;
            let check = |probed: &super::ProbedToolCaller<'_>| {
                match change {
                    Keep => {}
                    Replace => {
                        drop(binding.take());
                        binding = Some(bind());
                    }
                    DropOlder => drop(binding.take()),
                    DropNewer => drop(newer.take()),
                }
                probed.try_with_authority(false, || {
                    assert!(registry.inner.try_lock().is_none());
                    called = true;
                    Some(())
                })
            };
            let result = registry
                .with_tool_probe(
                    &mut super::ToolRetry::default(),
                    &caller,
                    guard.generation,
                    check,
                )
                .unwrap();
            assert_eq!(called, result.is_some());
            result
        };
        assert_eq!(authorize(|_| Liveness::Current, Keep), Some(()));
        assert_eq!(authorize(|_| Liveness::Current, Replace), None);
        assert_eq!(authorize(|_| Liveness::Current, DropOlder), Some(()));
        assert_eq!(authorize(|_| Liveness::Current, DropNewer), Some(()));
        assert_eq!(authorize(|_| Liveness::Unknown, Keep), None);
        assert_eq!(authorize(|_| Liveness::Gone, Keep), None);
    }

    #[test]
    fn an_inherited_credential_is_the_person_only_for_another_home() {
        let nonce = Nonce::random();
        let inherited = SessionCredential::generate(SessionId::new());
        let mine = std::path::absolute(Path::new("/fleet/test/home")).unwrap();
        let other = std::path::absolute(Path::new("/fleet/test/other-home")).unwrap();
        let check = |registry: &Credentials| registry.check(&proof(&inherited, &nonce), &nonce);
        // A test daemon an agent started for another root: its creator is its
        // person, and its own agents learn the whole chain above them.
        let registry = Credentials::with_inherited(
            Some(inherited.clone()),
            std::slice::from_ref(&other),
            &mine,
        );
        assert_eq!(check(&registry), ProofCheck::Inherited);
        assert_eq!(registry.agent_homes(), &[mine.clone(), other.clone()]);
        // The same root, restarted from inside one of its own agents: not the
        // person, just an unknown proof.
        let registry = Credentials::with_inherited(
            Some(inherited.clone()),
            std::slice::from_ref(&mine),
            &mine,
        );
        assert_eq!(check(&registry), ProofCheck::Unknown);
        // The person's daemon started by an agent of a test daemon nested
        // under it (the chain names the person's root further up): never the
        // person either.
        let chain = [other.clone(), mine.clone()];
        let registry = Credentials::with_inherited(Some(inherited.clone()), &chain, &mine);
        assert_eq!(check(&registry), ProofCheck::Unknown);
        // No issuer chain recorded: never trusted.
        let registry = Credentials::with_inherited(Some(inherited.clone()), &[], &mine);
        assert_eq!(check(&registry), ProofCheck::Unknown);
        // A credential this daemon neither issued nor inherited.
        let stranger = SessionCredential::generate(SessionId::new());
        let registry = Credentials::with_inherited(Some(inherited.clone()), &[other], &mine);
        assert_eq!(
            registry.check(&proof(&stranger, &nonce), &nonce),
            ProofCheck::Unknown
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_liveness_recognizes_exited_process_and_fails_closed() {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};

        assert_eq!(super::missing_start_liveness(Some(false)), Liveness::Gone);
        assert_eq!(super::missing_start_liveness(Some(true)), Liveness::Unknown);
        assert_eq!(super::missing_start_liveness(None), Liveness::Unknown);

        let mut child = Command::new("git")
            .args(["hash-object", "--stdin"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000)
            .spawn()
            .expect("spawn child");
        let pid = child.id();
        let start_time = fleet_proc::process_start_time(pid).expect("child start time");
        let identity = ProcessIdentity { pid, start_time };
        let registry = Credentials::new();
        let _binding =
            registry.bind_process(pid, start_time, SessionId::new(), PermissionMode::Ask);
        assert_eq!(super::os_liveness(identity), Liveness::Current);
        drop(child.stdin.take());
        let _ = child.wait().expect("wait child");
        drop(child);
        assert_eq!(super::os_liveness(identity), Liveness::Gone);
        assert_eq!(registry.process_authority(identity), None);
    }
}
