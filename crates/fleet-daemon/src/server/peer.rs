//! Where a socket peer runs: inside the daemon, among the processes fleetd
//! spawned, outside them, or unknown (ARCHITECTURE §4, "Callers").
//!
//! This is the half that decides authority. A session credential only names
//! a session (`crate::credentials`); what a caller may do follows from here.
//!
//! fleetd leads its own Unix session (`fleetd` calls `setsid()` at start), and
//! every process it spawns, with everything those start, stays in that session
//! unless it calls `setsid()` itself: reparenting to init (an orphan) or
//! `setpgid()` does not leave it. So a peer is an agent when fleetd is its
//! ancestor, or when it is in fleetd's session.
//!
//! The classification runs once per connection, before the handshake. Each
//! hop takes up to four small syscalls or reads (`sysctl` / `/proc`;
//! reads only, never a signal, not even a signal-0 probe), each a few
//! microseconds, so it runs inline on the connection task.
//! Every lookup works for any user's process: the person's terminal chain
//! passes through root-owned `login` on macOS.

use fleet_proc::process_start_time;
#[cfg(unix)]
use fleet_proc::session_id;

use crate::ctx::ProcessIdentity;

#[cfg(all(test, unix))]
tokio::task_local! {
    pub(super) static OBSERVED: Observation;
}

#[cfg(all(test, unix))]
#[derive(Default)]
pub(super) struct Observation {
    pub(super) change: std::cell::Cell<Option<Change>>,
    reached: std::cell::Cell<bool>,
}

#[cfg(all(test, unix))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Change {
    PeerGone,
    Reparented,
    Reused,
    Unreadable,
}

#[cfg(all(test, unix))]
const INTERMEDIATE: u32 = u32::MAX - 2;

/// Most parent links followed before giving up (and calling the peer
/// [`PeerClass::Uncertain`]). Real process trees are a dozen deep at most.
const MAX_WALK: usize = 64;

/// Where the peer runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerClass {
    /// The daemon's own process (tests, and the in-process HTTP MCP bridge).
    InProcess,
    /// Among the processes fleetd spawned. `root` is fleetd's direct child on
    /// the peer's parent chain (the harness process), when the chain still
    /// reaches fleetd; `None` for an orphan known only by its Unix session.
    Agent { root: Option<ProcessIdentity> },
    /// The Unix walk reached fleetd, but the first hop did not match the
    /// peer or the reverse check failed, even if the daemon session is unknown.
    #[cfg(unix)]
    FailedDescendant,
    /// In the Unix session the daemon only shares (it did not `setsid()`:
    /// started by an agent, or as a shell job), and not its descendant: the
    /// agent that started it or the person's shell, which only a proof can
    /// tell apart (see `handshake::caller_of`).
    SharedSession,
    /// Outside fleetd's tree and Unix session, with every lookup answered, a
    /// live Unix session leader, and the peer's identity unchanged across the
    /// walk.
    Outside,
    /// The daemon could not classify the peer. On Unix the walk did not
    /// reach fleetd and the remaining evidence did not establish a class.
    Uncertain,
}

/// The Unix session the daemon is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DaemonSession {
    /// It leads this session (the normal case: `fleetd` calls `setsid()`), so
    /// every member is a process it spawned or one of theirs.
    Leads(u32),
    /// It only shares this session (`fleetd --foreground` as a shell job,
    /// which cannot `setsid()`): the members are the terminal's processes
    /// and the daemon's alike, so a member that is not a descendant cannot be
    /// told apart and is Uncertain.
    Shares(u32),
    /// Unknown (the lookup failed).
    Unknown,
}

/// The Unix session this process is in, and whether it leads it.
#[cfg(unix)]
pub(crate) fn daemon_session(me: u32) -> DaemonSession {
    match session_id(me) {
        Some(sid) if sid == me => DaemonSession::Leads(sid),
        Some(sid) => DaemonSession::Shares(sid),
        None => DaemonSession::Unknown,
    }
}

/// Verified Windows daemon startup session context from a handle-pinned walk and console query.
#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WinStartup(pub DaemonSession, pub u64, pub Vec<(u32, u64)>, pub bool);

#[cfg(windows)]
pub(crate) fn daemon_session(me: u32) -> WinStartup {
    use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV};
    let det = std::env::args_os().skip(1).any(|a| a == "--detach");
    let ag = [SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV]
        .iter()
        .any(|k| std::env::var_os(k).is_some_and(|v| !v.is_empty()));
    let con = super::win_pipe::console_process_ids();
    let wk = || fleet_proc::walk_parent_chain_current(MAX_WALK).map(|(s, w)| (s, w.chain));
    let ls = fleet_proc::live_process_start_time;
    resolve_windows_startup(me, det, ag, con.as_deref(), wk, ls)
}

#[cfg(windows)]
fn resolve_windows_startup(
    me: u32,
    detach: bool,
    in_agent: bool,
    console: Option<&[u32]>,
    walk_current: impl FnOnce() -> Option<(u64, Vec<(u32, u64)>)>,
    mut live_start: impl FnMut(u32) -> Option<u64>,
) -> WinStartup {
    use DaemonSession as D;
    let Some((me_st, chain)) = walk_current().filter(|&(s, _)| s != 0) else {
        return WinStartup(D::Unknown, 0, Vec::new(), true);
    };
    let Some(console) = console.filter(|_| !in_agent) else {
        return WinStartup(D::Unknown, me_st, Vec::new(), true);
    };
    let mut others = Vec::new();
    for &p in console {
        if p != 0 && p != me && !others.contains(&p) {
            others.push(p);
        }
    }
    if others.is_empty() {
        let d = if detach { D::Leads(me) } else { D::Unknown };
        return WinStartup(d, me_st, Vec::new(), false);
    }
    let mut shared = Vec::with_capacity(others.len());
    for &pid in &others {
        let anc = chain.iter().find(|&&(p, _)| p == pid).map(|&(_, s)| s);
        let Some(st) = anc.or_else(|| live_start(pid)).filter(|&s| s != 0) else {
            return WinStartup(D::Unknown, me_st, Vec::new(), true);
        };
        shared.push((pid, st));
    }
    let hit = chain.iter().rev().find(|(p, _)| others.contains(p));
    let anc = hit.map_or(shared[0].0, |&(p, _)| p);
    WinStartup(D::Shares(anc), me_st, shared, false)
}

/// Where the daemon stands among Unix sessions, for [`classify_with_peer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sessions {
    /// The session this daemon is in.
    pub(crate) daemon: DaemonSession,
    /// Terminal sessions earlier fleetds shared (`fleetd --foreground` as a
    /// shell job) whose leader still lives: agents of those daemons may have
    /// outlived them there, so their members are Uncertain.
    pub(crate) shared_before: Vec<u32>,
    /// True if the record is unreadable, is damaged, or contains an
    /// `unknown leader` line. Also true if the marker exists or fleetd
    /// cannot check for it.
    pub(crate) shared_unknown: bool,
    #[cfg(windows)]
    pub(crate) me_start: u64,
    #[cfg(windows)]
    pub(crate) shared_console_members: Vec<(u32, u64)>,
    #[cfg(windows)]
    pub(crate) shared_console_unknown: bool,
    #[cfg(windows)]
    pub(crate) shared_before_started: Vec<(u32, u64)>,
}

/// File in the run directory recording the terminal sessions daemons shared,
/// one `<sid> <leader start time>` per line.
const SHARED_SESSION_FILE: &str = "shared-session";

/// Loads [`Sessions`] at start. It keeps entries until [`shared_record_stays`]
/// proves that a leader has exited or that its PID identifies a different
/// process. It keeps lines it cannot parse and leaves an unreadable record
/// intact. On Unix, fleetd records the session it shares. It adds
/// `unknown leader` when the leader start time is unavailable. If it cannot
/// read the record for a shared session, it writes the marker.
/// Either form keeps [`Sessions::shared_unknown`] set across starts. A peer
/// that qualifies as Outside becomes Uncertain.
pub(crate) fn sessions_at_start(
    run_dir: &std::path::Path,
    #[cfg(windows)] run_dir_h: Option<&std::fs::File>,
    #[cfg(windows)] swept_shared_session: bool,
    #[cfg(unix)] daemon: DaemonSession,
    #[cfg(windows)] startup: WinStartup,
) -> std::io::Result<Sessions> {
    #[cfg(unix)]
    {
        sessions_at_start_with(run_dir, daemon)
    }
    #[cfg(windows)]
    {
        sessions_at_start_with(run_dir, run_dir_h, swept_shared_session, startup, || {})
    }
}

fn sessions_at_start_with(
    run_dir: &std::path::Path,
    #[cfg(windows)] run_dir_h: Option<&std::fs::File>,
    #[cfg(windows)] swept_shared_session: bool,
    #[cfg(unix)] daemon: DaemonSession,
    #[cfg(windows)] startup: WinStartup,
    #[cfg(windows)] before_write: impl FnOnce(),
) -> std::io::Result<Sessions> {
    #[cfg(windows)]
    let daemon = startup.0;
    let path = run_dir.join(SHARED_SESSION_FILE);
    // This marker means the record may omit a shared session.
    #[cfg(unix)]
    let marker = path.with_extension("unknown");
    #[cfg(unix)]
    let read_res = match std::fs::read(&path) {
        Ok(b) => Ok(Some(b)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    };
    #[cfg(windows)]
    let mut read_id = None;
    #[cfg(windows)]
    let read_res = match run_dir_h {
        Some(dir) => crate::win_fs::read_private_child_in_dir(dir, SHARED_SESSION_FILE),
        None => crate::win_fs::open_existing_private_dir(run_dir)
            .and_then(|d| crate::win_fs::read_private_child_in_dir(&d, SHARED_SESSION_FILE)),
    }
    .map(|opt| {
        opt.map(|(id, b)| {
            read_id = Some(id);
            b
        })
    });
    let text = match read_res {
        // Lossy, so the readable lines still count; a damaged one makes the
        // record unknown below.
        Ok(Some(bytes)) => Some(String::from_utf8_lossy(&bytes).into_owned()),
        Ok(None) => Some(String::new()),
        Err(error) => {
            tracing::error!(
                %error,
                path = %path.display(),
                "cannot read the shared-session record. \
                 Recovery steps are for the person: see \"Callers\" in section 4 of docs/ARCHITECTURE.md."
            );
            None
        }
    };
    let mut kept: Vec<String> = Vec::new();
    let mut shared_before = Vec::new();
    #[cfg(windows)]
    let mut shared_before_started = Vec::new();
    let mut damaged = false;
    for line in text.iter().flat_map(|text| text.lines()) {
        if line.trim().is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        let parsed = parts
            .next()
            .and_then(|sid| sid.parse::<u32>().ok())
            .zip(parts.next().and_then(|t| t.parse::<u64>().ok()))
            .filter(|_| parts.next().is_none());
        let Some((sid, started)) = parsed else {
            // Which terminal it named is unknown: keep the line, and let no
            // would-be person through until the person repairs the record.
            damaged = true;
            kept.push(line.to_owned());
            continue;
        };
        let stays = shared_record_stays(
            fleet_proc::process_exists(sid),
            fleet_proc::process_is_zombie(sid),
            process_start_time(sid),
            started,
        );
        if stays {
            shared_before.push(sid);
            #[cfg(windows)]
            shared_before_started.push((sid, started));
            kept.push(line.to_owned());
        }
    }
    #[cfg(windows)]
    if swept_shared_session {
        if !kept.iter().any(|line| line == "unknown leader") {
            kept.push("unknown leader".to_owned());
        }
        damaged = true;
    }
    if damaged {
        tracing::error!(
            path = %path.display(),
            "the shared-session record has a damaged line: until the person repairs or removes \
             it, no caller outside fleetd's own tree is treated as the person"
        );
    }
    #[cfg(windows)]
    before_write();
    if let DaemonSession::Shares(sid) = daemon {
        let unrecordable = |target: &std::path::Path, why: &str| {
            std::io::Error::other(format!(
                "fleetd shares a terminal's Unix session (started as a shell job) and cannot \
                 record it in {} ({why}); start it from its own session instead (without \
                 --foreground, or with `setsid`)",
                target.display()
            ))
        };
        #[cfg(windows)]
        if text.is_none() {
            return Err(unrecordable(&path, "the record cannot be read"));
        }
        let target = &path;
        #[cfg(unix)]
        let target = if text.is_none() { &marker } else { target };
        #[cfg(unix)]
        if let Some(started) = text.as_ref().and_then(|_| process_start_time(sid)) {
            let sid_text = sid.to_string();
            kept.retain(|line| line.split_whitespace().next() != Some(sid_text.as_str()));
            kept.push(format!("{sid} {started}"));
        } else {
            if !kept.iter().any(|line| line == "unknown leader") {
                kept.push("unknown leader".to_owned());
            }
            damaged = true;
            if text.is_some() {
                tracing::warn!("shared terminal session leader start time is unavailable");
            }
        }
        #[cfg(windows)]
        {
            let _ = sid;
            if startup.3 || startup.2.is_empty() || startup.2.iter().any(|&(_, s)| s == 0) {
                return Err(unrecordable(target, "shared console members are unknown"));
            }
            for &(pid, started) in &startup.2 {
                let ptxt = pid.to_string();
                kept.retain(|line| line.split_whitespace().next() != Some(ptxt.as_str()));
                kept.push(format!("{pid} {started}"));
            }
        }
        write_atomically(
            target,
            #[cfg(windows)]
            run_dir_h,
            #[cfg(windows)]
            read_id,
            &kept,
        )
        .map_err(|e| unrecordable(target, &e.to_string()))?;
    } else if text.is_some() {
        #[cfg(windows)]
        let skip = kept.is_empty() && read_id.is_none();
        #[cfg(unix)]
        let skip = false;
        if !skip
            && let Err(error) = write_atomically(
                &path,
                #[cfg(windows)]
                run_dir_h,
                #[cfg(windows)]
                read_id,
                &kept,
            )
        {
            #[cfg(windows)]
            {
                let _ = error;
                tracing::warn!("shared-session record update skipped");
                damaged = true;
            }
            #[cfg(unix)]
            tracing::warn!(%error, path = %path.display(), "cannot rewrite the shared-session record");
        }
    }
    #[cfg(unix)]
    let damaged = damaged
        || !matches!(marker.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound);
    Ok(Sessions {
        #[cfg(windows)]
        me_start: startup.1,
        #[cfg(windows)]
        shared_console_members: startup.2,
        #[cfg(windows)]
        shared_console_unknown: startup.3,
        #[cfg(windows)]
        shared_before_started,
        daemon,
        shared_before,
        shared_unknown: text.is_none() || damaged,
    })
}

/// Whether a recorded shared terminal session stays recorded (and denied).
/// Pure. It is dropped only on proof that its leader is gone: the system
/// says no such process, the leader is a zombie, or the pid now names a
/// process with another start time. An unreadable state never drops it.
fn shared_record_stays(
    exists: Option<bool>,
    zombie: Option<bool>,
    start_now: Option<u64>,
    recorded: u64,
) -> bool {
    let gone = exists == Some(false)
        || zombie == Some(true)
        || start_now.is_some_and(|now| now != recorded);
    !gone
}

/// Replaces `path` with `lines` (temporary file and rename, so a crash never
/// leaves a torn record); removes it when there are none.
fn write_atomically(
    path: &std::path::Path,
    #[cfg(windows)] run_dir_h: Option<&std::fs::File>,
    #[cfg(windows)] expected_id: Option<fleet_core::win_fs::StableFileId>,
    lines: &[String],
) -> std::io::Result<()> {
    if lines.is_empty() {
        #[cfg(unix)]
        return match std::fs::remove_file(path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        };
        #[cfg(windows)]
        {
            let Some(id) = expected_id else {
                return Ok(());
            };
            return match run_dir_h {
                Some(d) => crate::win_fs::delete_private_child_in_dir(d, SHARED_SESSION_FILE, id),
                None => Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "missing run dir handle",
                )),
            };
        }
    }
    let mut text = lines.join("\n");
    text.push('\n');
    #[cfg(unix)]
    {
        let temp = path.with_extension("tmp");
        std::fs::write(&temp, text)?;
        std::fs::rename(&temp, path)
    }
    #[cfg(windows)]
    {
        let d = run_dir_h.ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "missing run dir handle")
        })?;
        let mode = expected_id.map_or(
            crate::win_fs::ReplaceMode::CreateOnly,
            crate::win_fs::ReplaceMode::OnlyId,
        );
        let sf = SHARED_SESSION_FILE.as_ref();
        super::files::write_atomic_in_dir_mode(d, path, sf, text.as_bytes(), mode)
            .map(|_| ())
            .map_err(std::io::Error::other)
    }
}

#[cfg(unix)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct ListPeer(pub(super) ProcessIdentity, pub(super) u32);

#[cfg(unix)]
impl ListPeer {
    pub(crate) fn sample(self, caller: &crate::ctx::Caller) -> Option<impl FnOnce() -> bool> {
        let crate::ctx::Caller::Session(session) = caller else {
            return None;
        };
        let Self(ProcessIdentity { pid, start_time }, daemon) = self;
        #[cfg(test)]
        let alive = |pid| pid == u32::MAX || alive(pid);
        let mut path = [(0, 0); MAX_WALK];
        let Walk::Reached { root, depth } = walk(pid, daemon, &mut path) else {
            return None;
        };
        if Some(root) != session.harness || path[0].1 != start_time {
            return None;
        }
        Some(move || alive(pid) && revalidate(&path[..=depth], daemon))
    }
}

#[cfg(unix)]
fn peer_start(pid: u32) -> Option<u64> {
    #[cfg(test)]
    if pid == u32::MAX {
        return OBSERVED
            .try_with(|seen| (seen.change.get() != Some(Change::PeerGone)).then_some(1))
            .ok()
            .flatten();
    }
    process_start_time(pid)
}

#[cfg(all(test, unix))]
pub(crate) fn classify(peer: Option<u32>, me: u32, sessions: &Sessions) -> PeerClass {
    classify_with_peer(peer, me, sessions, &mut None)
}

/// Classifies the process with pid `peer` (from `LOCAL_PEERPID` /
/// `SO_PEERCRED`), relative to this daemon's pid `me` and its Unix session.
#[cfg(unix)]
pub(super) fn classify_with_peer(
    peer: Option<u32>,
    me: u32,
    sessions: &Sessions,
    accepted: &mut Option<ListPeer>,
) -> PeerClass {
    *accepted = None;
    let daemon = sessions.daemon;
    let Some(peer) = peer.filter(|&pid| pid != 0) else {
        return PeerClass::Uncertain;
    };
    if peer == me {
        return PeerClass::InProcess;
    }
    let Some(started) = peer_start(peer) else {
        return PeerClass::Uncertain;
    };
    let mut path = [(0, 0); MAX_WALK];
    match walk(peer, me, &mut path) {
        Walk::Reached { root, depth }
            if path[0].1 == started && revalidate(&path[..=depth], me) =>
        {
            let identity = ProcessIdentity {
                pid: peer,
                start_time: started,
            };
            *accepted = Some(ListPeer(identity, me));
            return PeerClass::Agent { root: Some(root) };
        }
        Walk::Reached { .. } => return PeerClass::FailedDescendant,
        Walk::Init => {}
        Walk::Failed => return PeerClass::Uncertain,
    }
    // Orphans reparent to init (launchd on macOS), so the walk alone misses
    // them; they stay in fleetd's session unless they call `setsid()`.
    let Some(sid) = session_id(peer) else {
        return PeerClass::Uncertain;
    };
    match daemon {
        DaemonSession::Leads(own) if sid == own => {
            if process_start_time(peer) != Some(started) {
                return PeerClass::Uncertain;
            }
            return PeerClass::Agent { root: None };
        }
        // Sharing a session (a terminal's, or the agent's that started this
        // daemon), its creator and anything else there look the same.
        DaemonSession::Shares(own) if sid == own => {
            if process_start_time(peer) != Some(started) {
                return PeerClass::Uncertain;
            }
            return PeerClass::SharedSession;
        }
        DaemonSession::Unknown => return PeerClass::Uncertain,
        _ => {}
    }
    if sessions.shared_unknown || sessions.shared_before.contains(&sid) {
        return PeerClass::Uncertain;
    }
    // A process whose session leader is gone was orphaned from its session:
    // an agent left over from an earlier fleetd (whose session that was), or
    // another process cut loose. The person's processes always have a live
    // leader (a login shell, or an app launchd started as one).
    if !alive(sid) {
        return PeerClass::Uncertain;
    }
    // The pid must still be the process that connected: a peer that exited
    // and whose pid was reused would otherwise be judged as someone else.
    if process_start_time(peer) != Some(started) {
        return PeerClass::Uncertain;
    }
    PeerClass::Outside
}

#[cfg(windows)]
pub(crate) fn classify_windows_blocking(
    peer: Option<u32>,
    peer_handle: Option<std::os::windows::io::BorrowedHandle<'_>>,
    me: u32,
    in_agents_job: Option<bool>,
    sessions: &Sessions,
    cancel: &std::sync::atomic::AtomicBool,
) -> PeerClass {
    let stop = || cancel.load(std::sync::atomic::Ordering::Acquire);
    let Some(peer) = peer.filter(|&pid| pid != 0 && !stop()) else {
        return PeerClass::Uncertain;
    };
    if peer == me {
        return PeerClass::InProcess;
    }
    let Some(in_agents_job) = in_agents_job else {
        return PeerClass::Uncertain;
    };
    let Some(h) = peer_handle else {
        return PeerClass::Uncertain;
    };
    let walk = fleet_proc::walk_parent_chain_from_handle_cancel(peer, h, MAX_WALK, cancel);
    let Some((st, walked)) = walk.filter(|_| !stop()) else {
        return PeerClass::Uncertain;
    };
    let in_con = if matches!(sessions.daemon, DaemonSession::Shares(_)) {
        super::win_pipe::console_process_ids().map(|pids| pids.contains(&peer))
    } else {
        Some(false)
    };
    let alive = || !stop() && fleet_proc::handle_is_alive(h);
    let start_of = |p| (!stop()).then(|| process_start_time(p)).flatten();
    let other_agents = if in_agents_job {
        fleet_proc::AgentsJobCheck::Clear
    } else if stop() {
        return PeerClass::Uncertain;
    } else {
        fleet_proc::check_process_in_any_agents_job(Some(h), Some(me))
    };
    classify_with_walk(
        (peer, st),
        (me, in_agents_job, other_agents, in_con),
        &walked,
        sessions,
        alive,
        start_of,
    )
}

#[cfg(windows)]
fn classify_with_walk(
    (peer, started): (u32, u64),
    (me, in_agents_job, other_agents, peer_in_console): (
        u32,
        bool,
        fleet_proc::AgentsJobCheck,
        Option<bool>,
    ),
    walked: &fleet_proc::ParentChain,
    sessions: &Sessions,
    peer_alive: impl Fn() -> bool,
    start_of: impl Fn(u32) -> Option<u64>,
) -> PeerClass {
    use PeerClass as P;
    let if_alive = |c| if peer_alive() { c } else { P::Uncertain };
    if started == 0 || sessions.me_start == 0 {
        return P::Uncertain;
    }
    let ch = &walked.chain;
    if let Some(pos) = ch
        .iter()
        .position(|&(p, s)| p == me && s == sessions.me_start)
    {
        if !in_agents_job {
            return P::Uncertain;
        }
        let (pid, start_time) = if pos == 0 {
            (peer, started)
        } else {
            ch[pos - 1]
        };
        if !peer_alive() || (pos > 0 && start_of(pid) != Some(start_time)) {
            return P::Uncertain;
        }
        return P::Agent {
            root: Some(ProcessIdentity { pid, start_time }),
        };
    }
    if in_agents_job {
        return if_alive(P::Agent { root: None });
    }
    match other_agents {
        fleet_proc::AgentsJobCheck::InJob => return if_alive(P::Agent { root: None }),
        fleet_proc::AgentsJobCheck::Unclear { .. } => return P::Uncertain,
        fleet_proc::AgentsJobCheck::Clear => {}
    }
    let has_gen = |p, s| (peer == p && started == s) || ch.contains(&(p, s));
    match sessions.daemon {
        DaemonSession::Shares(_) => {
            let mem = &sessions.shared_console_members;
            let bad = sessions.shared_console_unknown || mem.is_empty();
            if bad || mem.iter().any(|&(_, s)| s == 0) {
                return P::Uncertain;
            }
            let Some(in_con) = peer_in_console else {
                return P::Uncertain;
            };
            if in_con || mem.iter().any(|&(p, s)| has_gen(p, s)) {
                return if_alive(P::SharedSession);
            }
        }
        DaemonSession::Leads(_) => {}
        DaemonSession::Unknown => return P::Uncertain,
    }
    let prev = &sessions.shared_before_started;
    if sessions.shared_unknown || prev.iter().any(|&(p, s)| s == 0 || has_gen(p, s)) {
        return P::Uncertain;
    }
    let detached_clean = matches!(sessions.daemon, DaemonSession::Leads(_))
        && !sessions.shared_unknown
        && prev.is_empty();
    let ok_stop = matches!(walked.stop, fleet_proc::ParentChainStop::Root)
        || (detached_clean && matches!(walked.stop, fleet_proc::ParentChainStop::ParentGone));
    if ok_stop {
        if_alive(P::Outside)
    } else {
        P::Uncertain
    }
}

/// Whether process `pid` runs, whoever owns it (a person's session leader is
/// often root's `login` in macOS Terminal): it exists and is not a zombie.
/// Reads only, with reads that work across users; no signal, not even a
/// signal-0 probe. Fails closed, because "alive" leads toward the person: a
/// zombie (an earlier fleetd that crashed and is not reaped yet) counts as
/// gone, and so does a process whose existence or state cannot be read.
#[cfg(unix)]
fn alive(pid: u32) -> bool {
    fleet_proc::process_exists(pid) == Some(true)
        && fleet_proc::process_is_zombie(pid) == Some(false)
}

/// The limit while processes of an earlier fleetd run may still be alive
/// (`may_be_alive`): no caller outside this daemon's own process tree and
/// session is the person. Only `Outside` and `SharedSession` can become the
/// person, so those two are `Uncertain` while the limit holds; the second
/// value says the limit changed the class. Pure.
pub(crate) fn limit_for_earlier_run(peer: PeerClass, may_be_alive: bool) -> (PeerClass, bool) {
    match peer {
        PeerClass::Outside | PeerClass::SharedSession if may_be_alive => {
            (PeerClass::Uncertain, true)
        }
        other => (other, false),
    }
}

#[cfg(unix)]
enum Walk {
    /// `me` is an ancestor; `root` is its child on the path.
    Reached { root: ProcessIdentity, depth: usize },
    /// The chain ended at init without meeting `me`.
    Init,
    /// A lookup failed or the chain was too long.
    Failed,
}

#[cfg(unix)]
fn sample_hop(pid: u32, me: u32) -> Option<(u32, u64)> {
    #[cfg(test)]
    match pid {
        u32::MAX => return Some((INTERMEDIATE, peer_start(pid)?)),
        INTERMEDIATE => {
            return OBSERVED.with(|seen| match seen.change.get() {
                Some(Change::Reparented) if seen.reached.get() => Some((1, 2)),
                Some(Change::Reused) if seen.reached.get() => Some((std::process::id(), 3)),
                Some(Change::Unreadable) if seen.reached.get() => None,
                _ => Some((std::process::id(), 2)),
            });
        }
        _ if me == u32::MAX - 1 && pid == std::process::id() => {
            let _ = OBSERVED.try_with(|seen| seen.reached.set(true));
            return Some((me, peer_start(pid)?));
        }
        _ => {}
    }
    let _ = me;
    fleet_proc::identity::parent_and_start_time(pid)
}

#[cfg(unix)]
fn revalidate(path: &[(u32, u64)], me: u32) -> bool {
    let mut parent = me;
    for &(pid, start) in path.iter().rev() {
        if sample_hop(pid, me) != Some((parent, start)) {
            return false;
        }
        parent = pid;
    }
    true
}

#[cfg(unix)]
fn walk(peer: u32, me: u32, path: &mut [(u32, u64); MAX_WALK]) -> Walk {
    #[cfg(test)]
    let _ = OBSERVED.try_with(|seen| seen.reached.set(false));
    let mut current = peer;
    for (depth, hop) in path.iter_mut().enumerate() {
        let Some((parent, start_time)) = sample_hop(current, me) else {
            // The peer itself must be readable. An ancestor that is not is
            // another user's (Linux `hidepid` hides those; this user's own
            // processes always read), so fleetd, this user's, cannot be above
            // it: the tree ends here and the session checks decide.
            return if current == peer {
                Walk::Failed
            } else {
                Walk::Init
            };
        };
        *hop = (current, start_time);
        if parent == me {
            return Walk::Reached {
                depth,
                root: ProcessIdentity {
                    pid: current,
                    start_time,
                },
            };
        }
        if parent <= 1 {
            return Walk::Init;
        }
        current = parent;
    }
    Walk::Failed
}

#[cfg(all(test, unix))]
mod tests {
    //! Peer classification is a security boundary: these pin each class with
    //! real processes, the test process standing in for fleetd.

    use std::io::BufRead as _;
    use std::time::Duration;

    use fleet_proc::{parent_pid, process_start_time, session_id};

    use super::{
        DaemonSession, PeerClass, Sessions, alive, classify, limit_for_earlier_run,
        shared_record_stays,
    };
    use crate::ctx::ProcessIdentity;

    fn me() -> u32 {
        std::process::id()
    }

    /// A daemon session no test process is in.
    fn other() -> Sessions {
        in_session(DaemonSession::Leads(u32::MAX))
    }

    fn in_session(daemon: DaemonSession) -> Sessions {
        Sessions {
            daemon,
            shared_before: Vec::new(),
            shared_unknown: false,
        }
    }

    fn kill(pid: u32) {
        if let Some(pid) = i32::try_from(pid)
            .ok()
            .and_then(rustix::process::Pid::from_raw)
        {
            let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
        }
    }

    /// Runs a Python helper that forks away from this process (its launcher
    /// exits, so it is reparented to init), calls `setsid()`, and starts a
    /// sleeping child. `leader_stays` keeps the new session's leader alive.
    /// Returns `(leader, child)`.
    #[expect(clippy::expect_used, reason = "test helper")]
    fn detached_session(leader_stays: bool) -> (u32, u32) {
        let tail = if leader_stays {
            "time.sleep(30)"
        } else {
            "os._exit(0)"
        };
        let script = format!(
            "import os, time\nif os.fork():\n    os._exit(0)\nos.setsid()\npid = os.fork()\n\
             if pid == 0:\n    time.sleep(30)\n    os._exit(0)\nprint(os.getpid(), pid, flush=True)\n{tail}\n"
        );
        let mut launcher = std::process::Command::new("python3")
            .args(["-c", &script])
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("spawn python3");
        let mut line = String::new();
        std::io::BufReader::new(launcher.stdout.take().expect("stdout"))
            .read_line(&mut line)
            .expect("read the pids");
        let _ = launcher.wait();
        let mut pids = line
            .split_whitespace()
            .map(|p| p.parse::<u32>().expect("a pid"));
        (pids.next().expect("leader"), pids.next().expect("child"))
    }

    #[test]
    fn own_pid_is_in_process_and_no_pid_is_uncertain() {
        assert_eq!(classify(Some(me()), me(), &other()), PeerClass::InProcess);
        assert_eq!(classify(None, me(), &other()), PeerClass::Uncertain);
        assert_eq!(classify(Some(0), me(), &other()), PeerClass::Uncertain);
    }

    #[test]
    fn a_child_is_an_agent_rooted_at_itself() {
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        let pid = child.id();
        let start_time = process_start_time(pid).expect("child start time");
        let class = classify(Some(pid), me(), &other());
        let _ = child.kill();
        let _ = child.wait();
        assert_eq!(
            class,
            PeerClass::Agent {
                root: Some(ProcessIdentity { pid, start_time })
            }
        );
    }

    #[test]
    fn a_process_outside_the_tree_is_outside() {
        let parent = parent_pid(me()).expect("the test runner's pid");
        assert_eq!(classify(Some(parent), me(), &other()), PeerClass::Outside);
    }

    #[test]
    fn a_process_in_the_daemons_session_is_an_agent_even_when_orphaned() {
        // The detached session stands for fleetd's: its member is no
        // descendant of this process, only a member of that session.
        let (leader, child) = detached_session(true);
        let sid = session_id(child).expect("its session");
        let in_daemon_session = classify(Some(child), me(), &in_session(DaemonSession::Leads(sid)));
        let in_shared_session =
            classify(Some(child), me(), &in_session(DaemonSession::Shares(sid)));
        // A terminal session an earlier fleetd shared: its leftovers are
        // never the person.
        let shared_before = classify(
            Some(child),
            me(),
            &Sessions {
                daemon: DaemonSession::Leads(u32::MAX),
                shared_before: vec![u32::MAX - 1, sid],
                shared_unknown: false,
            },
        );
        // An unreadable record: nobody outside passes for the person.
        let unknown = classify(
            Some(child),
            me(),
            &Sessions {
                daemon: DaemonSession::Leads(u32::MAX),
                shared_before: Vec::new(),
                shared_unknown: true,
            },
        );
        let elsewhere = classify(Some(child), me(), &other());
        kill(child);
        kill(leader);
        assert_eq!(sid, leader);
        assert_eq!(in_daemon_session, PeerClass::Agent { root: None });
        // A daemon that only shares the session (an agent's test daemon, or
        // `fleetd --foreground` in a terminal): only a proof can decide.
        assert_eq!(in_shared_session, PeerClass::SharedSession);
        assert_eq!(shared_before, PeerClass::Uncertain);
        assert_eq!(unknown, PeerClass::Uncertain);
        assert_eq!(elsewhere, PeerClass::Outside);
    }

    /// The limit while an earlier run may have left processes alive: the
    /// two classes that can become the person turn `Uncertain`; agents and
    /// the daemon itself keep their class; nothing changes once the
    /// leftovers are gone.
    #[test]
    fn the_earlier_run_limit_holds_back_only_would_be_persons() {
        let agent = PeerClass::Agent { root: None };
        for (peer, limited) in [
            (PeerClass::Outside, true),
            (PeerClass::SharedSession, true),
            (agent, false),
            (PeerClass::InProcess, false),
            (PeerClass::Uncertain, false),
        ] {
            let want = if limited { PeerClass::Uncertain } else { peer };
            assert_eq!(
                limit_for_earlier_run(peer, true),
                (want, limited),
                "{peer:?}"
            );
            assert_eq!(
                limit_for_earlier_run(peer, false),
                (peer, false),
                "{peer:?}"
            );
        }
    }

    #[test]
    fn a_shared_session_record_is_dropped_only_on_proof() {
        // Proof: no such process, a zombie, or another process on the pid.
        assert!(!shared_record_stays(Some(false), None, None, 7));
        assert!(!shared_record_stays(Some(true), Some(true), Some(7), 7));
        assert!(!shared_record_stays(Some(true), Some(false), Some(8), 7));
        // Running and the same process: stays.
        assert!(shared_record_stays(Some(true), Some(false), Some(7), 7));
        // Anything unreadable: stays.
        assert!(shared_record_stays(None, None, None, 7));
        assert!(shared_record_stays(Some(true), None, None, 7));
        assert!(shared_record_stays(None, Some(false), Some(7), 7));
    }

    /// An earlier fleetd that crashed and is not reaped yet is a zombie
    /// session leader: its survivors must not pass for the person. The
    /// leader is a child of the test (reaped at the end); its child sleeps
    /// briefly and exits on its own. Nothing is signalled.
    #[test]
    fn a_peer_whose_session_leader_is_a_zombie_is_never_outside() {
        use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};
        let mut leader = std::process::Command::new("python3")
            .args([
                "-c",
                "import os, time\nos.setsid()\npid = os.fork()\nif pid == 0:\n    \
                 time.sleep(5)\n    os._exit(0)\nprint(pid, flush=True)\nos._exit(0)\n",
            ])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("spawn python3");
        let mut line = String::new();
        std::io::BufReader::new(leader.stdout.take().expect("stdout"))
            .read_line(&mut line)
            .expect("read the pid");
        let member: u32 = line.trim().parse().expect("a pid");
        let raw = Pid::from_raw(i32::try_from(leader.id()).expect("pid")).expect("pid");
        // The leader exits; without a reap it stays a zombie.
        while matches!(
            waitid(
                WaitId::Pid(raw),
                WaitIdOptions::EXITED | WaitIdOptions::NOWAIT
            ),
            Err(rustix::io::Errno::INTR)
        ) {}
        assert_eq!(fleet_proc::process_is_zombie(leader.id()), Some(true));
        assert!(!alive(leader.id()), "a zombie leader is not alive");
        let class = classify(Some(member), me(), &other());
        leader.wait().expect("reap the leader");
        assert_eq!(class, PeerClass::Uncertain);
    }

    #[test]
    fn a_peer_whose_session_leader_is_gone_is_never_outside() {
        // An orphan left in a session whose leader exited (an agent left over
        // from an earlier fleetd): it fails closed instead of passing for the
        // person.
        let (leader, child) = detached_session(false);
        for _ in 0..100 {
            if !alive(leader) {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let class = classify(Some(child), me(), &other());
        kill(child);
        assert_eq!(class, PeerClass::Uncertain);
    }

    #[test]
    fn the_shared_session_record_keeps_every_live_terminal_and_fails_closed() {
        let run = tempfile::tempdir().expect("run dir");
        let path = run.path().join(super::SHARED_SESSION_FILE);
        let (leader, child) = detached_session(true);
        let started = fleet_proc::process_start_time(leader).expect("start time");
        // Two terminals recorded, one of them live, plus a line this
        // version cannot parse and a terminal whose leader is long gone.
        std::fs::write(
            &path,
            format!("{leader} {started}\nnot a record\n{} 1\n", u32::MAX - 7),
        )
        .expect("write the record");
        let sessions =
            super::sessions_at_start(run.path(), DaemonSession::Leads(u32::MAX)).expect("sessions");
        let record = std::fs::read_to_string(&path).expect("the record stays");
        kill(child);
        kill(leader);
        assert_eq!(sessions.shared_before, vec![leader]);
        // The damaged line names no terminal it can check: fail closed.
        assert!(sessions.shared_unknown);
        assert!(record.contains(&format!("{leader} {started}")), "{record}");
        assert!(record.contains("not a record"), "{record}");
        assert!(!record.contains(&(u32::MAX - 7).to_string()), "{record}");
    }

    #[test]
    fn an_unreadable_shared_session_record_fails_closed() {
        use std::os::unix::fs::PermissionsExt as _;
        let run = tempfile::tempdir().expect("run dir");
        let path = run.path().join(super::SHARED_SESSION_FILE);
        std::fs::write(&path, "1 1\n").expect("write the record");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        let sessions =
            super::sessions_at_start(run.path(), DaemonSession::Leads(u32::MAX)).expect("sessions");
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        assert!(path.exists(), "an unreadable record is left alone");
        // (Running as root would read it anyway; the tests never do.)
        assert!(sessions.shared_unknown);
        let parent = parent_pid(me()).expect("the test runner's pid");
        assert_eq!(
            classify(Some(parent), me(), &sessions),
            PeerClass::Uncertain
        );
    }

    #[test]
    fn shared_session_starts_with_an_unreadable_record() {
        let run = tempfile::tempdir().expect("run dir");
        let path = run.path().join(super::SHARED_SESSION_FILE);
        let (leader, child) = detached_session(true);
        let started = fleet_proc::process_start_time(leader).expect("start time");
        std::fs::write(&path, format!("{leader} {started}\n")).expect("write the record");
        let clean = super::sessions_at_start(run.path(), DaemonSession::Leads(u32::MAX));
        let saved = run.path().join("saved");
        std::fs::rename(&path, &saved).expect("save the readable record");
        std::fs::create_dir(&path).expect("make the record unreadable as a file");
        let shared = super::sessions_at_start(run.path(), DaemonSession::Shares(leader));
        let original = run.path().join("original");
        std::fs::rename(&path, &original).expect("preserve the unreadable record");
        std::fs::rename(&saved, &path).expect("move the readable record back");
        let next = super::sessions_at_start(run.path(), DaemonSession::Leads(u32::MAX));
        kill(child);
        kill(leader);
        let clean = clean.expect("sessions");
        assert_eq!(clean.shared_before, vec![leader]);
        assert!(!clean.shared_unknown);
        let shared = shared.expect("startup with an unreadable record");
        assert!(original.is_dir());
        assert!(shared.shared_unknown);
        assert!(next.expect("startup with a readable record").shared_unknown);
    }

    #[test]
    fn shared_session_marker_write_error_names_the_marker() {
        let run = tempfile::tempdir().expect("run dir");
        std::fs::create_dir(run.path().join(super::SHARED_SESSION_FILE)).expect("record directory");
        std::fs::create_dir(run.path().join("shared-session.unknown")).expect("marker directory");
        let error = super::sessions_at_start(run.path(), DaemonSession::Shares(u32::MAX))
            .expect_err("marker write error")
            .to_string();
        assert!(error.contains("shared-session.unknown ("), "{error}");
    }

    #[test]
    fn shared_session_starts_when_leader_start_time_is_unavailable() {
        let run = tempfile::tempdir().expect("run dir");
        let shared = super::sessions_at_start(run.path(), DaemonSession::Shares(u32::MAX))
            .expect("startup without a leader start time");
        assert!(shared.shared_unknown);
        let next =
            super::sessions_at_start(run.path(), DaemonSession::Leads(u32::MAX)).expect("sessions");
        assert!(next.shared_unknown);
        let (leader, peer) = detached_session(true);
        let baseline = classify(Some(peer), me(), &other());
        let classified = classify(Some(peer), me(), &next);
        kill(peer);
        kill(leader);
        assert_eq!(baseline, PeerClass::Outside);
        assert_eq!(classified, PeerClass::Uncertain);
    }
}

#[cfg(all(test, windows))]
mod win_tests {
    use std::{os::windows::io::AsHandle as _, sync::Arc, time::Duration};

    use fleet_proc::{
        AgentsJobCheck as J, ParentChain, ParentChainStop as S, SpawnSpec, StdioMode, Supervisor,
        SupervisorConfig, process_start_time,
    };

    use super::{DaemonSession as D, PeerClass as P, Sessions, *};
    use crate::ctx::ProcessIdentity;
    use crate::server::win_pipe::process_in_job;

    const HELPER_ENV: &str = "FLEET_DAEMON_PEER_TEST_HELPER";
    const HELPER_TEST: &str = "server::peer::win_tests::win_peer_helper";
    #[test]
    fn win_peer_helper() {
        if std::env::var(HELPER_ENV).as_deref() == Ok("wait-stdin") {
            let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut Vec::new());
        }
    }

    #[tokio::test]
    async fn windows_daemon_session_and_peer_classification_contract() {
        let me = std::process::id();
        let me_st = process_start_time(me).unwrap();
        let mk = |daemon, me_start, con: Vec<(u32, u64)>, prev: Vec<(u32, u64)>, unk| Sessions {
            shared_before: prev.iter().map(|&(p, _)| p).collect(),
            daemon,
            shared_unknown: unk,
            me_start,
            shared_console_members: con,
            shared_console_unknown: false,
            shared_before_started: prev,
        };
        let det = mk(D::Leads(me), me_st, vec![], vec![], false);
        let no = std::sync::atomic::AtomicBool::new(false);
        let c0 = |p| classify_windows_blocking(p, None, me, None, &det, &no);
        assert_eq!(c0(Some(me)), P::InProcess);
        assert_eq!((c0(None), c0(Some(0))), (P::Uncertain, P::Uncertain));

        let (mp, ld, uk, sh) = (100u32, D::Leads(100), D::Unknown, D::Shares(300));
        let ch = [(200, 22), (300, 33), (400, 44)];
        let run_st = |d, a, c: Option<&[u32]>| {
            let ls = |p| (p == 500).then_some(55);
            resolve_windows_startup(mp, d, a, c, || Some((11, ch.to_vec())), ls)
        };
        for &(det_f, ag, con, want) in &[
            (true, false, None, uk),
            (false, false, None, uk),
            (true, false, Some(&[mp][..]), ld),
            (true, false, Some(&[][..]), ld),
            (false, false, Some(&[mp][..]), uk),
            (false, false, Some(&[][..]), uk),
            (true, true, Some(&[mp][..]), uk),
            (false, true, Some(&[mp, 300][..]), uk),
            (true, false, Some(&[mp, 300][..]), sh),
            (false, false, Some(&[mp, 300][..]), sh),
        ] {
            assert_eq!(run_st(det_f, ag, con).0, want);
        }
        let multi = run_st(false, false, Some(&[mp, 300, 500]));
        assert_eq!(
            (multi.0, multi.2.as_slice()),
            (sh, &[(300, 33), (500, 55)][..])
        );
        let bad_con = run_st(false, false, Some(&[mp, 300, 999]));
        assert_eq!((bad_con.0, bad_con.3), (uk, true));
        let no_wk = resolve_windows_startup(mp, false, false, Some(&[mp, 300]), || None, |_| None);
        assert_eq!(no_wk.0, uk);

        let job = fleet_proc::create_anonymous_job().unwrap();
        let sup = Supervisor::with_outer_job(SupervisorConfig::default(), Arc::clone(&job));
        let spec = SpawnSpec::new(std::env::current_exe().unwrap())
            .args(["--exact", HELPER_TEST, "--nocapture"])
            .set_env(HELPER_ENV, "wait-stdin")
            .stdout(StdioMode::Null);
        let child = sup.spawn(spec).unwrap();
        let (cpid, cst) = (child.pid(), process_start_time(child.pid()).unwrap());
        let (other, ost, jc) = (u32::MAX - 7, cst.saturating_add(1), Arc::clone(&job));
        let jh = tokio::task::spawn_blocking(move || {
            let ph = fleet_core::win_ipc_acl::verify_process_same_user_access(cpid, 0x0010_1000)?;
            let in_job = process_in_job(ph.as_handle(), Some(&jc))?;
            Ok::<_, std::io::Error>((in_job, ph))
        });
        let (in_job, ph) = jh.await.unwrap().unwrap();
        assert_eq!(in_job, Some(true));
        let tmp = tempfile::tempdir().unwrap();
        let run_dir = tmp.path().join("run");
        crate::server::files::ensure_run_dir(&run_dir).unwrap();
        let run_h = crate::win_fs::open_existing_private_dir(&run_dir).unwrap();
        let wk = || Some((ost, vec![(me, me_st)]));
        let ls = |p| (p == cpid).then_some(cst);
        let st_run = resolve_windows_startup(other, false, false, Some(&[other, me, cpid]), wk, ls);
        let persisted = sessions_at_start(&run_dir, Some(&run_h), false, st_run).unwrap();
        assert_eq!(persisted.shared_console_members, [(me, me_st), (cpid, cst)]);
        let rec = std::fs::read_to_string(run_dir.join(super::SHARED_SESSION_FILE)).unwrap();
        assert!(rec.contains(&format!("{me} {me_st}")) && rec.contains(&format!("{cpid} {cst}")));
        let olead = mk(D::Leads(other), ost, vec![], vec![], false);
        let oshar = mk(
            D::Shares(other),
            ost,
            vec![(other, ost), (500, 55)],
            vec![],
            false,
        );
        let mshar = mk(D::Shares(me), ost, vec![(me, me_st)], vec![], false);
        let pme = mk(D::Leads(other), ost, vec![], vec![(me, me_st)], false);
        let punk = mk(D::Leads(other), ost, vec![], vec![], true);
        let stale = mk(D::Leads(other), ost, vec![], vec![(me, 1)], false);
        let bh = ph.as_handle();
        let live = |m, j, s| classify_windows_blocking(Some(cpid), Some(bh), m, j, s, &no);
        let root = Some(ProcessIdentity {
            pid: cpid,
            start_time: cst,
        });
        let (a1, a2) = (live(me, in_job, &det), live(other, Some(true), &olead));
        assert_eq!((a1, a2), (P::Agent { root }, P::Agent { root: None }));
        assert_eq!(live(other, Some(false), &mshar), P::SharedSession);
        assert_eq!(
            (
                live(other, Some(false), &pme),
                live(other, Some(false), &punk)
            ),
            (P::Uncertain, P::Uncertain)
        );
        assert_eq!(
            (live(other, None, &olead), live(me, None, &det)),
            (P::Uncertain, P::Uncertain)
        );
        let walk_j = |m, stop, chain, s: &Sessions, ic, oa, so: fn(u32) -> Option<u64>| {
            let pc = ParentChain { chain, stop };
            classify_with_walk((cpid, cst), (m, false, oa, ic), &pc, s, || true, so)
        };
        let walk =
            |m, stop, chain, s: &Sessions, ic, so| walk_j(m, stop, chain, s, ic, J::Clear, so);
        let (ok_r, pg, st, ch_m) = (S::Root, S::ParentGone, process_start_time, || {
            vec![(me, me_st)]
        });
        let (nf, tr) = (Some(false), Some(true));
        assert_eq!(walk(other, ok_r, ch_m(), &olead, nf, st), P::Outside);
        assert_eq!(walk(other, pg, ch_m(), &olead, nf, st), P::Outside);
        let wj = |stp, oa| walk_j(other, stp, ch_m(), &olead, nf, oa, st);
        assert_eq!(wj(pg, J::InJob), P::Agent { root: None });
        let unc = J::Unclear {
            fleetd_pid: Some(77),
            reason: "older or other-session fleetd",
        };
        assert_eq!(wj(ok_r, unc), P::Uncertain);
        let sid: fleet_core::SessionId = "ses_10000000000000000000000000".parse().unwrap();
        let proof = Some(crate::credentials::ProofCheck::Valid(sid, 1));
        let cal =
            crate::server::handshake::caller_of(wj(S::AccessDenied, J::Clear), proof, |_| None);
        assert!(matches!(cal, crate::ctx::Caller::Unverified { .. }));
        assert_eq!(walk(other, ok_r, ch_m(), &stale, nf, st), P::Outside);
        assert_eq!(
            walk(other, ok_r, vec![(500, 55)], &oshar, nf, st),
            P::SharedSession
        );
        assert_eq!(walk(other, ok_r, ch_m(), &oshar, tr, st), P::SharedSession);
        assert_eq!(walk(other, ok_r, ch_m(), &oshar, None, st), P::Uncertain);
        let bad = vec![(999, 50), (me, me_st)];
        assert_eq!(walk(me, ok_r, bad, &det, nf, |_| Some(99)), P::Uncertain);
        for (m, stp, s) in [
            (other, pg, &oshar),
            (other, pg, &stale),
            (other, S::Incomplete, &olead),
            (other, S::Incomplete, &oshar),
            (other, S::AccessDenied, &olead),
            (other, S::AccessDenied, &oshar),
        ] {
            assert_eq!(walk(m, stp, ch_m(), s, nf, st), P::Uncertain);
        }
        child.kill_tree().unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap();
    }

    #[test]
    fn classify_with_walk_requires_job_for_daemon_ancestor() {
        let det = Sessions {
            daemon: D::Leads(100),
            shared_before: Vec::new(),
            shared_unknown: false,
            me_start: 1000,
            shared_console_members: Vec::new(),
            shared_console_unknown: false,
            shared_before_started: Vec::new(),
        };
        let direct = ParentChain {
            chain: vec![(100, 1000)],
            stop: S::Root,
        };
        let clr = fleet_proc::AgentsJobCheck::Clear;
        assert_eq!(
            classify_with_walk(
                (200, 2000),
                (100, false, clr, Some(false)),
                &direct,
                &det,
                || true,
                |_| None
            ),
            P::Uncertain
        );
        assert_eq!(
            classify_with_walk(
                (200, 2000),
                (100, true, clr, Some(false)),
                &direct,
                &det,
                || true,
                |_| None
            ),
            P::Agent {
                root: Some(ProcessIdentity {
                    pid: 200,
                    start_time: 2000,
                }),
            }
        );
        let nested = ParentChain {
            chain: vec![(250, 2500), (100, 1000)],
            stop: S::Root,
        };
        assert_eq!(
            classify_with_walk(
                (300, 3000),
                (100, false, clr, Some(false)),
                &nested,
                &det,
                || true,
                |p| (p == 250).then_some(2500),
            ),
            P::Uncertain
        );
        assert_eq!(
            classify_with_walk(
                (300, 3000),
                (100, true, clr, Some(false)),
                &nested,
                &det,
                || true,
                |p| (p == 250).then_some(2500),
            ),
            P::Agent {
                root: Some(ProcessIdentity {
                    pid: 250,
                    start_time: 2500,
                }),
            }
        );
        assert_eq!(
            classify_with_walk(
                (300, 3000),
                (100, true, clr, Some(false)),
                &nested,
                &det,
                || true,
                |_| Some(9999),
            ),
            P::Uncertain
        );
    }

    #[test]
    fn parent_process_attribute_without_job_is_uncertain() {
        use std::ffi::{OsStr, c_void};
        use std::mem::size_of;
        use std::os::windows::ffi::OsStrExt as _;
        use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
        use std::ptr;
        use windows_sys::Win32::Foundation::{HANDLE, HANDLE_FLAG_INHERIT, SetHandleInformation};
        use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
        use windows_sys::Win32::System::JobObjects::IsProcessInJob;
        use windows_sys::Win32::System::Threading::{
            CREATE_NO_WINDOW, CREATE_UNICODE_ENVIRONMENT, CreateProcessW,
            DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT,
            InitializeProcThreadAttributeList, OpenProcess, PROCESS_CREATE_PROCESS,
            PROCESS_INFORMATION, PROCESS_QUERY_LIMITED_INFORMATION, STARTF_USESTDHANDLES,
            STARTUPINFOEXW, STARTUPINFOW, TerminateProcess, UpdateProcThreadAttribute,
            WaitForSingleObject,
        };
        const PROC_THREAD_ATTRIBUTE_PARENT_PROCESS: usize = 0x0002_0000;

        struct AttrListGuard(*mut c_void);
        impl Drop for AttrListGuard {
            fn drop(&mut self) {
                if !self.0.is_null() {
                    // SAFETY: `self.0` was initialized by `InitializeProcThreadAttributeList`.
                    unsafe { DeleteProcThreadAttributeList(self.0) };
                }
            }
        }
        struct ChildGuard(Option<std::io::PipeWriter>, OwnedHandle);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                drop(self.0.take());
                let h = self.1.as_raw_handle().cast();
                // SAFETY: Waits for child exit on stdin EOF, then terminates and reaps if needed.
                unsafe {
                    if WaitForSingleObject(h, 5_000) != 0 {
                        let _ = TerminateProcess(h, 0);
                        let _ = WaitForSingleObject(h, 5_000);
                    }
                }
            }
        }

        let me = std::process::id();
        let me_st = process_start_time(me).unwrap();
        let det = Sessions {
            daemon: D::Leads(me),
            shared_before: Vec::new(),
            shared_unknown: false,
            me_start: me_st,
            shared_console_members: Vec::new(),
            shared_console_unknown: false,
            shared_before_started: Vec::new(),
        };

        // SAFETY: Opens current process with `PROCESS_CREATE_PROCESS` for parent-process attribute.
        let parent_raw_h = unsafe { OpenProcess(PROCESS_CREATE_PROCESS, 0, me) };
        assert!(
            !parent_raw_h.is_null(),
            "open self with PROCESS_CREATE_PROCESS"
        );
        // SAFETY: `parent_raw_h` is non-null and owned.
        let parent_h = unsafe { OwnedHandle::from_raw_handle(parent_raw_h.cast()) };

        let mut list_size = 0usize;
        // SAFETY: Queries required byte size for a single-attribute list.
        unsafe { InitializeProcThreadAttributeList(ptr::null_mut(), 1, 0, &raw mut list_size) };
        assert!(list_size > 0);
        let mut list_buf = vec![0usize; list_size.div_ceil(size_of::<usize>())];
        let list_ptr: *mut c_void = list_buf.as_mut_ptr().cast();
        // SAFETY: `list_buf` is pointer-aligned and at least `list_size` bytes.
        let init_ok =
            unsafe { InitializeProcThreadAttributeList(list_ptr, 1, 0, &raw mut list_size) };
        assert_ne!(init_ok, 0);
        let _attr_guard = AttrListGuard(list_ptr);

        let mut parent_value: HANDLE = parent_h.as_raw_handle().cast();
        // SAFETY: `parent_value` stays live until after `CreateProcessW` returns.
        let update_ok = unsafe {
            UpdateProcThreadAttribute(
                list_ptr,
                0,
                PROC_THREAD_ATTRIBUTE_PARENT_PROCESS,
                (&raw mut parent_value).cast(),
                size_of::<HANDLE>(),
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
        assert_ne!(update_ok, 0);

        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd_w: Vec<u16> =
            OsStr::new(&format!("\"{}\" --exact {HELPER_TEST}", exe.display()))
                .encode_wide()
                .chain(std::iter::once(0))
                .collect();

        let mut env_pairs = vec![format!("{HELPER_ENV}=wait-stdin")];
        if let Ok(sysroot) = std::env::var("SYSTEMROOT") {
            env_pairs.push(format!("SYSTEMROOT={sysroot}"));
        }
        env_pairs.sort_by_key(|entry| entry.to_ascii_uppercase());
        let mut env_block: Vec<u16> = Vec::new();
        for entry in env_pairs {
            env_block.extend(OsStr::new(&entry).encode_wide());
            env_block.push(0);
        }
        env_block.push(0);

        let (stdin_read, stdin_write) = std::io::pipe().unwrap();
        let sr = stdin_read.as_raw_handle().cast();
        // SAFETY: Marks child stdin read end inheritable; write end stays non-inheritable.
        let ok = unsafe { SetHandleInformation(sr, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) };
        assert_ne!(ok, 0);

        let mut si = STARTUPINFOEXW {
            StartupInfo: STARTUPINFOW {
                cb: u32::try_from(size_of::<STARTUPINFOEXW>()).unwrap(),
                dwFlags: STARTF_USESTDHANDLES,
                hStdInput: stdin_read.as_raw_handle().cast(),
                ..Default::default()
            },
            lpAttributeList: list_ptr,
        };
        let mut pi = PROCESS_INFORMATION::default();
        // SAFETY: All pointers and structures remain valid for `CreateProcessW`.
        let ok = unsafe {
            CreateProcessW(
                ptr::null(),
                cmd_w.as_mut_ptr(),
                ptr::null(),
                ptr::null(),
                1,
                EXTENDED_STARTUPINFO_PRESENT | CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT,
                env_block.as_ptr().cast(),
                ptr::null(),
                (&raw mut si).cast(),
                &raw mut pi,
            )
        };
        drop(stdin_read);
        assert_ne!(
            ok,
            0,
            "CreateProcessW failed: {}",
            std::io::Error::last_os_error()
        );
        // SAFETY: `CreateProcessW` succeeded and returned owned process and thread handles.
        let child_h = unsafe { OwnedHandle::from_raw_handle(pi.hProcess.cast()) };
        // SAFETY: `pi.hThread` is owned and closed on drop.
        let _thread_h = unsafe { OwnedHandle::from_raw_handle(pi.hThread.cast()) };
        let _child_guard = ChildGuard(Some(stdin_write), child_h);
        let child_pid = pi.dwProcessId;

        // SAFETY: Opens a query/sync handle for verification.
        let raw_q = unsafe {
            OpenProcess(
                PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE,
                0,
                child_pid,
            )
        };
        assert!(!raw_q.is_null());
        // SAFETY: `raw_q` is non-null and owned.
        let query_h = unsafe { OwnedHandle::from_raw_handle(raw_q.cast()) };

        let job = fleet_proc::create_anonymous_job().unwrap();
        let mut in_job = 0i32;
        // SAFETY: Both handles are valid kernel handles and `in_job` is writable.
        let job_ok = unsafe {
            IsProcessInJob(
                query_h.as_raw_handle().cast(),
                job.as_raw_handle().cast(),
                &raw mut in_job,
            )
        };
        assert_ne!(job_ok, 0);
        assert_eq!(in_job, 0);

        let (_, walked) =
            fleet_proc::walk_parent_chain_from_handle(child_pid, query_h.as_handle(), 16)
                .expect("walk non-job child");
        assert!(walked.chain.contains(&(me, me_st)));

        let no = std::sync::atomic::AtomicBool::new(false);
        let h = query_h.as_handle();
        let class = classify_windows_blocking(Some(child_pid), Some(h), me, Some(false), &det, &no);
        assert_eq!(class, P::Uncertain);
    }

    #[test]
    fn sessions_at_start_treats_untrusted_record_as_unknown() {
        use std::os::windows::io::{AsHandle as _, AsRawHandle as _};
        let tmp = tempfile::tempdir().unwrap();
        let run_dir = tmp.path().join("run");
        crate::server::files::ensure_run_dir(&run_dir).unwrap();
        let run_h = crate::win_fs::open_existing_private_dir(&run_dir).unwrap();
        let rec = run_dir.join(super::SHARED_SESSION_FILE);
        let (me, other, dead) = (std::process::id(), u32::MAX - 7, b"4294967289 1\n");
        let (me_st, my_h, no) = (
            process_start_time(me).unwrap(),
            fleet_core::win_ipc_acl::verify_process_same_user_access(me, 0x0010_1000).unwrap(),
            std::sync::atomic::AtomicBool::new(false),
        );
        let mk_st = || WinStartup(DaemonSession::Leads(other), 1, vec![], false);
        let cls = |s: &Sessions| {
            classify_windows_blocking(Some(me), Some(my_h.as_handle()), other, Some(false), s, &no)
        };
        let check = || {
            let s = sessions_at_start(&run_dir, Some(&run_h), false, mk_st()).unwrap();
            assert!(s.shared_unknown && cls(&s) == PeerClass::Uncertain);
            assert!(rec.symlink_metadata().is_ok());
        };
        let wr_priv = |b: &[u8]| {
            crate::server::files::write_atomic_in_dir(
                &run_h,
                &rec,
                super::SHARED_SESSION_FILE.as_ref(),
                b,
            )
            .unwrap()
        };
        // Valid empty private record is removed and leaves shared_unknown false.
        let _ = wr_priv(dead);
        let ok_s = sessions_at_start(&run_dir, Some(&run_h), false, mk_st()).unwrap();
        assert!(!ok_s.shared_unknown && cls(&ok_s) == PeerClass::Outside && !rec.exists());
        // Private hard-link fails the link-count check and is kept.
        let _ = wr_priv(dead);
        let hl = run_dir.join("shared-hl");
        std::fs::hard_link(&rec, &hl).unwrap();
        check();
        let _ = (std::fs::remove_file(&hl), std::fs::remove_file(&rec));
        // Broken symlink fails loudly if symlink creation is unavailable and is kept.
        std::os::windows::fs::symlink_file(tmp.path().join("missing"), &rec).unwrap();
        check();
        let _ = std::fs::remove_file(&rec);
        let _ = wr_priv(dead);
        let sid = fleet_core::win_ipc_acl::current_user_sid_string().unwrap();
        let sddl = format!("(A;;FA;;;{sid})(A;;FR;;;WD)");
        let weak = fleet_core::win_ipc_acl::OwnerOnlySd::from_dacl_body(&sddl).unwrap();
        let fh = fleet_core::win_fs::open_file_walk_no_follow(&rec, 0x0006_0080, 7).unwrap();
        // SAFETY: `fh` has `WRITE_DAC` and `weak` holds a valid self-relative SD.
        let ok = unsafe {
            windows_sys::Win32::Security::SetKernelObjectSecurity(
                fh.as_raw_handle().cast(),
                4,
                weak.raw_descriptor().cast(),
            )
        };
        assert_ne!(ok, 0);
        drop(fh);
        check();
        let _ = std::fs::remove_file(&rec);
        let ld = format!("{me} {me_st}\n4294967289 1\n");
        for (init, rep) in [(&dead[..], &b"sw-e\n"[..]), (ld.as_bytes(), b"sw-n\n")] {
            let _ = wr_priv(init);
            let s = super::sessions_at_start_with(&run_dir, Some(&run_h), false, mk_st(), || {
                std::fs::remove_file(&rec).unwrap();
                let _ = wr_priv(rep);
            })
            .unwrap();
            assert!(s.shared_unknown && cls(&s) == PeerClass::Uncertain);
            assert_eq!(std::fs::read(&rec).unwrap(), rep);
            let _ = std::fs::remove_file(&rec);
        }
        let sh = WinStartup(DaemonSession::Shares(other), 1, vec![(me, me_st)], false);
        let cr = super::sessions_at_start_with(&run_dir, Some(&run_h), false, sh, || {
            let _ = wr_priv(b"cc\n");
        });
        assert!(cr.is_err() && std::fs::read(&rec).unwrap() == b"cc\n");
    }
}
