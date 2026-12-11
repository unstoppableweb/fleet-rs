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
//! The classification runs once per connection, before the handshake: at most
//! about 70 small syscalls (`sysctl` / `/proc` reads, `getsid`, `getpgid`;
//! reads only, never a signal, not even a signal-0 probe), each a few
//! microseconds, so it runs inline on the connection task.
//! Every lookup works for any user's process: the person's terminal chain
//! passes through root-owned `login` on macOS.

use fleet_proc::process_start_time;
#[cfg(unix)]
use fleet_proc::{parent_pid, session_id};

use crate::ctx::ProcessIdentity;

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
    /// In the Unix session the daemon only shares (it did not `setsid()`:
    /// started by an agent, or as a shell job), and not its descendant: the
    /// agent that started it or the person's shell, which only a proof can
    /// tell apart (see `handshake::caller_of`).
    SharedSession,
    /// Outside fleetd's tree and Unix session, with every lookup answered, a
    /// live Unix session leader, and the peer's identity unchanged across the
    /// walk.
    Outside,
    /// The daemon could not tell (no peer pid, a lookup failed, the peer
    /// exited or its pid was reused mid-walk, the walk hit its cap, or the
    /// peer's Unix session leader is gone).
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

/// On Windows, determines whether `fleetd` runs detached (leading its own
/// session) or shares a foreground terminal / agent parent tree.
#[cfg(windows)]
pub(crate) fn daemon_session(me: u32) -> DaemonSession {
    let detach = std::env::args_os().skip(1).any(|arg| arg == "--detach");
    let in_agent_session = [
        fleet_core::session_credential::SESSION_CREDENTIAL_ENV,
        fleet_core::session_credential::SESSION_HOME_ENV,
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
    let Some(initial_console) = super::win_pipe::console_process_ids() else {
        return DaemonSession::Unknown;
    };
    if detach && !in_agent_session && initial_console.iter().all(|&pid| pid == me) {
        return DaemonSession::Leads(me);
    }
    let mut last_snap = None;
    let external = collect_external_console_pids(me, || {
        let snap = fleet_proc::ProcessSnapshot::capture()?;
        let console = super::win_pipe::console_process_ids()?;
        let ref_snap = last_snap.insert(snap);
        let chains: Vec<(u32, Vec<u32>)> = console
            .iter()
            .filter(|&&pid| pid != me)
            .map(|&pid| (pid, ref_snap.parent_chain(pid, MAX_WALK)))
            .collect();
        Some((console, chains))
    });
    resolve_windows_daemon_session(
        me,
        detach,
        in_agent_session,
        external.as_deref(),
        || {
            last_snap
                .as_ref()
                .map(|snap| snap.parent_chain(me, MAX_WALK))
        },
        super::win_pipe::process_image_basename,
    )
}

#[cfg(windows)]
fn collect_external_console_pids(
    me: u32,
    mut probe: impl FnMut() -> Option<(Vec<u32>, Vec<(u32, Vec<u32>)>)>,
) -> Option<Vec<u32>> {
    for _ in 0..3 {
        let (console, chains) = probe()?;
        if console.iter().all(|&pid| pid == me) {
            return Some(Vec::new());
        }
        let mut unseen = false;
        let mut external = Vec::new();
        for pid in console {
            if pid == me {
                continue;
            }
            let chain = chains
                .iter()
                .find(|(p, _)| *p == pid)
                .map_or(&[][..], |(_, c)| c.as_slice());
            if chain.is_empty() {
                unseen = true;
            }
            if !chain.contains(&me) {
                external.push(pid);
            }
        }
        if external.is_empty() || !unseen {
            return Some(external);
        }
    }
    None
}

#[cfg(windows)]
fn resolve_windows_daemon_session(
    me: u32,
    detach: bool,
    in_agent_session: bool,
    console: Option<&[u32]>,
    parent_chain: impl FnOnce() -> Option<Vec<u32>>,
    image_basename: impl Fn(u32) -> Option<String>,
) -> DaemonSession {
    let Some(console) = console else {
        return DaemonSession::Unknown;
    };
    let shares_console = console.iter().any(|&pid| pid != me);
    if detach && !in_agent_session && !shares_console {
        return DaemonSession::Leads(me);
    }
    let Some(chain) = parent_chain() else {
        return DaemonSession::Unknown;
    };
    resolve_windows_shared_ancestor(&chain, console, image_basename)
        .map_or(DaemonSession::Unknown, DaemonSession::Shares)
}

/// Selects the shared shell/console ancestor for a non-detached Windows
/// daemon, skipping the `fleet.exe` foreground launcher wrapper so sibling
/// processes in the same terminal shell share the shell/console ancestor.
#[cfg(windows)]
fn resolve_windows_shared_ancestor(
    parent_chain: &[u32],
    console_pids: &[u32],
    image_basename: impl Fn(u32) -> Option<String>,
) -> Option<u32> {
    if !console_pids.is_empty()
        && let Some(&oldest_console) = parent_chain
            .iter()
            .rev()
            .find(|pid| console_pids.contains(pid))
    {
        return Some(oldest_console);
    }
    if parent_chain.len() >= 2 && image_basename(parent_chain[0]).as_deref() == Some("fleet.exe") {
        return Some(parent_chain[1]);
    }
    parent_chain.first().copied()
}

/// Where the daemon stands among Unix sessions, for [`classify`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sessions {
    /// The session this daemon is in.
    pub(crate) daemon: DaemonSession,
    /// Terminal sessions earlier fleetds shared (`fleetd --foreground` as a
    /// shell job) whose leader still lives: agents of those daemons may have
    /// outlived them there, so their members are Uncertain.
    pub(crate) shared_before: Vec<u32>,
    /// The record of those sessions exists but could not be read: which
    /// terminals they were is unknown, so no peer outside fleetd's tree and
    /// session passes for the person until it is repaired.
    pub(crate) shared_unknown: bool,
}

/// File in the run directory recording the terminal sessions daemons shared,
/// one `<sid> <leader start time>` per line.
const SHARED_SESSION_FILE: &str = "shared-session";

/// Works out [`Sessions`] at start, failing closed: every recorded terminal
/// session whose leader may still be the recorded process stays Uncertain,
/// and the session this daemon shares (if it does) is added for the next one.
/// An entry is dropped only when its leader is provably gone or replaced; a
/// line that cannot be parsed is kept as it is, and a record that cannot be
/// read is left alone and makes every would-be person Uncertain
/// ([`Sessions::shared_unknown`]) rather than counting as empty. The record
/// is bounded by the terminals still open, since every start drops the
/// entries whose leader is proven gone ([`shared_record_stays`]); an
/// unreadable state keeps an entry.
pub(crate) fn sessions_at_start(
    run_dir: &std::path::Path,
    daemon: DaemonSession,
) -> std::io::Result<Sessions> {
    let path = run_dir.join(SHARED_SESSION_FILE);
    let text = match std::fs::read(&path) {
        // Lossy, so the readable lines still count; a damaged one makes the
        // record unknown below.
        Ok(bytes) => Some(String::from_utf8_lossy(&bytes).into_owned()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(String::new()),
        Err(error) => {
            tracing::error!(
                %error,
                path = %path.display(),
                "cannot read the shared-session record: until it is readable again (or removed by \
                 the person), no caller outside fleetd's own tree is treated as the person"
            );
            None
        }
    };
    let mut kept: Vec<String> = Vec::new();
    let mut shared_before = Vec::new();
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
            kept.push(line.to_owned());
        }
    }
    if damaged {
        tracing::error!(
            path = %path.display(),
            "the shared-session record has a damaged line: until the person repairs or removes \
             it, no caller outside fleetd's own tree is treated as the person"
        );
    }
    if let DaemonSession::Shares(sid) = daemon {
        // A daemon sharing a terminal's session must leave a record of it,
        // or its agents could later pass for the person: no record, no start.
        let unrecordable = |why: &str| {
            std::io::Error::other(format!(
                "fleetd shares a terminal's Unix session (started as a shell job) and cannot \
                 record it in {} ({why}); start it from its own session instead (without \
                 --foreground, or with `setsid`)",
                path.display()
            ))
        };
        if text.is_none() {
            return Err(unrecordable("the record cannot be read"));
        }
        let Some(started) = process_start_time(sid) else {
            return Err(unrecordable("the session leader's start time is unknown"));
        };
        let sid_text = sid.to_string();
        kept.retain(|line| line.split_whitespace().next() != Some(sid_text.as_str()));
        kept.push(format!("{sid} {started}"));
        write_atomically(&path, &kept).map_err(|error| unrecordable(&error.to_string()))?;
    } else if text.is_some()
        && let Err(error) = write_atomically(&path, &kept)
    {
        // Only pruning failed: every live entry is still in the old record.
        tracing::warn!(%error, path = %path.display(), "cannot rewrite the shared-session record");
    }
    Ok(Sessions {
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
fn write_atomically(path: &std::path::Path, lines: &[String]) -> std::io::Result<()> {
    if lines.is_empty() {
        return match std::fs::remove_file(path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        };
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
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let mut temp = path.as_os_str().to_owned();
        temp.push(format!(".{}.{seq}.tmp", std::process::id()));
        let temp = std::path::PathBuf::from(temp);
        let res = std::fs::write(&temp, text)
            .and_then(|()| super::win_pipe::atomic_replace_file(&temp, path));
        if res.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        res
    }
}

/// Classifies the process with pid `peer` (from `LOCAL_PEERPID` /
/// `SO_PEERCRED`), relative to this daemon's pid `me` and its Unix session.
#[cfg(unix)]
pub(crate) fn classify(peer: Option<u32>, me: u32, sessions: &Sessions) -> PeerClass {
    let daemon = sessions.daemon;
    let Some(peer) = peer.filter(|&pid| pid != 0) else {
        return PeerClass::Uncertain;
    };
    if peer == me {
        return PeerClass::InProcess;
    }
    let Some(started) = process_start_time(peer) else {
        return PeerClass::Uncertain;
    };
    match walk(peer, me) {
        Walk::Reached { root } => {
            if process_start_time(peer) != Some(started)
                || process_start_time(root.pid) != Some(root.start_time)
            {
                return PeerClass::Uncertain;
            }
            return PeerClass::Agent { root: Some(root) };
        }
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

/// Classifies a verified same-user Windows named-pipe peer using one
/// Toolhelp32 [`fleet_proc::ProcessSnapshot`] and `agents_job` membership.
///
/// Blocking: must be called from `tokio::task::spawn_blocking`.
#[cfg(windows)]
pub(crate) fn classify_windows_blocking(
    peer: Option<u32>,
    me: u32,
    in_agents_job: bool,
    sessions: &Sessions,
) -> PeerClass {
    let Some(peer) = peer.filter(|&pid| pid != 0) else {
        return PeerClass::Uncertain;
    };
    if peer == me {
        return PeerClass::InProcess;
    }
    let Some(snapshot) = fleet_proc::ProcessSnapshot::capture() else {
        return PeerClass::Uncertain;
    };
    classify_with_snapshot(Some(peer), me, in_agents_job, &snapshot, sessions)
}

#[cfg(windows)]
fn classify_with_snapshot(
    peer: Option<u32>,
    me: u32,
    in_agents_job: bool,
    snapshot: &fleet_proc::ProcessSnapshot,
    sessions: &Sessions,
) -> PeerClass {
    let Some(peer) = peer.filter(|&pid| pid != 0) else {
        return PeerClass::Uncertain;
    };
    if peer == me {
        return PeerClass::InProcess;
    }
    let Some(started) = process_start_time(peer) else {
        return PeerClass::Uncertain;
    };
    // `parent_chain` enforces `creation_time(parent) <= creation_time(child)`
    // on every hop, stopping cleanly if a parent exited or its PID was reused.
    let chain = snapshot.parent_chain(peer, MAX_WALK);
    if let Some(pos) = chain.iter().position(|&pid| pid == me) {
        let root_pid = if pos == 0 { peer } else { chain[pos - 1] };
        let Some(root_start) = process_start_time(root_pid) else {
            return PeerClass::Uncertain;
        };
        if snapshot.parent_pid(root_pid) != Some(me)
            || process_start_time(peer) != Some(started)
            || process_start_time(root_pid) != Some(root_start)
        {
            return PeerClass::Uncertain;
        }
        return PeerClass::Agent {
            root: Some(ProcessIdentity {
                pid: root_pid,
                start_time: root_start,
            }),
        };
    }
    // Descendant whose intermediate parent exited or whose ancestry exceeds
    // `MAX_WALK`: still contained in the daemon's `agents_job` Job Object.
    if in_agents_job {
        if process_start_time(peer) != Some(started) {
            return PeerClass::Uncertain;
        }
        return PeerClass::Agent { root: None };
    }
    if chain.len() >= MAX_WALK {
        return PeerClass::Uncertain;
    }
    match sessions.daemon {
        DaemonSession::Shares(shared_ancestor)
            if peer == shared_ancestor || chain.contains(&shared_ancestor) =>
        {
            if process_start_time(peer) != Some(started) {
                return PeerClass::Uncertain;
            }
            return PeerClass::SharedSession;
        }
        DaemonSession::Leads(_) | DaemonSession::Shares(_) => {}
        DaemonSession::Unknown => return PeerClass::Uncertain,
    }
    if sessions.shared_unknown
        || sessions
            .shared_before
            .iter()
            .any(|&anc| peer == anc || chain.contains(&anc))
    {
        return PeerClass::Uncertain;
    }
    // Final PID-reuse guard: confirm `peer` is still the same process.
    if process_start_time(peer) != Some(started) {
        return PeerClass::Uncertain;
    }
    PeerClass::Outside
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
    Reached { root: ProcessIdentity },
    /// The chain ended at init without meeting `me`.
    Init,
    /// A lookup failed or the chain was too long.
    Failed,
}

#[cfg(unix)]
fn walk(peer: u32, me: u32) -> Walk {
    let mut current = peer;
    for _ in 0..MAX_WALK {
        let Some(parent) = parent_pid(current) else {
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
        if parent == me {
            let Some(start_time) = process_start_time(current) else {
                return Walk::Failed;
            };
            if parent_pid(current) != Some(me) || process_start_time(current) != Some(start_time) {
                return Walk::Failed;
            }
            return Walk::Reached {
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
    fn a_clean_record_names_its_terminals_and_a_daemon_that_cannot_record_its_own_refuses() {
        let run = tempfile::tempdir().expect("run dir");
        let path = run.path().join(super::SHARED_SESSION_FILE);
        let (leader, child) = detached_session(true);
        let started = fleet_proc::process_start_time(leader).expect("start time");
        std::fs::write(&path, format!("{leader} {started}\n")).expect("write the record");
        let clean = super::sessions_at_start(run.path(), DaemonSession::Leads(u32::MAX));
        // A daemon sharing a session whose record cannot be read must not
        // start: its agents would be forgotten.
        std::fs::remove_file(&path).expect("remove");
        std::fs::create_dir(&path).expect("make the record unreadable as a file");
        let refused = super::sessions_at_start(run.path(), DaemonSession::Shares(leader));
        kill(child);
        kill(leader);
        let clean = clean.expect("sessions");
        assert_eq!(clean.shared_before, vec![leader]);
        assert!(!clean.shared_unknown);
        assert!(refused.is_err());
    }
}

#[cfg(all(test, windows))]
mod win_tests {
    //! Windows caller-classification security boundary tests.

    use std::sync::Arc;
    use std::time::Duration;

    use fleet_proc::{
        ProcessSnapshot, SpawnSpec, StdioMode, Supervisor, SupervisorConfig, process_start_time,
    };

    use super::{
        DaemonSession, PeerClass, SHARED_SESSION_FILE, Sessions, classify_windows_blocking,
        classify_with_snapshot, collect_external_console_pids, limit_for_earlier_run,
        resolve_windows_daemon_session, resolve_windows_shared_ancestor, sessions_at_start,
        shared_record_stays,
    };
    use crate::ctx::ProcessIdentity;
    use crate::server::win_pipe::verify_peer_and_job;

    const HELPER_ENV: &str = "FLEET_DAEMON_PEER_TEST_HELPER";
    const HELPER_TEST: &str = "server::peer::win_tests::win_peer_helper";

    #[test]
    fn win_peer_helper() {
        if std::env::var(HELPER_ENV).as_deref() != Ok("wait-stdin") {
            return;
        }
        let mut buf = Vec::new();
        let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf);
    }

    fn me() -> u32 {
        std::process::id()
    }

    #[expect(clippy::expect_used, reason = "test helper")]
    fn helper_spec() -> SpawnSpec {
        let exe = std::env::current_exe().expect("current_exe");
        SpawnSpec::new(exe)
            .args(["--exact", HELPER_TEST, "--nocapture"])
            .set_env(HELPER_ENV, "wait-stdin")
            .stdout(StdioMode::Null)
    }

    fn detached_sessions() -> Sessions {
        Sessions {
            daemon: DaemonSession::Leads(me()),
            shared_before: Vec::new(),
            shared_unknown: false,
        }
    }

    #[test]
    fn own_pid_and_missing_pid_and_pure_rules() {
        assert_eq!(
            classify_windows_blocking(Some(me()), me(), false, &detached_sessions()),
            PeerClass::InProcess
        );
        assert_eq!(
            classify_windows_blocking(None, me(), false, &detached_sessions()),
            PeerClass::Uncertain
        );
        assert_eq!(
            classify_windows_blocking(Some(0), me(), false, &detached_sessions()),
            PeerClass::Uncertain
        );
        assert_eq!(
            limit_for_earlier_run(PeerClass::Outside, true),
            (PeerClass::Uncertain, true)
        );
        assert_eq!(
            limit_for_earlier_run(PeerClass::SharedSession, true),
            (PeerClass::Uncertain, true)
        );
        assert_eq!(
            limit_for_earlier_run(PeerClass::Agent { root: None }, true),
            (PeerClass::Agent { root: None }, false)
        );
        assert!(!shared_record_stays(Some(false), None, None, 7));
        assert!(!shared_record_stays(Some(true), Some(true), Some(7), 7));
        assert!(shared_record_stays(Some(true), Some(false), Some(7), 7));
        assert!(shared_record_stays(None, None, None, 7));
    }

    #[test]
    fn shared_ancestor_skips_fleet_exe_launcher_wrapper() {
        // Console case: shell (300) -> fleet.exe (200) -> fleetd.exe.
        let chain = [200, 300, 400];
        let console = [100, 200, 300];
        assert_eq!(
            resolve_windows_shared_ancestor(&chain, &console, |_| None),
            Some(300)
        );
        // Headless case: agent (300) -> fleet.exe (200) -> fleetd.exe.
        assert_eq!(
            resolve_windows_shared_ancestor(&chain, &[], |pid| {
                (pid == 200).then(|| "fleet.exe".to_owned())
            }),
            Some(300)
        );
        // Headless direct launch without fleet.exe wrapper: picks direct parent.
        assert_eq!(
            resolve_windows_shared_ancestor(&chain, &[], |pid| {
                (pid == 200).then(|| "pwsh.exe".to_owned())
            }),
            Some(200)
        );
    }

    #[test]
    fn daemon_session_fails_closed_on_indeterminate_console_evidence() {
        let me = 100;
        let chain = || Some(vec![200, 300, 400]);
        let launcher = |pid| (pid == 200).then(|| "fleet.exe".to_owned());

        // Indeterminate console membership (`None`) must fail closed to `Unknown`
        // even when `--detach` is set outside an agent session.
        assert_eq!(
            resolve_windows_daemon_session(me, true, false, None, chain, launcher),
            DaemonSession::Unknown
        );
        assert_eq!(
            resolve_windows_daemon_session(me, false, false, None, chain, launcher),
            DaemonSession::Unknown
        );
        // Solo hidden console (`Some(&[me])`) or verified headless (`Some(&[])`)
        // detached outside an agent session leads its own session.
        assert_eq!(
            resolve_windows_daemon_session(me, true, false, Some(&[me]), chain, launcher),
            DaemonSession::Leads(me)
        );
        assert_eq!(
            resolve_windows_daemon_session(me, true, false, Some(&[]), chain, launcher),
            DaemonSession::Leads(me)
        );
        // Shared console does not lead even with `--detach`.
        assert_eq!(
            resolve_windows_daemon_session(me, true, false, Some(&[me, 300]), chain, launcher),
            DaemonSession::Shares(300)
        );
        // Inside an agent session never leads, even with a solo console.
        assert_eq!(
            resolve_windows_daemon_session(me, true, true, Some(&[me]), chain, launcher),
            DaemonSession::Shares(300)
        );
        // Snapshot failure fails closed to `Unknown`.
        assert_eq!(
            resolve_windows_daemon_session(me, false, false, Some(&[me]), || None, launcher),
            DaemonSession::Unknown
        );
        // Unresolved console peer (`unseen` across all 3 attempts) or `None` probe fails closed.
        let unseen =
            collect_external_console_pids(me, || Some((vec![me, 999], vec![(999, vec![])])));
        assert_eq!(unseen, None);
        assert_eq!(
            resolve_windows_daemon_session(me, true, false, unseen.as_deref(), chain, launcher),
            DaemonSession::Unknown
        );
        assert_eq!(collect_external_console_pids(me, || None), None);
        // Descendant console peer is excluded so detached daemon still leads.
        let desc =
            collect_external_console_pids(me, || Some((vec![me, 500], vec![(500, vec![me])])));
        assert_eq!(desc, Some(Vec::new()));
        assert_eq!(
            resolve_windows_daemon_session(me, true, false, desc.as_deref(), chain, launcher),
            DaemonSession::Leads(me)
        );
    }

    #[tokio::test]
    async fn classifies_child_agents_job_shared_session_and_outside_on_windows() {
        let agents_job = fleet_proc::create_agents_job().expect("create agents_job");
        let sup = Supervisor::with_outer_job(SupervisorConfig::default(), Arc::clone(&agents_job));
        let child = sup.spawn(helper_spec()).expect("spawn child");
        let child_pid = child.pid();
        let child_start = process_start_time(child_pid).expect("child start time");

        let job_clone = Arc::clone(&agents_job);
        let (in_job, _peer_handle) = tokio::task::spawn_blocking(move || {
            verify_peer_and_job(child_pid, Some(job_clone.as_ref()))
        })
        .await
        .expect("join")
        .expect("same-user peer in job");
        assert!(
            in_job,
            "child spawned under outer job must be in agents_job"
        );

        let snap = ProcessSnapshot::capture_async()
            .await
            .expect("capture snapshot");
        // Direct child of `me` -> `Agent { root: Some(...) }`.
        assert_eq!(
            classify_with_snapshot(Some(child_pid), me(), in_job, &snap, &detached_sessions()),
            PeerClass::Agent {
                root: Some(ProcessIdentity {
                    pid: child_pid,
                    start_time: child_start,
                }),
            }
        );

        // Simulated orphan whose ancestor walk misses `me` (different daemon
        // pid) but is still inside `agents_job` -> `Agent { root: None }`.
        assert_eq!(
            classify_with_snapshot(
                Some(child_pid),
                u32::MAX - 1,
                true,
                &snap,
                &detached_sessions()
            ),
            PeerClass::Agent { root: None }
        );

        // Sibling in the same foreground shell (`DaemonSession::Shares(me)`
        // with unrelated daemon pid) -> `SharedSession`.
        let shared = Sessions {
            daemon: DaemonSession::Shares(me()),
            shared_before: Vec::new(),
            shared_unknown: false,
        };
        assert_eq!(
            classify_with_snapshot(Some(child_pid), u32::MAX - 1, false, &snap, &shared),
            PeerClass::SharedSession
        );

        // Unrelated terminal (`DaemonSession::Shares(other)` not in child's
        // ancestor chain) -> `Outside` (`Caller::Person`).
        let other_terminal = Sessions {
            daemon: DaemonSession::Shares(u32::MAX - 2),
            shared_before: Vec::new(),
            shared_unknown: false,
        };
        assert_eq!(
            classify_with_snapshot(Some(child_pid), u32::MAX - 1, false, &snap, &other_terminal),
            PeerClass::Outside
        );

        // Recorded earlier shared ancestor containing child -> `Uncertain`.
        let shared_before = Sessions {
            daemon: DaemonSession::Leads(u32::MAX - 1),
            shared_before: vec![me()],
            shared_unknown: false,
        };
        assert_eq!(
            classify_with_snapshot(Some(child_pid), u32::MAX - 1, false, &snap, &shared_before),
            PeerClass::Uncertain
        );

        // Damaged shared-session record -> fail closed (`Uncertain`).
        let unknown_record = Sessions {
            daemon: DaemonSession::Leads(u32::MAX - 1),
            shared_before: Vec::new(),
            shared_unknown: true,
        };
        assert_eq!(
            classify_with_snapshot(Some(child_pid), u32::MAX - 1, false, &snap, &unknown_record),
            PeerClass::Uncertain
        );

        // Clean shutdown of test child.
        child.kill_tree().expect("kill child");
        let _ = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("child exits");
    }

    #[test]
    fn shared_session_file_keeps_live_drops_gone_and_fails_closed_on_damage() {
        let run = crate::test_tempdir::tempdir().expect("run dir");
        let path = run.path().join(SHARED_SESSION_FILE);
        let live_pid = me();
        let live_start = process_start_time(live_pid).expect("own start time");
        let gone_pid = 0x7fff_fff0_u32;

        std::fs::write(
            &path,
            format!("{live_pid} {live_start}\nnot a valid line\n{gone_pid} 1\n"),
        )
        .expect("write shared-session");
        let sessions =
            sessions_at_start(run.path(), DaemonSession::Leads(live_pid)).expect("sessions");
        assert_eq!(sessions.shared_before, vec![live_pid]);
        assert!(sessions.shared_unknown);
        let kept = std::fs::read_to_string(&path).expect("read kept");
        assert!(kept.contains(&format!("{live_pid} {live_start}")));
        assert!(kept.contains("not a valid line"));
        assert!(!kept.contains(&gone_pid.to_string()));

        // A daemon sharing a session refuses to start if the record cannot be read.
        std::fs::remove_file(&path).expect("remove");
        std::fs::create_dir(&path).expect("replace with dir");
        assert!(sessions_at_start(run.path(), DaemonSession::Shares(live_pid)).is_err());
    }
}
