//! Machine-wide build slots: at most N heavy builds at once.
//!
//! A slot is a file `slot-<i>` in a directory, held with an exclusive
//! `flock`. The kernel drops the lock when the last descriptor on it closes,
//! so a holder that exits, crashes or is killed (`SIGKILL`) frees its slot at once:
//! no lock file can be stranded by a dead process. A holder writes what it
//! is running into its slot file (pid, start time, directory, subcommand) for
//! [`usage`]; a waiter does the same in `waiting/<pid>`, which it also locks
//! so a stale entry can be told from a live one.
//!
//! fleetd's `cargo` shim is the only taker (ARCHITECTURE section 7, "Agent
//! build guard"); `fleet build-slots` reads [`usage`].

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

/// The build guard's directory under the data root.
pub const DIR: &str = "build-guard";
/// Number of slots the shim takes from (`0` = no limit).
pub const SLOTS_ENV: &str = "FLEET_BUILD_SLOTS";
/// Directory holding the slot files.
pub const SLOT_DIR_ENV: &str = "FLEET_BUILD_SLOT_DIR";
/// Set by the shim for the cargo it runs, so a nested cargo (build scripts,
/// `cargo clippy` running `cargo-clippy`, nextest) does not wait for a
/// second slot while its parent holds one.
pub const HELD_ENV: &str = "FLEET_BUILD_SLOT_HELD";

const WAITING: &str = "waiting";

/// What a slot holder or a waiter is running.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// The shim's pid (the cargo it runs keeps it: the shim execs).
    pub pid: u32,
    /// Unix seconds when it started holding (or waiting).
    pub since: u64,
    /// Its working directory (the agent's worktree).
    pub cwd: String,
    /// The cargo subcommand (`build`, `test`, ...). Never the full command
    /// line: arguments after it can carry secrets.
    pub command: String,
}

impl Entry {
    /// An entry for this process.
    #[must_use]
    pub fn current(command: &str) -> Self {
        Self {
            pid: std::process::id(),
            since: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            cwd: std::env::current_dir()
                .map(|d| d.display().to_string())
                .unwrap_or_default(),
            command: command.to_owned(),
        }
    }
}

/// A held slot (index), with an [`Entry`] for each.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Held {
    /// Slot index.
    pub slot: usize,
    /// Who holds it, when its record could be read.
    #[serde(flatten)]
    pub entry: Option<Entry>,
}

/// What [`usage`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    /// Slot files present (the configured count).
    pub slots: usize,
    /// Slots held right now.
    pub held: Vec<Held>,
    /// Builds waiting for a slot.
    pub waiting: Vec<Entry>,
}

fn slot_path(dir: &Path, slot: usize) -> PathBuf {
    dir.join(format!("slot-{slot}"))
}

fn open_rw(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
}

/// Whether `path` is a build guard's shim directory (`.../build-guard/bin`),
/// this fleet's or another's, which a `cargo` lookup must skip.
#[must_use]
pub fn is_shim_dir(path: &Path) -> bool {
    path.ends_with(Path::new(DIR).join("bin"))
}

/// Whether `file` was locked; `false` when someone else holds it.
fn try_lock(file: &File) -> io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

fn record(mut file: &File, entry: &Entry) -> io::Result<()> {
    file.set_len(0)?;
    file.write_all(&serde_json::to_vec(entry).map_err(io::Error::other)?)
}

/// Takes the first free slot of `slots`, trying from `start` (so takers
/// spread out), without waiting. The returned file holds the lock until it
/// is closed, here or in a process it is handed to (the shim's holder).
///
/// # Errors
///
/// A slot file that cannot be opened or locked for a reason other than
/// being held.
pub fn try_acquire(
    dir: &Path,
    slots: usize,
    start: usize,
    entry: &Entry,
) -> io::Result<Option<(usize, File)>> {
    for i in 0..slots {
        let slot = (start + i) % slots;
        let path = slot_path(dir, slot);
        // A sandboxed agent (Codex `workspace-write`) may only read here: a
        // lock needs no write access, and fleetd created the files.
        let file = open_rw(&path).or_else(|_| File::open(&path))?;
        if try_lock(&file)? {
            // Only for `usage`; a read-only holder is listed without a record.
            let _ = record(&file, entry);
            return Ok(Some((slot, file)));
        }
    }
    Ok(None)
}

/// A waiter's record; removed when dropped.
#[derive(Debug)]
pub struct Waiter {
    path: PathBuf,
    _file: File,
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Records `entry` as waiting for a slot until the [`Waiter`] is dropped.
///
/// # Errors
///
/// The record cannot be created.
pub fn wait_record(dir: &Path, entry: &Entry) -> io::Result<Waiter> {
    let waiting = dir.join(WAITING);
    std::fs::create_dir_all(&waiting)?;
    // Locked before it gets its visible name, so [`usage`] never mistakes a
    // record still being written for a stale one.
    let tmp = waiting.join(format!(".{}", entry.pid));
    let file = open_rw(&tmp)?;
    try_lock(&file)?;
    record(&file, entry)?;
    let path = waiting.join(entry.pid.to_string());
    std::fs::rename(&tmp, &path)?;
    Ok(Waiter { path, _file: file })
}

fn alive(pid: u32) -> bool {
    i32::try_from(pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .is_some_and(|pid| rustix::process::test_kill_process(pid).is_ok())
}

fn read_entry(mut file: &File) -> Option<Entry> {
    let mut text = String::new();
    file.read_to_string(&mut text).ok()?;
    serde_json::from_str(&text).ok()
}

/// The slots in `dir`, which are held and by whom, and who is waiting.
/// Removes the records of waiters that died.
///
/// # Errors
///
/// `dir` cannot be read.
pub fn usage(dir: &Path) -> io::Result<Usage> {
    let mut usage = Usage::default();
    for item in std::fs::read_dir(dir)? {
        let item = item?;
        let name = item.file_name();
        let Some(slot) = name
            .to_str()
            .and_then(|n| n.strip_prefix("slot-"))
            .and_then(|n| n.parse::<usize>().ok())
        else {
            continue;
        };
        usage.slots += 1;
        let file = File::open(item.path())?;
        // A free slot is locked here for an instant; a taker meanwhile just
        // tries the next one.
        if !try_lock(&file)? {
            // A holder that could not write (read-only) leaves the last
            // holder's record: show none rather than a dead process.
            let entry = read_entry(&file).filter(|e| alive(e.pid));
            usage.held.push(Held { slot, entry });
        }
    }
    usage.held.sort_by_key(|h| h.slot);
    let waiting = dir.join(WAITING);
    if let Ok(items) = std::fs::read_dir(&waiting) {
        for item in items.flatten() {
            if item.file_name().to_str().is_none_or(|n| n.starts_with('.')) {
                continue;
            }
            let Ok(file) = File::open(item.path()) else {
                continue;
            };
            if try_lock(&file)? {
                let _ = std::fs::remove_file(item.path());
            } else if let Some(entry) = read_entry(&file) {
                usage.waiting.push(entry);
            }
        }
    }
    usage.waiting.sort_by_key(|e| e.since);
    Ok(usage)
}
