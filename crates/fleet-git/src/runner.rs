//! `GitRunner`: the single gate every git invocation in fleet passes through.
//!
//! * a global concurrency budget with priority classes,
//! * a per-repository lock for mutating operations,
//! * a fixed, non-interactive environment,
//! * per-call timeouts that kill the process group or Job Object,
//! * counters ([`GitStats`]).

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};

use crate::error::{GitError, render_argv, stderr_excerpt};
use crate::sem::{Permit, PrioritySemaphore};

pub use crate::sem::Priority;

/// Environment variables that would redirect git away from the repository
/// we name; stripped from every spawn.
const SCRUBBED_ENV: &[&str] = &[
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_COMMON_DIR",
    "GIT_PREFIX",
    "GIT_NAMESPACE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
];

/// Static configuration of a [`GitRunner`].
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Git executable.
    pub git_bin: PathBuf,
    /// Maximum concurrently running git processes (global).
    pub max_concurrency: usize,
    /// Timeout applied when a call sets none.
    pub default_timeout: Duration,
    /// Timeout for size-bound calls (checkout, clone, fetch, mirror seeding).
    pub long_timeout: Duration,
    /// Cap on captured stdout; exceeding it fails the call.
    pub max_stdout: usize,
    /// Allow git's filesystem monitor (`core.fsmonitor`). Off by default so
    /// a thousand status calls never spawn a thousand fsmonitor daemons.
    pub fsmonitor: bool,
    /// Pass `-c core.hooksPath=/dev/null` on Unix or `-c core.hooksPath=nul`
    /// on Windows: fleet-driven git operations never run repository hooks.
    pub disable_hooks: bool,
    /// Ignore the system and global git configuration (`GIT_CONFIG_NOSYSTEM=1`,
    /// `GIT_CONFIG_GLOBAL=/dev/null` on Unix or `GIT_CONFIG_GLOBAL=nul` on
    /// Windows). Off by default because credential helpers,
    /// `url.<x>.insteadOf` and proxy/CA settings live there and fetches need
    /// them; tests and hermetic deployments turn it on.
    pub isolate_config: bool,
    /// Extra environment for every spawn (applied last).
    pub extra_env: Vec<(OsString, OsString)>,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        let cpus = std::thread::available_parallelism().map_or(4, std::num::NonZero::get);
        Self {
            git_bin: PathBuf::from("git"),
            max_concurrency: cpus.min(8),
            default_timeout: Duration::from_secs(60),
            long_timeout: Duration::from_secs(3600),
            max_stdout: 128 * 1024 * 1024,
            fsmonitor: false,
            disable_hooks: true,
            isolate_config: false,
            extra_env: Vec::new(),
        }
    }
}

/// One git invocation. Build with [`GitCall::new`] and the chained setters.
#[derive(Debug, Clone)]
pub struct GitCall {
    args: Vec<OsString>,
    git_dir: Option<PathBuf>,
    cwd: Option<PathBuf>,
    priority: Priority,
    timeout: Option<Duration>,
    stdout_limit: Option<usize>,
    stdout_overflow: StdoutOverflow,
    check: bool,
    stdin: Option<Vec<u8>>,
    env: Vec<(OsString, OsString)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdoutOverflow {
    Error,
    NulRecords,
}

impl GitCall {
    /// A call with the given arguments (the part after `git`).
    pub fn new<I, S>(args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<OsString>,
    {
        Self {
            args: args.into_iter().map(Into::into).collect(),
            git_dir: None,
            cwd: None,
            priority: Priority::Background,
            timeout: None,
            stdout_limit: None,
            stdout_overflow: StdoutOverflow::Error,
            check: true,
            stdin: None,
            env: Vec::new(),
        }
    }

    /// Sets an environment variable for this call only (applied after the
    /// runner's fixed environment, before [`RunnerConfig::extra_env`]).
    #[must_use]
    pub fn env(mut self, key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    /// Appends one argument.
    #[must_use]
    pub fn arg(mut self, arg: impl Into<OsString>) -> Self {
        self.args.push(arg.into());
        self
    }

    /// Feeds these bytes to git's stdin (e.g. `update-ref --stdin`).
    #[must_use]
    pub fn stdin(mut self, input: Vec<u8>) -> Self {
        self.stdin = Some(input);
        self
    }

    /// Runs with `--git-dir=<dir>` (a bare mirror).
    #[must_use]
    pub fn git_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.git_dir = Some(dir.into());
        self
    }

    /// Runs with this working directory.
    #[must_use]
    pub fn cwd(mut self, dir: impl Into<PathBuf>) -> Self {
        self.cwd = Some(dir.into());
        self
    }

    /// Scheduling class (default [`Priority::Background`]).
    #[must_use]
    pub const fn priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// Overrides the runner's default timeout.
    #[must_use]
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Sets a smaller stdout limit for this call. Exceeding it returns
    /// [`GitError::OutputTooLarge`], as for the runner's configured limit.
    /// The effective limit is never larger than [`RunnerConfig::max_stdout`].
    #[must_use]
    pub const fn stdout_limit(mut self, limit: usize) -> Self {
        self.stdout_limit = Some(limit);
        self.stdout_overflow = StdoutOverflow::Error;
        self
    }

    /// Bounds stdout to complete NUL-terminated records. If git writes beyond
    /// `limit`, the runner kills the process group and returns the complete
    /// records captured so far with [`GitOutput::stdout_capped`] set. The
    /// effective limit is never larger than [`RunnerConfig::max_stdout`].
    /// This is intended for listings where a bounded prefix is useful and safe
    /// to parse. Dropping the call still uses the runner's process-group guard.
    #[must_use]
    pub const fn stdout_nul_records(mut self, limit: usize) -> Self {
        self.stdout_limit = Some(limit);
        self.stdout_overflow = StdoutOverflow::NulRecords;
        self
    }

    /// When `false`, a non-zero exit is returned as `Ok` with its code
    /// instead of [`GitError::Failed`].
    #[must_use]
    pub const fn check(mut self, check: bool) -> Self {
        self.check = check;
        self
    }
}

/// What a finished git process produced.
#[derive(Debug, Clone)]
pub struct GitOutput {
    /// Exit code (0 for success or a capped NUL-record listing; non-zero codes
    /// are returned when the call used `check(false)`).
    pub code: i32,
    /// Captured stdout.
    pub stdout: Vec<u8>,
    /// Captured stderr (bounded at 1 MiB).
    pub stderr: Vec<u8>,
    /// True when a NUL-record-limited call was terminated after reaching its
    /// stdout limit. The returned stdout ends at the last complete record.
    pub stdout_capped: bool,
}

impl GitOutput {
    /// Stdout as text, lossily decoded.
    #[must_use]
    pub fn stdout_lossy(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(&self.stdout)
    }

    /// Stdout as trimmed text, lossily decoded.
    #[must_use]
    pub fn stdout_trimmed(&self) -> String {
        self.stdout_lossy().trim().to_owned()
    }
}

/// Queue-wait statistics for one priority class.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WaitStats {
    /// Calls that waited for a permit.
    pub count: u64,
    /// Sum of all waits.
    pub total: Duration,
    /// Longest single wait.
    pub max: Duration,
}

impl WaitStats {
    /// Mean wait, or zero when nothing waited.
    #[must_use]
    pub fn mean(&self) -> Duration {
        u32::try_from(self.count).map_or(Duration::ZERO, |n| {
            self.total.checked_div(n).unwrap_or_default()
        })
    }
}

/// Snapshot of runner counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GitStats {
    /// Git processes spawned (successfully started).
    pub spawned_total: u64,
    /// Git processes running right now.
    pub in_flight: u64,
    /// High-water mark of `in_flight`.
    pub peak_in_flight: u64,
    /// Calls that returned an error (any cause).
    pub failed_total: u64,
    /// Calls killed by their timeout.
    pub timed_out_total: u64,
    /// Calls queued for a permit right now, per class.
    pub queued: [usize; 3],
    /// Permit wait statistics per class, indexed by [`Priority::index`].
    pub waits: [WaitStats; 3],
}

impl GitStats {
    /// Wait statistics for one class.
    #[must_use]
    pub const fn wait(&self, p: Priority) -> WaitStats {
        self.waits[p.index()]
    }
}

#[derive(Debug, Default)]
struct Counters {
    spawned: AtomicU64,
    in_flight: AtomicU64,
    peak: AtomicU64,
    failed: AtomicU64,
    timed_out: AtomicU64,
    wait_count: [AtomicU64; 3],
    wait_nanos: [AtomicU64; 3],
    wait_max_nanos: [AtomicU64; 3],
}

#[derive(Debug)]
struct Inner {
    cfg: RunnerConfig,
    sem: Arc<PrioritySemaphore>,
    repo_locks: Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
    counters: Counters,
}

/// Budgeted, prioritised, per-repo-serialised git executor. Cheap to clone.
#[derive(Debug, Clone)]
pub struct GitRunner {
    inner: Arc<Inner>,
}

impl Default for GitRunner {
    fn default() -> Self {
        Self::new(RunnerConfig::default())
    }
}

/// Exclusive right to mutate one repository; see [`GitRunner::lock_repo`].
#[derive(Debug)]
pub struct RepoGuard {
    runner: GitRunner,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

/// Rollback state reported by [`RepoGuard::run_until`].
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct RunCleanup {
    /// Set when exit of a git process that may have started is unconfirmed
    /// after the bounded reap wait.
    pub(crate) reap_pending: bool,
    /// Set once git is spawned (on Windows, once the first `ResumeThread`
    /// call is made for the child).
    pub(crate) may_have_started: bool,
}

impl RepoGuard {
    pub(crate) fn long_timeout(&self) -> Duration {
        self.runner.config().long_timeout
    }

    /// Cancellation terminates git and waits up to 500 ms for exit before
    /// rollback under the same repository lock. When exit is unconfirmed
    /// after termination, a background task waits without the lock and
    /// retains the reap slot. The caller must skip rollback when
    /// `cleanup.reap_pending` is set. `cleanup.may_have_started` becomes true
    /// once git is spawned, on Windows after the first `ResumeThread` call; when a
    /// suspended child stops before any `ResumeThread` call, `reap_pending`
    /// stays clear and `may_have_started` stays false so rollback deletes
    /// only the created branch while leaving the target path untouched.
    pub(crate) async fn run_until(
        &self,
        call: GitCall,
        cancelled: impl Future<Output = ()>,
        cleanup: &mut RunCleanup,
    ) -> Result<GitOutput, GitError> {
        self.runner
            .exec_until(call, true, cancelled, None, cleanup)
            .await
    }

    /// Runs a mutating call while holding the repository lock.
    pub async fn run(&self, call: GitCall) -> Result<GitOutput, GitError> {
        self.runner.exec(call, true).await
    }
}

/// Decrements `in_flight` when the spawn finishes, however it finishes.
struct InFlight<'a>(&'a Counters);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl GitRunner {
    /// Creates a runner.
    #[must_use]
    pub fn new(cfg: RunnerConfig) -> Self {
        let sem = PrioritySemaphore::new(cfg.max_concurrency);
        Self {
            inner: Arc::new(Inner {
                cfg,
                sem,
                repo_locks: Mutex::new(HashMap::new()),
                counters: Counters::default(),
            }),
        }
    }

    /// The runner's configuration.
    #[must_use]
    pub fn config(&self) -> &RunnerConfig {
        &self.inner.cfg
    }

    /// Runs a read-only call (`GIT_OPTIONAL_LOCKS=0`, no repo lock).
    pub async fn run(&self, call: GitCall) -> Result<GitOutput, GitError> {
        self.exec(call, false).await
    }

    const CFG_STDIN_ENV: [(&str, &str); 6] = [
        ("GIT_CONFIG_NOSYSTEM", "1"),
        ("GIT_CONFIG_GLOBAL", ""),
        ("GIT_CONFIG_SYSTEM", ""),
        ("GIT_CONFIG", ""),
        ("GIT_CONFIG_COUNT", "0"),
        ("GIT_CONFIG_PARAMETERS", ""),
    ];

    /// Lists Git config entries from stdin (`--file - --no-includes --null --list`).
    pub async fn list_config_stdin(
        &self,
        bytes: Vec<u8>,
        stdout_limit: usize,
        wait_timeout: Duration,
        call_timeout: Duration,
    ) -> Result<GitOutput, GitError> {
        let call = Self::list_config_stdin_call(bytes, stdout_limit, call_timeout);
        let (p, mut c) = (std::future::pending(), RunCleanup::default());
        self.exec_until(call, false, p, Some(wait_timeout), &mut c)
            .await
    }

    fn list_config_stdin_call(bytes: Vec<u8>, limit: usize, timeout: Duration) -> GitCall {
        let args = ["config", "--file", "-", "--no-includes", "--null", "--list"];
        let mut call = GitCall::new(args).priority(Priority::Interactive);
        call = call.stdin(bytes).stdout_limit(limit).timeout(timeout);
        for (k, v) in Self::CFG_STDIN_ENV {
            call = call.env(k, v);
        }
        let tmp = std::env::temp_dir();
        if tmp.is_dir() {
            let ceil = tmp.parent().unwrap_or(&tmp);
            call = call.env("GIT_CEILING_DIRECTORIES", ceil.as_os_str());
            call = call.cwd(tmp);
        }
        call
    }

    /// Runs a mutating call, serialised with every other mutating call on
    /// the same `repo`. On Windows the lock key normalises verbatim prefixes,
    /// separators, trailing slashes and case; on other platforms it uses the
    /// path as the caller spells it, so callers must use one spelling per
    /// mirror.
    pub async fn run_mut(&self, repo: &Path, call: GitCall) -> Result<GitOutput, GitError> {
        let guard = self.lock_repo(repo).await;
        guard.run(call).await
    }

    /// Runs a mutating call that relies on git's own file locking (ref
    /// locks, `index.lock`) instead of the per-repository lock, and so never
    /// queues behind, nor blocks, [`GitRunner::run_mut`] / [`GitRunner::lock_repo`]
    /// callers. For long network-bound operations such as `fetch`, which would
    /// otherwise stall every interactive `worktree add` for minutes.
    pub async fn run_self_locking(&self, call: GitCall) -> Result<GitOutput, GitError> {
        self.exec(call, true).await
    }

    /// Takes the mutating lock for `repo` so several steps can run as one
    /// critical section. The lock is taken *before* a global permit, so a
    /// call queued behind a busy repo never occupies budget.
    pub async fn lock_repo(&self, repo: &Path) -> RepoGuard {
        let key = repo_lock_key(repo);
        let lock = {
            let mut locks = self.inner.repo_locks.lock();
            if let Some(l) = locks.get(&key) {
                Arc::clone(l)
            } else {
                let l = Arc::new(tokio::sync::Mutex::new(()));
                locks.insert(key, Arc::clone(&l));
                l
            }
        };
        RepoGuard {
            runner: self.clone(),
            _guard: lock.lock_owned().await,
        }
    }

    /// Snapshot of the counters.
    #[must_use]
    pub fn stats(&self) -> GitStats {
        let c = &self.inner.counters;
        let mut waits = [WaitStats::default(); 3];
        for (i, w) in waits.iter_mut().enumerate() {
            *w = WaitStats {
                count: c.wait_count[i].load(Ordering::Relaxed),
                total: Duration::from_nanos(c.wait_nanos[i].load(Ordering::Relaxed)),
                max: Duration::from_nanos(c.wait_max_nanos[i].load(Ordering::Relaxed)),
            };
        }
        GitStats {
            spawned_total: c.spawned.load(Ordering::Relaxed),
            in_flight: c.in_flight.load(Ordering::Relaxed),
            peak_in_flight: c.peak.load(Ordering::Relaxed),
            failed_total: c.failed.load(Ordering::Relaxed),
            timed_out_total: c.timed_out.load(Ordering::Relaxed),
            queued: self.inner.sem.queued(),
            waits,
        }
    }

    async fn exec(&self, call: GitCall, mutating: bool) -> Result<GitOutput, GitError> {
        self.exec_until(
            call,
            mutating,
            std::future::pending(),
            None,
            &mut RunCleanup::default(),
        )
        .await
    }

    async fn exec_until(
        &self,
        call: GitCall,
        mutating: bool,
        cancelled: impl Future<Output = ()>,
        wait_limit: Option<Duration>,
        cleanup: &mut RunCleanup,
    ) -> Result<GitOutput, GitError> {
        // Process execution is cold; keep its buffers/select state out of
        // every caller's future (notably daemon initialization).
        let result =
            Box::pin(self.exec_inner(&call, mutating, cancelled, wait_limit, cleanup)).await;
        if result.is_err() {
            self.inner.counters.failed.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    async fn acquire(&self, priority: Priority) -> Permit {
        let started = Instant::now();
        let permit = self.inner.sem.acquire(priority).await;
        let waited = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let c = &self.inner.counters;
        let i = priority.index();
        c.wait_count[i].fetch_add(1, Ordering::Relaxed);
        c.wait_nanos[i].fetch_add(waited, Ordering::Relaxed);
        c.wait_max_nanos[i].fetch_max(waited, Ordering::Relaxed);
        permit
    }

    fn command(&self, call: &GitCall, mutating: bool) -> Command {
        let cfg = &self.inner.cfg;
        let mut cmd = Command::new(&cfg.git_bin);
        if !cfg.fsmonitor {
            cmd.arg("-c").arg("core.fsmonitor=false");
        }
        if call.priority == Priority::Background {
            // Git reads the index with up to 20 threads. A background scan of
            // many worktrees must leave the processors to the user's work.
            cmd.arg("-c").arg("core.preloadIndex=false");
        }
        if cfg.disable_hooks {
            // Git for Windows recognizes lowercase `nul` (uppercase `NUL` fails
            // with EINVAL in config/hook path checks); Unix uses `/dev/null`.
            #[cfg(windows)]
            cmd.arg("-c").arg("core.hooksPath=nul");
            #[cfg(not(windows))]
            cmd.arg("-c").arg("core.hooksPath=/dev/null");
        }
        #[cfg(windows)]
        cmd.arg("-c").arg("core.longpaths=true");
        if let Some(dir) = &call.git_dir {
            let mut arg = OsString::from("--git-dir=");
            #[cfg(windows)]
            arg.push(crate::strip_verbatim_path(dir));
            #[cfg(not(windows))]
            arg.push(dir);
            cmd.arg(arg);
        }
        cmd.args(&call.args);
        if let Some(cwd) = &call.cwd {
            #[cfg(windows)]
            cmd.current_dir(crate::strip_verbatim_path(cwd));
            #[cfg(not(windows))]
            cmd.current_dir(cwd);
        }
        for var in SCRUBBED_ENV {
            cmd.env_remove(var);
        }
        cmd.env("GIT_TERMINAL_PROMPT", "0")
            .env("GCM_INTERACTIVE", "never")
            .env("GIT_PAGER", "cat")
            .env("GIT_EDITOR", "true")
            .env("LC_ALL", "C");
        if !mutating {
            cmd.env("GIT_OPTIONAL_LOCKS", "0");
        }
        if cfg.isolate_config {
            // Git for Windows recognizes only lowercase "nul" for GIT_CONFIG_GLOBAL (compat/mingw.c).
            #[cfg(windows)]
            let null_cfg = "nul";
            #[cfg(not(windows))]
            let null_cfg = "/dev/null";
            cmd.env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", null_cfg);
        }
        for (k, v) in &call.env {
            #[cfg(windows)]
            let v = if k.to_str().is_some_and(|n| {
                n == "GIT_CEILING_DIRECTORIES"
                    || n == "GIT_ALTERNATE_OBJECT_DIRECTORIES"
                    || matches!(n, "GIT_OBJECT_DIRECTORY" | "GIT_INDEX_FILE")
                    || matches!(n, "GIT_WORK_TREE" | "GIT_DIR" | "GIT_COMMON_DIR")
            }) {
                crate::strip_verbatim_path(Path::new(v)).into_os_string()
            } else {
                v.clone()
            };
            cmd.env(k, v);
        }
        for (k, v) in &cfg.extra_env {
            cmd.env(k, v);
        }
        cmd.stdin(if call.stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        #[cfg(windows)]
        {
            const CREATE_SUSPENDED: u32 = 0x0000_0004;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
            cmd.creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP);
        }
        cmd
    }

    fn argv(call: &GitCall) -> String {
        let mut parts: Vec<&OsStr> = Vec::with_capacity(call.args.len() + 1);
        let dir_arg;
        if let Some(d) = &call.git_dir {
            dir_arg = {
                let mut s = OsString::from("--git-dir=");
                s.push(d);
                s
            };
            parts.push(&dir_arg);
        }
        parts.extend(call.args.iter().map(OsString::as_os_str));
        render_argv(parts)
    }

    async fn exec_inner(
        &self,
        call: &GitCall,
        mutating: bool,
        cancelled: impl Future<Output = ()>,
        wait_limit: Option<Duration>,
        cleanup: &mut RunCleanup,
    ) -> Result<GitOutput, GitError> {
        cleanup.may_have_started = false;
        let cfg = &self.inner.cfg;
        let c = &self.inner.counters;
        let timeout = call.timeout.unwrap_or(cfg.default_timeout);

        tokio::pin!(cancelled);
        let cancellation_error =
            || GitError::io("git call cancelled", std::io::ErrorKind::Interrupted.into());
        let acq = async {
            match wait_limit {
                None => Ok(self.acquire(call.priority).await),
                Some(t) => tokio::time::timeout(t, self.acquire(call.priority))
                    .await
                    .map_err(|_| GitError::Timeout {
                        argv: Self::argv(call),
                        timeout: t,
                    }),
            }
        };
        let _permit = tokio::select! {
            biased;
            () = &mut cancelled => return Err(cancellation_error()),
            permit = acq => permit?,
        };
        let call_deadline = tokio::time::Instant::now().checked_add(timeout);

        let slots = &REAP_SLOTS;
        #[cfg(all(test, unix))]
        let slots = tests::REAP_BUDGET.try_with(|slots| *slots).unwrap_or(slots);
        #[cfg(all(test, windows))]
        let slots = windows_tests::REAP_BUDGET
            .try_with(|slots| *slots)
            .unwrap_or(slots);
        #[cfg(windows)]
        recheck_parked_reaps();
        let slot = slots.try_acquire().map_err(|_| {
            GitError::io(
                "git reap capacity exhausted; retry later",
                std::io::ErrorKind::WouldBlock.into(),
            )
        })?;
        #[cfg(not(windows))]
        let mut child = self
            .command(call, mutating)
            .spawn()
            .map_err(|source| GitError::Spawn {
                argv: Self::argv(call),
                source,
            })?;
        #[cfg(windows)]
        let mut spawned = self
            .spawn_windows_child(
                call,
                mutating,
                slot,
                call_deadline,
                timeout,
                cancelled.as_mut(),
            )
            .await?;
        #[cfg(not(windows))]
        {
            cleanup.may_have_started = true;
            c.spawned.fetch_add(1, Ordering::Relaxed);
        }
        let now = c.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        c.peak.fetch_max(now, Ordering::Relaxed);
        let _in_flight = InFlight(c);
        // Declare the guard after the child so cancellation drops the process
        // group first on Unix. On Windows, `spawned` owns the Job Object, child
        // handle, and reap permit together so dropping the future hands them to
        // background reaping.
        #[cfg(not(windows))]
        let mut group = GroupGuard::new(&child);
        #[cfg(all(test, windows))]
        if let Ok(hook) = windows_tests::BEFORE_RESUME_CHECK_HOOK.try_with(Arc::clone) {
            hook();
        }
        #[cfg(windows)]
        if is_cancelled_now(cancelled.as_mut()).await {
            // Child is still suspended and cannot mutate repository state;
            // background reap retains the reap slot without blocking rollback.
            spawned.kill_tree(&mut false).await;
            return Err(cancellation_error());
        }
        #[cfg(windows)]
        if call_deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            spawned.kill_tree(&mut false).await;
            c.timed_out.fetch_add(1, Ordering::Relaxed);
            let argv = Self::argv(call);
            tracing::warn!(?timeout, "git call timed out; killed");
            tracing::debug!(%argv, "git timeout details");
            return Err(GitError::Timeout { argv, timeout });
        }
        #[cfg(windows)]
        if let Err(source) = spawned.resume_child(&mut cleanup.may_have_started) {
            let mut setup_reap_pending = false;
            let reap_flag = if cleanup.may_have_started {
                &mut cleanup.reap_pending
            } else {
                &mut setup_reap_pending
            };
            spawned.kill_tree(reap_flag).await;
            return Err(GitError::Spawn {
                argv: Self::argv(call),
                source,
            });
        }

        let stdout_limit = call
            .stdout_limit
            .unwrap_or(cfg.max_stdout)
            .min(cfg.max_stdout);
        let driven = {
            #[cfg(windows)]
            let (child, group) = spawned.drive_parts_mut().ok_or_else(|| GitError::Spawn {
                argv: Self::argv(call),
                source: std::io::Error::other("windows git child missing after handoff"),
            })?;
            #[cfg(not(windows))]
            let (child, group) = (&mut child, &group);
            tokio::select! {
                biased;
                () = &mut cancelled => None,
                driven = await_until_deadline(
                    call_deadline,
                    drive(
                        child,
                        group,
                        stdout_limit,
                        call.stdout_overflow,
                        call.stdin.as_deref(),
                    ),
                ) => Some(driven),
            }
        };
        let Some(driven) = driven else {
            #[cfg(windows)]
            spawned.kill_tree(&mut cleanup.reap_pending).await;
            #[cfg(not(windows))]
            group
                .kill_tree(child, slot, &mut cleanup.reap_pending)
                .await;
            return Err(cancellation_error());
        };
        let driven = match driven {
            Ok(r) => r,
            Err(_elapsed) => {
                #[cfg(windows)]
                spawned.kill_tree(&mut cleanup.reap_pending).await;
                #[cfg(not(windows))]
                group
                    .kill_tree(child, slot, &mut cleanup.reap_pending)
                    .await;
                c.timed_out.fetch_add(1, Ordering::Relaxed);
                let argv = Self::argv(call);
                tracing::warn!(?timeout, "git call timed out; killed");
                tracing::debug!(%argv, "git timeout details");
                return Err(GitError::Timeout { argv, timeout });
            }
        };
        let driven = match driven {
            Ok(d) => d,
            Err(source) => {
                #[cfg(windows)]
                spawned.kill_tree(&mut cleanup.reap_pending).await;
                #[cfg(not(windows))]
                group
                    .kill_tree(child, slot, &mut cleanup.reap_pending)
                    .await;
                return Err(GitError::Pipe {
                    argv: Self::argv(call),
                    source,
                });
            }
        };
        let Some(status) = driven.status else {
            #[cfg(windows)]
            spawned.kill_tree(&mut cleanup.reap_pending).await;
            #[cfg(not(windows))]
            group
                .kill_tree(child, slot, &mut cleanup.reap_pending)
                .await;
            return Ok(GitOutput {
                code: 0,
                stdout: driven.stdout,
                stderr: driven.stderr,
                stdout_capped: true,
            });
        };
        #[cfg(windows)]
        spawned.finish_reaped();
        #[cfg(not(windows))]
        group.disarm();
        if driven.stdout_overflow && call.stdout_overflow == StdoutOverflow::Error {
            return Err(GitError::OutputTooLarge {
                argv: Self::argv(call),
                limit: stdout_limit,
            });
        }
        let code = status.code();
        if status.success() || (!call.check && code.is_some()) {
            return Ok(GitOutput {
                code: code.unwrap_or(0),
                stdout: driven.stdout,
                stderr: driven.stderr,
                stdout_capped: false,
            });
        }
        Err(GitError::Failed {
            argv: Self::argv(call),
            code,
            stderr: stderr_excerpt(&driven.stderr),
        })
    }

    /// Spawns a suspended Windows git child and attaches it to a Job Object
    /// without resuming it. Background cleanup retains the reap permit until
    /// child exit while leaving caller rollback unblocked because git never
    /// starts before caller-side resume.
    #[cfg(windows)]
    async fn spawn_windows_child(
        &self,
        call: &GitCall,
        mutating: bool,
        slot: tokio::sync::SemaphorePermit<'static>,
        call_deadline: Option<tokio::time::Instant>,
        timeout: Duration,
        mut cancelled: std::pin::Pin<&mut impl Future<Output = ()>>,
    ) -> Result<WinSpawned, GitError> {
        let c = &self.inner.counters;
        let cancellation_error =
            || GitError::io("git call cancelled", std::io::ErrorKind::Interrupted.into());
        let mut setup_reap_pending = false;
        let setup_state = Arc::new(SetupState::new(slot));
        let mut cancel_guard = SetupCancelGuard::new(Arc::clone(&setup_state));
        let mut spawn_handle = GroupGuard::spawn_and_attach_suspended(
            self.command(call, mutating),
            [call.git_dir.clone(), call.cwd.clone()],
            Arc::clone(&setup_state),
            Some(Arc::clone(&self.inner)),
        );
        let setup_timeout = sleep_until_deadline(call_deadline);
        tokio::pin!(setup_timeout);
        let setup_select = tokio::select! {
            biased;
            () = &mut cancelled => SetupSelect::Stop(SetupStop::Cancelled),
            () = &mut setup_timeout => SetupSelect::Stop(SetupStop::TimedOut),
            outcome = &mut spawn_handle => SetupSelect::Finished(Box::new(outcome)),
        };
        match setup_select {
            SetupSelect::Stop(stop) => {
                if cancel_guard.cancel_before_spawn() {
                    tracing::debug!("windows git setup cancelled before spawn");
                } else {
                    let reap_deadline = tokio::time::Instant::now() + REAP_LIMIT;
                    match tokio::time::timeout_at(reap_deadline, &mut spawn_handle).await {
                        Ok(Ok(Ok(spawned))) => {
                            spawned
                                .kill_tree_until(reap_deadline, &mut setup_reap_pending)
                                .await;
                        }
                        Ok(Ok(Err(
                            WinSpawnError::PostSpawn { child, .. }
                            | WinSpawnError::CancelledPostSpawn { child },
                        ))) => {
                            child
                                .reap_until(reap_deadline, &mut setup_reap_pending)
                                .await;
                        }
                        Ok(
                            Ok(Err(
                                WinSpawnError::Git(_)
                                | WinSpawnError::Spawn(_)
                                | WinSpawnError::CancelledBeforeSpawn,
                            ))
                            | Err(_),
                        ) => {}
                        Err(_elapsed) => {
                            tracing::warn!(
                                "windows git spawn stopped while active, cleaning up in background"
                            );
                            // Detach `spawn_handle`: when `spawn_blocking` finishes (or now if
                            // already done), dropping its `Result` triggers `WinSpawned::drop`
                            // or `PendingReapChild::drop`, routing cleanup through the OS-thread
                            // reaper while holding `slot` until confirmed exit.
                            drop(spawn_handle);
                        }
                    }
                }
                match stop {
                    SetupStop::Cancelled => Err(cancellation_error()),
                    SetupStop::TimedOut => {
                        c.timed_out.fetch_add(1, Ordering::Relaxed);
                        let argv = Self::argv(call);
                        tracing::warn!(?timeout, "git call timed out; killed");
                        tracing::debug!(%argv, "git timeout details");
                        Err(GitError::Timeout { argv, timeout })
                    }
                }
            }
            SetupSelect::Finished(outcome) => {
                cancel_guard.disarm();
                let result = match *outcome {
                    Ok(result) => result,
                    Err(join_err) => Err(WinSpawnError::Spawn(std::io::Error::other(format!(
                        "windows git spawn task failed: {join_err}"
                    )))),
                };
                match result {
                    Ok(spawned) => Ok(spawned),
                    Err(WinSpawnError::Git(err)) => Err(err),
                    Err(WinSpawnError::Spawn(source)) => Err(GitError::Spawn {
                        argv: Self::argv(call),
                        source,
                    }),
                    Err(WinSpawnError::CancelledBeforeSpawn) => Err(cancellation_error()),
                    Err(WinSpawnError::CancelledPostSpawn { child }) => {
                        let deadline = tokio::time::Instant::now() + REAP_LIMIT;
                        child.reap_until(deadline, &mut setup_reap_pending).await;
                        Err(cancellation_error())
                    }
                    Err(WinSpawnError::PostSpawn { child, source }) => {
                        let deadline = tokio::time::Instant::now() + REAP_LIMIT;
                        child.reap_until(deadline, &mut setup_reap_pending).await;
                        Err(GitError::Spawn {
                            argv: Self::argv(call),
                            source,
                        })
                    }
                }
            }
        }
    }
}

async fn await_until_deadline<F: Future>(
    deadline: Option<tokio::time::Instant>,
    future: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, future).await,
        None => Ok(future.await),
    }
}

#[cfg(windows)]
async fn sleep_until_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(windows)]
async fn is_cancelled_now(mut cancelled: std::pin::Pin<&mut impl Future<Output = ()>>) -> bool {
    tokio::task::unconstrained(std::future::poll_fn(|cx| {
        std::task::Poll::Ready(cancelled.as_mut().poll(cx).is_ready())
    }))
    .await
}

fn repo_lock_key(repo: &Path) -> PathBuf {
    crate::path_key(repo)
}

/// Contains each git invocation's process tree and terminates it on timeout,
/// cancellation, bounded-output stop, or dropped future.
///
/// `kill_on_drop` reaches only git's own pid, so helpers it started
/// (`git-remote-https`, `index-pack`, ssh, hooks) would outlive a cancelled
/// call. On Unix the child leads its own process group (`process_group(0)`):
/// dropping while armed sends `SIGKILL` to that group before the leader is
/// reaped (so its pid cannot be reused), and `disarm` clears `pgid` on normal
/// exit. On Windows the child spawns suspended (`CREATE_SUSPENDED |
/// CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP`) and is assigned to a
/// per-invocation Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) on a
/// blocking worker, and the caller resumes its primary thread only after
/// receiving the attached child and Job Object without cancellation. Closing
/// the Job Object handle on drop intentionally ends any surviving descendant
/// helper process on normal exit as well as on timeout, cancellation, pipe
/// error, or dropped future, preventing background helpers from holding
/// checkout directory or repository file locks open on Windows.
struct GroupGuard {
    #[cfg(unix)]
    pgid: Option<rustix::process::Pid>,
    #[cfg(windows)]
    job: crate::win_job::WinJob,
}

#[cfg(windows)]
enum SetupPhase {
    Queued(Option<tokio::sync::SemaphorePermit<'static>>),
    CancelledBeforeSpawn,
    Spawned,
    CancelledAfterSpawn,
}

#[cfg(windows)]
struct SetupState(Mutex<SetupPhase>);

#[cfg(windows)]
impl SetupState {
    fn new(slot: tokio::sync::SemaphorePermit<'static>) -> Self {
        Self(Mutex::new(SetupPhase::Queued(Some(slot))))
    }

    /// Transitions from queued to spawned and hands ownership of the reap
    /// permit to the worker immediately before process creation.
    fn take_slot_for_spawn(&self) -> Option<tokio::sync::SemaphorePermit<'static>> {
        let mut phase = self.0.lock();
        match &mut *phase {
            SetupPhase::Queued(slot) => {
                let taken = slot.take();
                *phase = SetupPhase::Spawned;
                taken
            }
            SetupPhase::CancelledBeforeSpawn
            | SetupPhase::Spawned
            | SetupPhase::CancelledAfterSpawn => None,
        }
    }

    /// Marks setup cancelled and returns true when cancellation occurs before
    /// process creation, releasing the queued reap permit immediately.
    fn request_cancel(&self) -> bool {
        let (before_spawn, released_slot) = {
            let mut phase = self.0.lock();
            match &mut *phase {
                SetupPhase::Queued(slot) => {
                    let taken = slot.take();
                    *phase = SetupPhase::CancelledBeforeSpawn;
                    (true, taken)
                }
                SetupPhase::CancelledBeforeSpawn => (true, None),
                SetupPhase::Spawned => {
                    *phase = SetupPhase::CancelledAfterSpawn;
                    (false, None)
                }
                SetupPhase::CancelledAfterSpawn => (false, None),
            }
        };
        drop(released_slot);
        before_spawn
    }

    fn is_cancelled(&self) -> bool {
        matches!(
            *self.0.lock(),
            SetupPhase::CancelledBeforeSpawn | SetupPhase::CancelledAfterSpawn
        )
    }
}

#[cfg(windows)]
struct SetupCancelGuard {
    state: Arc<SetupState>,
    armed: bool,
}

#[cfg(windows)]
impl SetupCancelGuard {
    const fn new(state: Arc<SetupState>) -> Self {
        Self { state, armed: true }
    }

    fn cancel_before_spawn(&mut self) -> bool {
        self.armed = false;
        self.state.request_cancel()
    }

    const fn disarm(&mut self) {
        self.armed = false;
    }
}

#[cfg(windows)]
impl Drop for SetupCancelGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.state.request_cancel();
        }
    }
}

#[cfg(windows)]
enum SetupStop {
    Cancelled,
    TimedOut,
}

#[cfg(windows)]
enum SetupSelect {
    Stop(SetupStop),
    Finished(Box<Result<Result<WinSpawned, WinSpawnError>, tokio::task::JoinError>>),
}

#[cfg(windows)]
static PARKED_REAPS: Mutex<Vec<(Box<Child>, tokio::sync::SemaphorePermit<'static>)>> =
    Mutex::new(Vec::new());

#[cfg(windows)]
enum WaitOutcome {
    Exited,
    Timeout,
    Error(std::io::Error),
}

#[cfg(windows)]
fn recheck_parked_reaps() {
    PARKED_REAPS
        .lock()
        .retain_mut(|(c, _)| !matches!(c.try_wait(), Ok(Some(_))));
}

/// Reaps a stopped Windows git child on a detached OS thread (`REAP_SLOTS`
/// bounds count). Normal reaps poll `try_wait` until the child exits and drop
/// `slot` immediately; Rust OS threads are detached, so `fleetd` does not wait
/// on them after `main()` returns. If thread spawn or `try_wait` fails, the
/// child and `slot` are parked in `PARKED_REAPS` and reclaimed lazily via
/// `recheck_parked_reaps` on later admissions or reaps.
#[cfg(windows)]
fn spawn_background_reap(
    child: Box<Child>,
    slot: tokio::sync::SemaphorePermit<'static>,
    #[cfg(test)] bg_reap_pause: Option<Arc<windows_tests::BgReapPause>>,
) {
    recheck_parked_reaps();
    let wait_sync = |c: &mut Child,
                     limit: Option<Duration>,
                     #[cfg(test)] fail_wait: Option<&std::sync::atomic::AtomicBool>|
     -> WaitOutcome {
        let (end, mut d) = (limit.map(|l| Instant::now() + l), Duration::from_millis(5));
        loop {
            #[cfg(test)]
            if fail_wait.is_some_and(|f| f.swap(false, Ordering::AcqRel)) {
                return WaitOutcome::Error(std::io::Error::other("forced try_wait error"));
            }
            match c.try_wait() {
                Ok(Some(_)) => return WaitOutcome::Exited,
                Err(err) => return WaitOutcome::Error(err),
                Ok(None) => {}
            }
            let rem = end.map(|t| t.saturating_duration_since(Instant::now()));
            if rem.is_some_and(|r| r.is_zero()) {
                return WaitOutcome::Timeout;
            }
            std::thread::sleep(rem.map_or(d, |r| d.min(r)));
            d = (d * 2).min(Duration::from_millis(100));
        }
    };
    let (pid, cell) = (child.id(), Arc::new(Mutex::new(Some((child, slot)))));
    let worker = Arc::clone(&cell);
    let spawn_thread = || {
        #[cfg(test)]
        if let Some(err) = windows_tests::take_forced_reap_spawn_fail() {
            return Err(err);
        }
        std::thread::Builder::new()
            .name("fleet-git-reap".into())
            .spawn(move || {
                if let Some((mut child, slot)) = worker.lock().take() {
                    #[cfg(test)]
                    if let Some(pause) = bg_reap_pause.as_ref() {
                        pause.wait_release();
                    }
                    match wait_sync(
                        &mut child,
                        None,
                        #[cfg(test)]
                        bg_reap_pause.as_ref().map(|p| &p.fail_try_wait),
                    ) {
                        WaitOutcome::Exited => drop((child, slot)),
                        WaitOutcome::Timeout => PARKED_REAPS.lock().push((child, slot)),
                        WaitOutcome::Error(err) => {
                            tracing::warn!(pid = ?pid, %err, "windows git reaper wait failed");
                            PARKED_REAPS.lock().push((child, slot));
                        }
                    }
                    #[cfg(test)]
                    if let Some(pause) = bg_reap_pause.as_ref() {
                        pause.settled.notify_one();
                    }
                }
            })
    };
    if let Err(err) = spawn_thread()
        && let Some((mut child, slot)) = cell.lock().take()
    {
        match wait_sync(
            &mut child,
            Some(Duration::ZERO),
            #[cfg(test)]
            None,
        ) {
            WaitOutcome::Exited => {
                tracing::warn!(pid = ?pid, reaped = true, %err, "windows git reaper thread spawn failed");
                drop((child, slot));
            }
            out => {
                let wait_err = match out {
                    WaitOutcome::Error(e) => Some(e),
                    WaitOutcome::Timeout | WaitOutcome::Exited => None,
                };
                tracing::warn!(pid = ?pid, reaped = false, ?wait_err, %err, "windows git reaper thread spawn failed");
                PARKED_REAPS.lock().push((child, slot));
            }
        }
    }
}

#[cfg(windows)]
struct PendingReapParts {
    child: Box<Child>,
    slot: tokio::sync::SemaphorePermit<'static>,
    #[cfg(test)]
    bg_reap_pause: Option<Arc<windows_tests::BgReapPause>>,
}

#[cfg(windows)]
struct PendingReapChild {
    inner: Option<PendingReapParts>,
}

#[cfg(windows)]
impl PendingReapChild {
    fn new(
        child: Child,
        slot: tokio::sync::SemaphorePermit<'static>,
        #[cfg(test)] bg_reap_pause: Option<Arc<windows_tests::BgReapPause>>,
    ) -> Self {
        Self::from_parts(PendingReapParts {
            child: Box::new(child),
            slot,
            #[cfg(test)]
            bg_reap_pause,
        })
    }

    const fn from_parts(parts: PendingReapParts) -> Self {
        Self { inner: Some(parts) }
    }

    fn child_id(&self) -> Option<u32> {
        self.inner.as_ref().and_then(|parts| parts.child.id())
    }

    fn raw_handle(&self) -> Option<*mut std::ffi::c_void> {
        self.inner
            .as_ref()
            .and_then(|parts| parts.child.raw_handle())
    }

    fn start_kill(&mut self) {
        if let Some(parts) = self.inner.as_mut() {
            let _ = parts.child.start_kill();
        }
    }

    fn disarm(mut self) {
        let _ = self.inner.take();
    }

    #[cfg(test)]
    fn into_parts(mut self) -> Option<PendingReapParts> {
        self.inner.take()
    }

    fn into_spawned(mut self, group: GroupGuard) -> Option<WinSpawned> {
        self.inner.take().map(|parts| WinSpawned {
            inner: Some(WinSpawnedParts {
                group,
                child: *parts.child,
                slot: parts.slot,
                #[cfg(test)]
                bg_reap_pause: parts.bg_reap_pause,
            }),
        })
    }

    async fn reap_until(mut self, deadline: tokio::time::Instant, reap_pending: &mut bool) {
        let Some(parts) = self.inner.as_mut() else {
            return;
        };
        let reaped = matches!(
            tokio::time::timeout_at(deadline, parts.child.wait()).await,
            Ok(Ok(_))
        );
        if reaped {
            self.disarm();
        } else {
            *reap_pending = true;
            tracing::warn!(
                pid = ?self.child_id(),
                "git child not reaped, waiting in background"
            );
            // Dropping `self` hands the child and reap slot to background reap.
        }
    }
}

#[cfg(windows)]
impl Drop for PendingReapChild {
    fn drop(&mut self) {
        if let Some(mut parts) = self.inner.take() {
            let _ = parts.child.start_kill();
            spawn_background_reap(
                parts.child,
                parts.slot,
                #[cfg(test)]
                parts.bg_reap_pause,
            );
        }
    }
}

#[cfg(windows)]
struct WinSpawnedParts {
    // Field order closes the Job Object before dropping `Child` and `slot`.
    group: GroupGuard,
    child: Child,
    slot: tokio::sync::SemaphorePermit<'static>,
    #[cfg(test)]
    bg_reap_pause: Option<Arc<windows_tests::BgReapPause>>,
}

#[cfg(windows)]
struct WinSpawned {
    inner: Option<WinSpawnedParts>,
}

#[cfg(windows)]
impl WinSpawned {
    #[cfg(test)]
    fn into_parts(mut self) -> Option<WinSpawnedParts> {
        self.inner.take()
    }

    fn drive_parts_mut(&mut self) -> Option<(&mut Child, &GroupGuard)> {
        self.inner
            .as_mut()
            .map(|parts| (&mut parts.child, &parts.group))
    }

    fn resume_child(&self, resumed_any_thread: &mut bool) -> std::io::Result<()> {
        let parts = self
            .inner
            .as_ref()
            .ok_or_else(|| std::io::Error::other("windows git child missing before resume"))?;
        parts.group.resume_child(&parts.child, resumed_any_thread)
    }

    /// Disarms background reaping after `Child::wait` has already completed.
    /// Dropping `parts.group` still closes the `KILL_ON_JOB_CLOSE` Job Object
    /// so surviving helper processes terminate on normal exit.
    fn finish_reaped(mut self) {
        let _ = self.inner.take();
    }

    async fn kill_tree(self, reap_pending: &mut bool) {
        let deadline = tokio::time::Instant::now() + REAP_LIMIT;
        self.kill_tree_until(deadline, reap_pending).await;
    }

    async fn kill_tree_until(mut self, deadline: tokio::time::Instant, reap_pending: &mut bool) {
        let Some(mut parts) = self.inner.take() else {
            return;
        };
        parts.group.terminate_group();
        drop(parts.group);
        let _ = parts.child.start_kill();
        let pending = PendingReapChild::from_parts(PendingReapParts {
            child: Box::new(parts.child),
            slot: parts.slot,
            #[cfg(test)]
            bg_reap_pause: parts.bg_reap_pause,
        });
        pending.reap_until(deadline, reap_pending).await;
    }
}

#[cfg(windows)]
impl Drop for WinSpawned {
    fn drop(&mut self) {
        if let Some(mut parts) = self.inner.take() {
            parts.group.terminate_group();
            drop(parts.group);
            let _ = parts.child.start_kill();
            spawn_background_reap(
                Box::new(parts.child),
                parts.slot,
                #[cfg(test)]
                parts.bg_reap_pause,
            );
        }
    }
}

#[cfg(windows)]
enum WinSpawnError {
    Git(GitError),
    Spawn(std::io::Error),
    CancelledBeforeSpawn,
    CancelledPostSpawn {
        child: PendingReapChild,
    },
    PostSpawn {
        child: PendingReapChild,
        source: std::io::Error,
    },
}

impl GroupGuard {
    #[cfg(not(windows))]
    fn new(child: &Child) -> Self {
        #[cfg(unix)]
        {
            Self {
                pgid: child
                    .id()
                    .and_then(|p| i32::try_from(p).ok())
                    .and_then(rustix::process::Pid::from_raw),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = child;
            Self {}
        }
    }

    #[cfg(windows)]
    fn spawn_and_attach_suspended(
        cmd: Command,
        verify_dirs: [Option<PathBuf>; 2],
        setup_state: Arc<SetupState>,
        inner: Option<Arc<Inner>>,
    ) -> tokio::task::JoinHandle<Result<WinSpawned, WinSpawnError>> {
        #[cfg(test)]
        let dir_verify = windows_tests::DIR_VERIFY_HOOK.try_with(Arc::clone).ok();
        #[cfg(test)]
        let before_spawn = windows_tests::BEFORE_SPAWN_HOOK.try_with(Arc::clone).ok();
        #[cfg(test)]
        let after_attach = windows_tests::AFTER_ATTACH_HOOK.try_with(Arc::clone).ok();
        #[cfg(test)]
        let bg_reap_pause = windows_tests::BG_REAP_PAUSE.try_with(Arc::clone).ok();
        Self::spawn_and_attach_with(
            (cmd, verify_dirs),
            setup_state,
            inner,
            #[cfg(test)]
            dir_verify,
            #[cfg(test)]
            before_spawn,
            #[cfg(test)]
            bg_reap_pause,
            move |handle, pid| {
                let job = crate::win_job::WinJob::attach(handle)?;
                #[cfg(test)]
                if let Some(hook) = after_attach {
                    hook(pid);
                }
                #[cfg(not(test))]
                let _ = pid;
                Ok(job)
            },
        )
    }

    #[cfg(windows)]
    fn spawn_and_attach_with(
        (mut cmd, verify_dirs): (Command, [Option<PathBuf>; 2]),
        setup_state: Arc<SetupState>,
        inner: Option<Arc<Inner>>,
        #[cfg(test)] dir_verify: Option<windows_tests::DirVerifyHook>,
        #[cfg(test)] before_spawn: Option<windows_tests::BeforeSpawnHook>,
        #[cfg(test)] bg_reap_pause: Option<Arc<windows_tests::BgReapPause>>,
        attach: impl FnOnce(
            *mut std::ffi::c_void,
            Option<u32>,
        ) -> std::io::Result<crate::win_job::WinJob>
        + Send
        + 'static,
    ) -> tokio::task::JoinHandle<Result<WinSpawned, WinSpawnError>> {
        tokio::task::spawn_blocking(move || {
            for path in verify_dirs.into_iter().flatten() {
                #[cfg(test)]
                let res = dir_verify.as_ref().map_or_else(
                    || crate::win_path::verified_plain_dir_path(&path).map(|_| ()),
                    |h| h(&path),
                );
                #[cfg(not(test))]
                let res = crate::win_path::verified_plain_dir_path(&path).map(|_| ());
                if let Err(err) = res {
                    return Err(WinSpawnError::Git(err));
                }
            }
            #[cfg(test)]
            if let Some(hook) = before_spawn {
                hook(cmd.as_std());
            }
            let Some(slot) = setup_state.take_slot_for_spawn() else {
                return Err(WinSpawnError::CancelledBeforeSpawn);
            };
            let child = match cmd.spawn() {
                Ok(child) => child,
                Err(source) => {
                    drop(slot);
                    return Err(WinSpawnError::Spawn(source));
                }
            };
            if let Some(inner) = inner {
                inner.counters.spawned.fetch_add(1, Ordering::Relaxed);
            }
            let mut pending = PendingReapChild::new(
                child,
                slot,
                #[cfg(test)]
                bg_reap_pause,
            );
            let pid = pending.child_id();
            let setup = (|| -> std::io::Result<crate::win_job::WinJob> {
                let handle = pending
                    .raw_handle()
                    .ok_or_else(|| std::io::Error::other("git child missing process handle"))?;
                attach(handle, pid)
            })();
            match setup {
                Ok(job) => {
                    if setup_state.is_cancelled() {
                        job.terminate();
                        drop(job);
                        pending.start_kill();
                        return Err(WinSpawnError::CancelledPostSpawn { child: pending });
                    }
                    pending.into_spawned(Self { job }).ok_or_else(|| {
                        WinSpawnError::Spawn(std::io::Error::other(
                            "git child missing after setup handoff",
                        ))
                    })
                }
                Err(source) => {
                    pending.start_kill();
                    Err(WinSpawnError::PostSpawn {
                        child: pending,
                        source,
                    })
                }
            }
        })
    }

    #[cfg(windows)]
    fn resume_child(&self, child: &Child, resumed_any_thread: &mut bool) -> std::io::Result<()> {
        #[cfg(test)]
        if let Ok(hook) = windows_tests::RESUME_HOOK.try_with(Arc::clone) {
            return self.resume_child_with(child, move |handle| hook(handle, resumed_any_thread));
        }
        self.resume_child_with(child, |handle| {
            crate::win_job::resume_suspended_process_tracking(handle, resumed_any_thread)
        })
    }

    #[cfg(windows)]
    fn resume_child_with(
        &self,
        child: &Child,
        resume: impl FnOnce(*mut std::ffi::c_void) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        let _ = &self.job;
        let handle = child
            .raw_handle()
            .ok_or_else(|| std::io::Error::other("git child missing process handle"))?;
        resume(handle)
    }

    #[cfg(unix)]
    fn leader_exited(&self) -> Option<bool> {
        use rustix::process::{WaitId, WaitIdOptions, waitid};
        let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
        loop {
            return match waitid(WaitId::Pid(self.pgid?), options) {
                Err(rustix::io::Errno::INTR) => continue,
                result => result.ok().map(|status| status.is_some()),
            };
        }
    }

    fn terminate_group(&self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid
            && self.leader_exited().is_some()
        {
            #[cfg(test)]
            let _ = tests::STOP_TIME.try_with(|start| {
                if start.get().is_none() {
                    tokio::time::pause();
                    start.set(Some(tokio::time::Instant::now()));
                }
            });
            #[cfg(test)]
            if tests::RECORD_SIGNAL.try_with(|sent| sent.set(true)).is_ok() {
                return;
            }
            // The child leads its own group (`process_group(0)`), so this takes
            // out ssh / remote helpers / hooks it started too. Failure means the
            // group is already gone.
            let _ = rustix::process::kill_process_group(pgid, rustix::process::Signal::KILL);
        }
        #[cfg(windows)]
        self.job.terminate();
    }

    /// Terminates the process group, then kills the child and waits up to
    /// 500 ms to reap it. A background task finishes a delayed reap with only
    /// the reap slot, not the call permit or repository lock.
    #[cfg(not(windows))]
    async fn kill_tree(
        self,
        child: Child,
        slot: tokio::sync::SemaphorePermit<'static>,
        reap_pending: &mut bool,
    ) {
        let deadline = tokio::time::Instant::now() + REAP_LIMIT;
        self.kill_tree_until(child, slot, deadline, reap_pending)
            .await;
    }

    #[cfg(not(windows))]
    async fn kill_tree_until(
        mut self,
        mut child: Child,
        slot: tokio::sync::SemaphorePermit<'static>,
        deadline: tokio::time::Instant,
        reap_pending: &mut bool,
    ) {
        self.terminate_group();
        self.disarm();
        let _ = child.start_kill();
        reap_killed_child(child, slot, deadline, reap_pending).await;
    }

    /// Clears `pgid` on normal exit so `Drop` does not signal the process group.
    #[cfg(not(windows))]
    #[cfg_attr(
        not(unix),
        expect(
            clippy::unused_self,
            reason = "Unix clears pgid on normal exit; other non-Windows targets have no pgid"
        )
    )]
    fn disarm(&mut self) {
        #[cfg(unix)]
        {
            self.pgid = None;
        }
    }
}

#[cfg(not(windows))]
async fn reap_killed_child(
    mut child: Child,
    slot: tokio::sync::SemaphorePermit<'static>,
    deadline: tokio::time::Instant,
    reap_pending: &mut bool,
) {
    let reap = async {
        #[cfg(all(test, unix))]
        if tests::STALL_REAP.try_with(|()| ()).is_ok() {
            std::future::pending::<()>().await;
        }
        child.wait().await
    };
    if !matches!(tokio::time::timeout_at(deadline, reap).await, Ok(Ok(_))) {
        *reap_pending = true;
        tracing::warn!(pid = ?child.id(), "git child not reaped, waiting in background");
        tokio::spawn(async move {
            let _ = child.wait().await;
            drop(slot);
        });
    }
}

#[cfg(unix)]
impl Drop for GroupGuard {
    fn drop(&mut self) {
        self.terminate_group();
    }
}

struct Driven {
    status: Option<std::process::ExitStatus>,
    stdout: Vec<u8>,
    stdout_overflow: bool,
    stderr: Vec<u8>,
}

pub(crate) const STDERR_CAP: usize = 1024 * 1024;
const REAP_LIMIT: Duration = Duration::from_millis(500);
static REAP_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(64);

/// Keeps at most `cap` bytes, reading to EOF unless a bounded-record call
/// signals that the process group must stop.
async fn read_capped<R: AsyncRead + Unpin>(
    mut r: R,
    cap: usize,
    stop_on_overflow: bool,
    buf: &mut Vec<u8>,
) -> std::io::Result<bool> {
    #[cfg(all(test, unix))]
    if cap != STDERR_CAP && tests::FAIL_READ.try_with(|()| ()).is_ok() {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    buf.reserve(cap.min(8 * 1024));
    let mut chunk = vec![0u8; 16 * 1024]; // heap: keeps the future small
    let mut overflow = false;
    loop {
        let n = r.read(&mut chunk).await?;
        if n == 0 {
            return Ok(overflow);
        }
        let room = cap.saturating_sub(buf.len());
        if n > room {
            overflow = true;
        }
        buf.extend_from_slice(&chunk[..n.min(room)]);
        if overflow && stop_on_overflow {
            if let Some(end) = buf.iter().rposition(|&byte| byte == 0).map(|i| i + 1) {
                buf.truncate(end);
            } else {
                buf.clear();
            }
            return Ok(true);
        }
    }
}

/// Drain the pipes before the reap. At the record cap, return the prefix
/// without reaping so the caller can stop the group under one deadline.
async fn drive(
    child: &mut Child,
    group: &GroupGuard,
    max_stdout: usize,
    stdout_overflow: StdoutOverflow,
    input: Option<&[u8]>,
) -> std::io::Result<Driven> {
    let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
        return Err(std::io::Error::other("git pipes were not captured"));
    };
    let mut stdin = child.stdin.take();
    #[cfg(all(test, unix))]
    let mut stdin: Option<Box<dyn tokio::io::AsyncWrite + Send + Unpin>> = if let Ok(capacity) =
        tests::HOLD_STDIN.try_with(|(hold, capacity)| {
            hold.set(stdin.take());
            *capacity
        }) {
        let writer = tokio::io::BufWriter::with_capacity(capacity, tokio::io::duplex(1).0);
        Some(Box::new(writer))
    } else {
        stdin.map(|pipe| Box::new(pipe) as _)
    };
    #[cfg(not(unix))]
    let _ = group;
    let mut output = Vec::new();
    let mut errors = Vec::new();
    let stop_on_overflow = stdout_overflow == StdoutOverflow::NulRecords;
    let overflow = {
        let feed = async {
            if let (Some(mut pipe), Some(bytes)) = (stdin.take(), input)
                && let Err(error) = async {
                    pipe.write_all(bytes).await?;
                    pipe.flush().await
                }
                .await
            {
                if error.kind() != std::io::ErrorKind::BrokenPipe {
                    return Err(error);
                }
                #[cfg(unix)]
                let exited = group.leader_exited() == Some(true);
                #[cfg(not(unix))]
                let exited = child.try_wait()?.is_some();
                if !exited {
                    return Err(error);
                }
            }
            Ok(())
        };
        let read = read_capped(stdout, max_stdout, stop_on_overflow, &mut output);
        let other =
            async { tokio::try_join!(read_capped(stderr, STDERR_CAP, false, &mut errors), feed) };
        tokio::pin!(read, other);
        tokio::select! {
            result = &mut read => {
                let overflow = result?;
                if !overflow || !stop_on_overflow {
                    other.await?;
                }
                overflow
            }
            result = &mut other => {
                result?;
                read.await?
            }
        }
    };
    Ok(Driven {
        status: if overflow && stop_on_overflow {
            None
        } else {
            Some(child.wait().await?)
        },
        stdout: output,
        stdout_overflow: overflow,
        stderr: errors,
    })
}

#[cfg(all(test, unix))]
pub(crate) mod tests {
    use super::*;
    use std::cell::Cell;
    use std::io::ErrorKind;
    use tokio::time::timeout;

    tokio::task_local! {
        pub(crate) static STALL_REAP: ();
        pub(super) static REAP_BUDGET: &'static tokio::sync::Semaphore;
        pub(super) static RECORD_SIGNAL: Cell<bool>;
        pub(super) static STOP_TIME: Cell<Option<tokio::time::Instant>>;
        pub(super) static HOLD_STDIN: (Cell<Option<tokio::process::ChildStdin>>, usize);
        pub(crate) static FAIL_READ: ();
    }

    fn shell() -> GitRunner {
        GitRunner::new(RunnerConfig {
            git_bin: "/bin/sh".into(),
            max_concurrency: 1,
            fsmonitor: true,
            disable_hooks: false,
            ..RunnerConfig::default()
        })
    }

    /// A call for [`shell`]. An interactive call gets no Git setting before its arguments.
    fn script(text: &str) -> GitCall {
        GitCall::new(["-c", text]).priority(Priority::Interactive)
    }

    #[tokio::test]
    async fn capped_listing_keeps_records_with_one_reap_limit() {
        let call = script("printf 'one\\0two\\0partial'; kill -STOP $$").stdout_nul_records(10);
        STOP_TIME
            .scope(Cell::new(None), async {
                let result = RECORD_SIGNAL
                    .scope(Cell::new(false), STALL_REAP.scope((), shell().run(call)))
                    .await;
                let elapsed = STOP_TIME.with(Cell::get).unwrap().elapsed();
                assert!(
                    elapsed <= REAP_LIMIT + Duration::from_millis(5),
                    "{elapsed:?}"
                );
                let output = result.unwrap();
                assert!(output.stdout_capped);
                assert_eq!(output.code, 0);
                assert_eq!(output.stdout, b"one\0two\0");
            })
            .await;
    }

    #[tokio::test]
    async fn detached_reap_holds_capacity_until_completion() {
        static ONE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let runner = shell();
        let call = || script("exit 0");
        REAP_BUDGET
            .scope(&ONE, async {
                tokio::time::pause();
                let result = STALL_REAP
                    .scope((), FAIL_READ.scope((), runner.run(call())))
                    .await;
                tokio::time::resume();
                assert!(matches!(result, Err(GitError::Pipe { .. })));
                let denied = runner.run(call()).await;
                assert!(
                    matches!(denied, Err(GitError::Io { source, .. }) if source.kind() == ErrorKind::WouldBlock)
                );
                assert_eq!(runner.stats().spawned_total, 1);
                let slot = timeout(Duration::from_secs(5), ONE.acquire()).await.unwrap().unwrap();
                drop(slot);
                runner.run(call()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn stalled_reap_releases_repo_and_permit() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        let runner = shell();
        let guard = runner.lock_repo(repo).await;
        let call = script("trap '' TERM; : > ready; kill -STOP $$").cwd(repo);
        let cancel = async {
            while !repo.join("ready").exists() {
                tokio::task::yield_now().await;
            }
        };
        let result = timeout(
            Duration::from_secs(5),
            STALL_REAP.scope(
                (),
                guard.run_until(call, cancel, &mut RunCleanup::default()),
            ),
        )
        .await
        .expect("cleanup must not wait indefinitely");
        assert!(
            matches!(result, Err(GitError::Io { source, .. }) if source.kind() == ErrorKind::Interrupted)
        );
        drop(guard);
        timeout(
            Duration::from_secs(5),
            runner.run_mut(repo, script("exit 0")),
        )
        .await
        .expect("the next call needs both the lock and the permit")
        .unwrap();
    }

    #[tokio::test]
    async fn no_group_signal_after_reap() {
        let mut child = Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .process_group(0)
            .spawn()
            .unwrap();
        let mut group = GroupGuard::new(&child);
        child.wait().await.unwrap();
        let sent = RECORD_SIGNAL
            .scope(Cell::new(false), async {
                group.terminate_group();
                RECORD_SIGNAL.with(Cell::get)
            })
            .await;
        group.disarm();
        assert!(!sent);
    }

    #[tokio::test]
    async fn closed_stdin_of_live_child_is_an_error() {
        let result = run_with_held_stdin(0).await.unwrap();
        assert!(is_broken_pipe(&result));
    }

    #[tokio::test]
    async fn stdin_flush_error_of_live_child_is_reported() {
        let result = run_with_held_stdin(8).await.unwrap();
        assert!(is_broken_pipe(&result));
    }

    async fn run_with_held_stdin(
        buffer_capacity: usize,
    ) -> Result<Result<GitOutput, GitError>, tokio::time::error::Elapsed> {
        let call = script("read -r line").stdin(vec![1]);
        timeout(
            Duration::from_secs(5),
            HOLD_STDIN.scope((Cell::new(None), buffer_capacity), shell().run(call)),
        )
        .await
    }

    fn is_broken_pipe(result: &Result<GitOutput, GitError>) -> bool {
        matches!(result, Err(GitError::Pipe { source, .. }) if source.kind() == ErrorKind::BrokenPipe)
    }

    #[tokio::test]
    async fn read_error_does_not_wait_for_stderr() {
        let call = script("kill -STOP $$");
        let result = timeout(
            Duration::from_secs(5),
            FAIL_READ.scope((), shell().run(call)),
        )
        .await
        .unwrap();
        assert!(
            matches!(result, Err(GitError::Pipe { source, .. }) if source.kind() == ErrorKind::InvalidData)
        );
    }
}

#[cfg(test)]
mod common_tests {
    use super::*;

    #[tokio::test]
    async fn max_duration_timeout_omits_deadline_without_panic() {
        let runner = GitRunner::new(RunnerConfig {
            max_concurrency: 1,
            isolate_config: true,
            ..RunnerConfig::default()
        });
        let out = runner
            .run(GitCall::new(["--version"]).timeout(Duration::MAX))
            .await
            .expect("git --version with Duration::MAX timeout must succeed");
        assert_eq!(out.code, 0);
        assert!(out.stdout_lossy().contains("git version"));
        assert_eq!(runner.stats().spawned_total, 1);
        assert_eq!(runner.stats().in_flight, 0);
        #[cfg(windows)]
        {
            let c = GitCall::new(["status"])
                .cwd(r"\\?\C:\w")
                .env("GIT_CEILING_DIRECTORIES", r"\\?\C:\");
            let cmd = runner.command(&c, false);
            assert_eq!(cmd.as_std().get_current_dir(), Some(Path::new(r"C:\w")));
            let envs = cmd.as_std().get_envs();
            assert!(
                envs.into_iter().any(|(k, v)| {
                    k == "GIT_CEILING_DIRECTORIES" && v == Some(OsStr::new(r"C:\"))
                })
            );
        }
    }

    #[tokio::test]
    async fn list_config_stdin_parses_ignores_env_and_bounds_permit_wait() {
        let r = GitRunner::new(RunnerConfig::default());
        let t = Duration::from_secs(10);
        let (good, bad) = (b"[core]\n\tbare = false\n", b"[core\n\tbare = false\n");
        let ok = r.list_config_stdin(good.to_vec(), 65_536, t, t).await;
        assert_eq!(ok.unwrap().stdout, b"core.bare\nfalse\0");
        let err = r.list_config_stdin(bad.to_vec(), 65_536, t, t).await;
        match err {
            Err(GitError::Failed {
                code: Some(128), ..
            }) => {}
            other => panic!("expected exit 128, got {other:?}"),
        }
        let cmd = r.command(&GitRunner::list_config_stdin_call(vec![], 65_536, t), false);
        let envs: std::collections::HashMap<_, _> = cmd.as_std().get_envs().collect();
        for (k, v) in GitRunner::CFG_STDIN_ENV {
            let got = envs.get(OsStr::new(k)).copied().flatten();
            assert_eq!(got, Some(OsStr::new(v)));
        }
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path();
        std::fs::write(p.join(".gitconfig"), "[core]\n\tworktree = x\n[broken\n").unwrap();
        let tp = p.to_string_lossy();
        let kv = |k: &str, v: &str| (k.into(), v.into());
        let mut extra = vec![kv("GIT_CONFIG_KEY_0", "core.worktree")];
        extra.push(kv("GIT_CONFIG_VALUE_0", "x"));
        extra.extend(["HOME", "USERPROFILE", "XDG_CONFIG_HOME"].map(|k| kv(k, &tp)));
        let busy = GitRunner::new(RunnerConfig {
            extra_env: extra,
            max_concurrency: 1,
            ..Default::default()
        });
        let ok2 = busy.list_config_stdin(good.to_vec(), 65_536, t, t).await;
        assert_eq!(ok2.unwrap().stdout, b"core.bare\nfalse\0");
        let held = busy.acquire(Priority::Interactive).await;
        let (t0, w) = (Instant::now(), Duration::from_millis(60));
        let err = busy.list_config_stdin(Vec::new(), 65_536, w, t).await;
        drop(held);
        assert!(matches!(err, Err(GitError::Timeout { .. })));
        assert!(t0.elapsed() < Duration::from_secs(2));
    }
}

#[cfg(test)]
#[cfg(windows)]
pub(crate) mod windows_tests {
    use super::*;
    use crate::win_job::tests::{open_sync_handle, wait_handle_dead};
    use std::io::ErrorKind;
    use std::os::windows::process::CommandExt as _;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use tokio::time::timeout;

    pub(super) type DirVerifyHook = Arc<dyn Fn(&Path) -> Result<(), GitError> + Send + Sync>;
    pub(crate) type BeforeSpawnHook = Arc<dyn Fn(&std::process::Command) + Send + Sync>;
    pub(crate) type AfterAttachHook = Arc<dyn Fn(Option<u32>) + Send + Sync>;
    pub(super) type BeforeResumeCheckHook = Arc<dyn Fn() + Send + Sync>;
    pub(super) type ResumeHook =
        Arc<dyn Fn(*mut std::ffi::c_void, &mut bool) -> std::io::Result<()> + Send + Sync>;

    #[derive(Default)]
    pub(super) struct BgReapPause {
        pub(super) entered: tokio::sync::Notify,
        pub(super) settled: tokio::sync::Notify,
        pub(super) fail_try_wait: AtomicBool,
        release: (Mutex<bool>, parking_lot::Condvar),
    }

    impl BgReapPause {
        pub(super) fn wait_release(&self) {
            self.entered.notify_one();
            let mut open = self.release.0.lock();
            while !*open {
                self.release.1.wait(&mut open);
            }
        }

        pub(super) fn release(&self) {
            *self.release.0.lock() = true;
            self.release.1.notify_all();
        }
    }

    tokio::task_local! {
        pub(super) static DIR_VERIFY_HOOK: DirVerifyHook;
        pub(crate) static BEFORE_SPAWN_HOOK: BeforeSpawnHook;
        pub(crate) static AFTER_ATTACH_HOOK: AfterAttachHook;
        pub(super) static BEFORE_RESUME_CHECK_HOOK: BeforeResumeCheckHook;
        pub(super) static RESUME_HOOK: ResumeHook;
        pub(crate) static REAP_BUDGET: &'static tokio::sync::Semaphore;
        pub(super) static BG_REAP_PAUSE: Arc<BgReapPause>;
    }

    const CREATE_SUSPENDED: u32 = 0x0000_0004;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    const HELPER_MODE_ENV: &str = "FLEET_GIT_RUNNER_HELPER_MODE";
    const HELPER_PID_FILE_ENV: &str = "FLEET_GIT_RUNNER_PID_FILE";
    const HELPER_RELEASE_FILE_ENV: &str = "FLEET_GIT_RUNNER_RELEASE_FILE";

    fn win_runner(max_concurrency: usize) -> GitRunner {
        GitRunner::new(RunnerConfig {
            max_concurrency,
            isolate_config: true,
            ..RunnerConfig::default()
        })
    }

    fn config_marker_call(marker: &Path, cwd: &Path) -> GitCall {
        GitCall::new(["config", "--file"])
            .arg(marker)
            .arg("fleet.started")
            .arg("true")
            .cwd(cwd)
    }

    fn pause_attach_hook() -> (
        AfterAttachHook,
        tokio::sync::oneshot::Receiver<u32>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (pid_tx, pid_rx) = tokio::sync::oneshot::channel();
        let pid_tx = Arc::new(Mutex::new(Some(pid_tx)));
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(Mutex::new(Some(release_rx)));
        let hook: AfterAttachHook = Arc::new(move |pid| {
            if let (Some(tx), Some(pid)) = (pid_tx.lock().take(), pid) {
                let _ = tx.send(pid);
            }
            if let Some(rx) = release_rx.lock().take() {
                let _ = rx.recv_timeout(Duration::from_secs(10));
            }
        });
        (hook, pid_rx, release_tx)
    }

    fn suspended_self_command() -> std::io::Result<Command> {
        let mut cmd = Command::new(std::env::current_exe()?);
        cmd.args(["--list"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW);
        Ok(cmd)
    }

    fn write_pid_file_atomic(path: &Path, pid: u32) -> std::io::Result<()> {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, format!("{pid}\n"))?;
        std::fs::rename(&tmp, path)
    }

    async fn wait_for_pid_file(path: &Path, limit: Duration) -> Option<u32> {
        timeout(limit, async {
            loop {
                if let Ok(text) = std::fs::read_to_string(path)
                    && let Ok(pid) = text.trim().parse::<u32>()
                {
                    return pid;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .ok()
    }

    fn wait_for_pid_file_blocking(path: &Path, limit: Duration) -> Option<u32> {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if let Ok(text) = std::fs::read_to_string(path)
                && let Ok(pid) = text.trim().parse::<u32>()
            {
                return Some(pid);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    }

    fn git_alias_call(
        mode: &str,
        pid_file: &Path,
        release_file: Option<&Path>,
    ) -> std::io::Result<GitCall> {
        let exe = std::env::current_exe()?;
        let exe_slash = exe.to_string_lossy().replace('\\', "/");
        let alias = format!(
            "alias.run=!\"{exe_slash}\" --exact runner::windows_tests::windows_runner_teardown_and_helper_lifecycle --nocapture >/dev/null 2>&1"
        );
        let mut call = GitCall::new(["-c", &alias, "run"])
            .env(HELPER_MODE_ENV, mode)
            .env(HELPER_PID_FILE_ENV, pid_file);
        if let Some(release) = release_file {
            call = call.env(HELPER_RELEASE_FILE_ENV, release);
        }
        Ok(call)
    }

    #[tokio::test]
    async fn attach_or_resume_failure_terminates_and_reaps_suspended_child() {
        static ONE_RESUME_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let worker_tid = std::thread::current().id();

        // 1. Job assignment failure terminates and reaps the suspended child
        //    on a blocking thread without handing off to resume.
        let setup_state = Arc::new(SetupState::new(REAP_SLOTS.try_acquire().unwrap()));
        let err = timeout(
            Duration::from_secs(5),
            GroupGuard::spawn_and_attach_with(
                (suspended_self_command().unwrap(), [None, None]),
                setup_state,
                None,
                None,
                None,
                None,
                move |_, _| {
                    assert_ne!(
                        std::thread::current().id(),
                        worker_tid,
                        "Windows spawn and attach must execute on a blocking thread"
                    );
                    Err(std::io::Error::new(
                        ErrorKind::PermissionDenied,
                        "attach failed",
                    ))
                },
            ),
        )
        .await
        .expect("attach failure path timed out")
        .expect("attach blocking task panicked")
        .err()
        .expect("attach failure must return Err");
        let WinSpawnError::PostSpawn { child, source } = err else {
            panic!("expected PostSpawn error on attach failure");
        };
        assert_eq!(source.kind(), ErrorKind::PermissionDenied);
        let PendingReapParts {
            mut child, slot, ..
        } = child.into_parts().expect("pending child parts");
        let status = timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("killed child reap timed out")
            .unwrap();
        assert!(!status.success());
        drop(slot);

        // 2. Caller-side resume failure through GitRunner terminates and reaps
        //    the suspended child before returning the error.
        let tmp = tempfile::tempdir().unwrap();
        let resume_marker = tmp.path().join("resumed.cfg");
        let runner = win_runner(1);
        let captured_handle: Arc<Mutex<Option<std::os::windows::io::OwnedHandle>>> =
            Arc::new(Mutex::new(None));
        let attach_captured = Arc::clone(&captured_handle);
        let attach_hook: AfterAttachHook = Arc::new(move |pid| {
            let pid = pid.expect("spawned git child must have pid");
            let handle =
                open_sync_handle(pid).expect("suspended git child must exist after attach");
            assert!(
                !wait_handle_dead(&handle, 0),
                "child must remain suspended before caller resume"
            );
            *attach_captured.lock() = Some(handle);
        });
        let resume_captured = Arc::clone(&captured_handle);
        let resume_hook: ResumeHook = Arc::new(move |_, _| {
            assert_eq!(
                std::thread::current().id(),
                worker_tid,
                "caller-side resume happens after handoff"
            );
            let guard = resume_captured.lock();
            let handle = guard
                .as_ref()
                .expect("attach hook must capture child handle before resume");
            assert!(
                !wait_handle_dead(handle, 0),
                "child must still be suspended when resume fails"
            );
            Err(std::io::Error::other("resume failed"))
        });
        let call = config_marker_call(&resume_marker, tmp.path());
        let err = timeout(
            Duration::from_secs(10),
            REAP_BUDGET.scope(
                &ONE_RESUME_SLOT,
                AFTER_ATTACH_HOOK.scope(
                    attach_hook,
                    RESUME_HOOK.scope(resume_hook, runner.run(call)),
                ),
            ),
        )
        .await
        .expect("resume failure path timed out")
        .expect_err("resume failure must return Err");
        assert!(
            matches!(err, GitError::Spawn { ref source, .. } if source.kind() == ErrorKind::Other),
            "expected Spawn error on resume failure, got {err}"
        );
        let child_handle = captured_handle
            .lock()
            .take()
            .expect("attach hook must record child handle");
        assert!(
            wait_handle_dead(&child_handle, 0),
            "suspended child handle must already be signaled when GitRunner returns resume error"
        );
        assert!(
            !resume_marker.exists(),
            "failed resume must never allow git to create files"
        );
        assert_eq!(runner.stats().in_flight, 0);
        assert_eq!(runner.stats().failed_total, 1);
        assert_eq!(ONE_RESUME_SLOT.available_permits(), 1);
    }

    #[tokio::test]
    async fn cancellation_before_handoff_never_resumes_windows_git_child() {
        let tmp = tempfile::tempdir().unwrap();
        let runner = win_runner(2);

        // 1. Dropping a runner future during blocking spawn/attach cancels the
        //    suspended child without resuming Git to create files.
        let drop_dir = tmp.path().join("drop-mirror");
        std::fs::create_dir_all(&drop_dir).unwrap();
        let drop_marker = drop_dir.join("resumed.cfg");
        let (hook, mut pid_rx, release_tx) = pause_attach_hook();
        let child_handle = {
            let call = config_marker_call(&drop_marker, &drop_dir);
            let run_fut = AFTER_ATTACH_HOOK.scope(hook, runner.run(call));
            tokio::pin!(run_fut);
            let pid = timeout(Duration::from_secs(10), async {
                tokio::select! {
                    biased;
                    res = &mut run_fut => panic!("drop-before-handoff call finished early: {res:?}"),
                    pid = &mut pid_rx => pid.expect("attach hook must report child pid"),
                }
            })
            .await
            .expect("timed out waiting for suspended git child attach");
            let handle = open_sync_handle(pid).expect("suspended git child must exist before drop");
            assert!(
                !wait_handle_dead(&handle, 0),
                "suspended git child exited before future drop"
            );
            handle
        };
        assert!(
            !wait_handle_dead(&child_handle, 250),
            "git child ran or exited while setup was paused before handoff"
        );
        assert!(
            !drop_marker.exists(),
            "git child wrote marker file before handoff"
        );
        let _ = release_tx.send(());
        assert!(
            wait_handle_dead(&child_handle, 5_000),
            "suspended git child survived dropped setup future"
        );
        assert!(
            !drop_marker.exists(),
            "dropped setup future resumed git and wrote marker file"
        );
        std::fs::remove_dir_all(&drop_dir).expect("mirror directory cleanup must succeed");
        assert_eq!(runner.stats().in_flight, 0);

        // 1b. Blocking setup returns the child still suspended so only the
        //     caller can resume it after handoff.
        let unresumed = timeout(
            Duration::from_secs(5),
            GroupGuard::spawn_and_attach_suspended(
                suspended_self_command().unwrap(),
                [None, None],
                Arc::new(SetupState::new(REAP_SLOTS.try_acquire().unwrap())),
                None,
            ),
        )
        .await
        .expect("spawn_and_attach_suspended timed out")
        .expect("spawn_and_attach_suspended panicked")
        .ok()
        .expect("spawn_and_attach_suspended must succeed");
        let WinSpawnedParts {
            group: unresumed_group,
            child: mut unresumed_child,
            slot: unresumed_slot,
            ..
        } = unresumed
            .into_parts()
            .expect("spawn_and_attach_suspended parts");
        let mut resumed_any = false;
        unresumed_group
            .resume_child(&unresumed_child, &mut resumed_any)
            .expect("spawn_and_attach_suspended must return child still suspended");
        assert!(resumed_any);
        let unresumed_status = timeout(Duration::from_secs(5), unresumed_child.wait())
            .await
            .expect("resumed self child timed out")
            .unwrap();
        assert!(unresumed_status.success());
        drop(unresumed_group);
        drop(unresumed_slot);

        // 2. Cancelling RepoGuard::run_until before handoff terminates and reaps
        //    the suspended child before returning so mirror cleanup is safe.
        let cancel_dir = tmp.path().join("cancel-mirror");
        std::fs::create_dir_all(&cancel_dir).unwrap();
        let cancel_marker = cancel_dir.join("resumed.cfg");
        let (hook2, pid_rx2, release_tx2) = pause_attach_hook();
        let guard = runner.lock_repo(&cancel_dir).await;
        let mut cleanup = RunCleanup::default();
        let mut cancel_child_handle = None;
        let call2 = config_marker_call(&cancel_marker, &cancel_dir);
        let cancel_err = timeout(
            Duration::from_secs(10),
            AFTER_ATTACH_HOOK.scope(
                hook2,
                guard.run_until(
                    call2,
                    async {
                        let pid = pid_rx2.await.expect("attach hook must report child pid");
                        let handle = open_sync_handle(pid)
                            .expect("suspended git child must exist before cancel");
                        assert!(
                            !wait_handle_dead(&handle, 0),
                            "suspended git child exited before cancel"
                        );
                        cancel_child_handle = Some(handle);
                        std::thread::spawn(move || {
                            std::thread::sleep(Duration::from_millis(15));
                            let _ = release_tx2.send(());
                        });
                    },
                    &mut cleanup,
                ),
            ),
        )
        .await
        .expect("cancelled setup call timed out")
        .expect_err("cancelled setup call must return Interrupted");
        assert!(
            matches!(cancel_err, GitError::Io { ref source, .. } if source.kind() == ErrorKind::Interrupted),
            "expected Interrupted, got {cancel_err}"
        );
        assert!(
            !cleanup.reap_pending,
            "cancelled suspended git child must reap before return"
        );
        assert!(!cleanup.may_have_started);
        drop(guard);
        assert!(
            wait_handle_dead(
                cancel_child_handle
                    .as_ref()
                    .expect("captured cancelled child handle"),
                0
            ),
            "suspended git child must already be terminated when run_until returns"
        );
        assert!(
            !cancel_marker.exists(),
            "cancelled setup resumed git and wrote marker file"
        );
        std::fs::remove_dir_all(&cancel_dir).expect("mirror directory cleanup must succeed");
        assert_eq!(runner.stats().in_flight, 0);
    }

    #[tokio::test]
    async fn windows_runner_teardown_and_helper_lifecycle() {
        if let Ok(mode) = std::env::var(HELPER_MODE_ENV) {
            if mode == "grandchild" {
                loop {
                    std::thread::park();
                }
            }
            let pid_file = PathBuf::from(std::env::var_os(HELPER_PID_FILE_ENV).unwrap());
            let exe = std::env::current_exe().unwrap();
            let mut grandchild = std::process::Command::new(exe)
                .args([
                    "--exact",
                    "runner::windows_tests::windows_runner_teardown_and_helper_lifecycle",
                    "--nocapture",
                ])
                .env(HELPER_MODE_ENV, "grandchild")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()
                .unwrap();
            write_pid_file_atomic(&pid_file, grandchild.id()).unwrap();
            if mode == "exit_after_release" {
                let release = PathBuf::from(std::env::var_os(HELPER_RELEASE_FILE_ENV).unwrap());
                let deadline = Instant::now() + Duration::from_secs(15);
                while !release.exists() && Instant::now() < deadline {
                    std::thread::yield_now();
                }
                // Intentionally leave the grandchild alive when the helper exits 0
                // so the runner's KILL_ON_JOB_CLOSE handle terminates it.
                let _ = grandchild.try_wait();
                return;
            }
            let _ = grandchild.wait();
            return;
        }

        let tmp = tempfile::tempdir().unwrap();
        let runner = win_runner(2);

        // 1. Timeout terminates the git invocation and its live descendant,
        //    and clears in_flight within bounded time.
        let timeout_pid = tmp.path().join("timeout.pid");
        tokio::time::pause();
        let timeout_task = tokio::spawn({
            let runner = runner.clone();
            let call = git_alias_call("wait", &timeout_pid, None)
                .unwrap()
                .timeout(Duration::from_secs(30));
            async move { runner.run(call).await }
        });
        let pid_path = timeout_pid.clone();
        let pid = tokio::task::spawn_blocking(move || {
            wait_for_pid_file_blocking(&pid_path, Duration::from_secs(15))
        })
        .await
        .expect("timeout readiness waiter panicked")
        .expect("timed out waiting for timeout grandchild pid file");
        let timeout_grandchild =
            open_sync_handle(pid).expect("timeout grandchild must be alive before timeout");
        assert!(
            !wait_handle_dead(&timeout_grandchild, 0),
            "timeout grandchild exited before timeout"
        );
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::time::resume();
        let err = timeout(Duration::from_secs(10), timeout_task)
            .await
            .expect("GitRunner timeout call did not finish")
            .expect("timeout task panicked")
            .expect_err("blocking call must time out");
        assert!(err.is_timeout(), "expected timeout error, got {err}");
        let stats = runner.stats();
        assert_eq!(
            (stats.timed_out_total, stats.failed_total, stats.in_flight),
            (1, 1, 0)
        );
        assert!(
            wait_handle_dead(&timeout_grandchild, 5_000),
            "timed-out grandchild pid {pid} survived job termination"
        );

        // 2. Cancellation via RepoGuard::run_until terminates child and grandchild.
        let cancel_pid = tmp.path().join("cancel.pid");
        let guard = runner.lock_repo(tmp.path()).await;
        let mut cleanup = RunCleanup::default();
        let mut grandchild_handle = None;
        let cancel_err = timeout(
            Duration::from_secs(15),
            guard.run_until(
                git_alias_call("wait", &cancel_pid, None).unwrap(),
                async {
                    let pid = wait_for_pid_file(&cancel_pid, Duration::from_secs(10))
                        .await
                        .expect("timed out waiting for cancel grandchild pid file");
                    let handle = open_sync_handle(pid)
                        .expect("cancel grandchild must be alive before cancellation");
                    assert!(
                        !wait_handle_dead(&handle, 0),
                        "cancel grandchild exited before cancellation"
                    );
                    grandchild_handle = Some(handle);
                },
                &mut cleanup,
            ),
        )
        .await
        .expect("cancelled GitRunner call hung")
        .expect_err("cancelled call must return Interrupted");
        assert!(
            matches!(cancel_err, GitError::Io { ref source, .. } if source.kind() == ErrorKind::Interrupted),
            "expected Interrupted, got {cancel_err}"
        );
        assert!(
            !cleanup.reap_pending,
            "cancelled Windows git child must reap promptly"
        );
        assert!(cleanup.may_have_started);
        drop(guard);
        assert_eq!(runner.stats().in_flight, 0);
        assert!(
            wait_handle_dead(
                grandchild_handle
                    .as_ref()
                    .expect("captured grandchild handle"),
                5_000
            ),
            "grandchild survived cancellation"
        );

        // 3. Dropping an in-flight call future closes the Job Object and terminates descendants.
        let drop_pid = tmp.path().join("drop.pid");
        let dropped_grandchild = {
            let run_fut = runner.run(git_alias_call("wait", &drop_pid, None).unwrap());
            tokio::pin!(run_fut);
            timeout(Duration::from_secs(10), async {
                loop {
                    tokio::select! {
                        biased;
                        res = &mut run_fut => panic!("drop test call finished early: {res:?}"),
                        () = tokio::task::yield_now() => {
                            if let Ok(text) = std::fs::read_to_string(&drop_pid)
                                && let Ok(pid) = text.trim().parse::<u32>()
                            {
                                let handle = open_sync_handle(pid)
                                    .expect("dropped-future grandchild must be alive before drop");
                                assert!(!wait_handle_dead(&handle, 0));
                                break handle;
                            }
                        }
                    }
                }
            })
            .await
            .expect("timed out starting dropped-future helper")
        };
        assert_eq!(runner.stats().in_flight, 0);
        assert!(
            wait_handle_dead(&dropped_grandchild, 5_000),
            "grandchild survived dropped call future"
        );

        // 4. Normal exit closes the KILL_ON_JOB_CLOSE Job Object and ends surviving helpers.
        let normal_pid = tmp.path().join("normal.pid");
        let release_file = tmp.path().join("normal.release");
        let normal_task = tokio::spawn({
            let runner = runner.clone();
            let call =
                git_alias_call("exit_after_release", &normal_pid, Some(&release_file)).unwrap();
            async move { runner.run(call).await }
        });
        let pid = wait_for_pid_file(&normal_pid, Duration::from_secs(10))
            .await
            .expect("timed out waiting for normal-exit grandchild pid file");
        let normal_grandchild =
            open_sync_handle(pid).expect("normal-exit grandchild must be alive before release");
        assert!(!wait_handle_dead(&normal_grandchild, 0));
        std::fs::write(&release_file, b"go").unwrap();
        let output = timeout(Duration::from_secs(10), normal_task)
            .await
            .expect("normal-exit helper task hung")
            .unwrap()
            .expect("normal-exit git call must succeed");
        assert_eq!(output.code, 0);
        assert_eq!(runner.stats().in_flight, 0);
        assert!(
            wait_handle_dead(&normal_grandchild, 5_000),
            "surviving helper grandchild must end when KILL_ON_JOB_CLOSE job closes at normal exit"
        );
    }

    #[tokio::test]
    async fn windows_setup_and_execution_share_one_call_deadline() {
        let tmp = tempfile::tempdir().unwrap();
        let runner = win_runner(2);

        // 1. Setup latency consumes part of the single call deadline; execution
        //    gets only the remaining budget rather than a fresh timeout.
        let shared_pid = tmp.path().join("shared-deadline.pid");
        let (setup_hook, attached_rx, release_tx) = pause_attach_hook();

        tokio::time::pause();
        let call = git_alias_call("wait", &shared_pid, None)
            .unwrap()
            .timeout(Duration::from_secs(20));
        let task = tokio::spawn({
            let runner = runner.clone();
            async move { AFTER_ATTACH_HOOK.scope(setup_hook, runner.run(call)).await }
        });
        let _child_pid = attached_rx
            .await
            .expect("setup hook must signal attached child");
        // Consume 15 s of the 20 s call budget during setup.
        tokio::time::advance(Duration::from_secs(15)).await;
        let _ = release_tx.send(());

        let pid_path = shared_pid.clone();
        let grandchild_pid = tokio::task::spawn_blocking(move || {
            wait_for_pid_file_blocking(&pid_path, Duration::from_secs(15))
        })
        .await
        .expect("grandchild pid waiter panicked")
        .expect("timed out waiting for grandchild pid file");
        let grandchild =
            open_sync_handle(grandchild_pid).expect("grandchild must be alive before deadline");
        assert!(!wait_handle_dead(&grandchild, 0));

        // Advance only the remaining 5 s; a fresh 20 s execution timeout would
        // still have 15 s left and exceed the 3 s wait below.
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::time::resume();
        let err = timeout(Duration::from_secs(3), task)
            .await
            .expect("shared-deadline call must expire at original deadline")
            .expect("shared-deadline task panicked")
            .expect_err("shared-deadline call must return Timeout");
        assert!(err.is_timeout(), "expected Timeout, got {err}");
        assert!(
            wait_handle_dead(&grandchild, 5_000),
            "grandchild survived shared-deadline timeout"
        );
        let stats = runner.stats();
        assert_eq!(
            (stats.timed_out_total, stats.failed_total, stats.in_flight),
            (1, 1, 0)
        );

        // 2. Expiring the deadline during setup cancels and reaps the suspended
        //    child without resuming git.
        let setup_dir = tmp.path().join("setup-timeout");
        std::fs::create_dir_all(&setup_dir).unwrap();
        let marker = setup_dir.join("never-created.cfg");
        let (hook2, pid_rx2, release_tx2) = pause_attach_hook();

        tokio::time::pause();
        let setup_call = config_marker_call(&marker, &setup_dir).timeout(Duration::from_secs(10));
        let setup_task = tokio::spawn({
            let runner = runner.clone();
            async move { AFTER_ATTACH_HOOK.scope(hook2, runner.run(setup_call)).await }
        });
        let pid2 = pid_rx2
            .await
            .expect("setup timeout hook must report child pid");
        let child_handle2 =
            open_sync_handle(pid2).expect("suspended child must exist during setup");
        assert!(!wait_handle_dead(&child_handle2, 0));
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        let _ = release_tx2.send(());
        tokio::time::resume();
        let err2 = timeout(Duration::from_secs(5), setup_task)
            .await
            .expect("setup timeout call did not finish")
            .expect("setup timeout task panicked")
            .expect_err("setup timeout call must return Timeout");
        assert!(err2.is_timeout(), "expected Timeout, got {err2}");
        assert!(
            wait_handle_dead(&child_handle2, 0),
            "suspended child must already be dead after setup timeout"
        );
        assert!(
            !marker.exists(),
            "timed-out setup must never resume git to create files"
        );
        let stats2 = runner.stats();
        assert_eq!(
            (
                stats2.timed_out_total,
                stats2.failed_total,
                stats2.in_flight
            ),
            (2, 2, 0)
        );
    }

    #[tokio::test]
    async fn dropped_windows_setup_future_holds_reap_slot_until_reap() {
        static ONE_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let tmp = tempfile::tempdir().unwrap();
        let marker = tmp.path().join("dropped-slot.cfg");
        let runner = win_runner(2);
        let (hook, mut pid_rx, release_tx) = pause_attach_hook();

        let child_handle = {
            let call = config_marker_call(&marker, tmp.path());
            let fut = REAP_BUDGET.scope(&ONE_SLOT, AFTER_ATTACH_HOOK.scope(hook, runner.run(call)));
            tokio::pin!(fut);
            let pid = timeout(Duration::from_secs(10), async {
                tokio::select! {
                    biased;
                    res = &mut fut => panic!("setup future finished before drop: {res:?}"),
                    pid = &mut pid_rx => pid.expect("attach hook must report child pid"),
                }
            })
            .await
            .expect("timed out waiting for suspended child attach");
            let handle =
                open_sync_handle(pid).expect("suspended child must exist before future drop");
            assert!(!wait_handle_dead(&handle, 0));
            assert_eq!(ONE_SLOT.available_permits(), 0);
            handle
        };

        // Future is dropped while setup worker owns the suspended child: the
        // reap slot must stay occupied until termination and reap finish, and
        // the spawn counter must already include the created child.
        assert_eq!(runner.stats().spawned_total, 1);
        assert_eq!(
            ONE_SLOT.available_permits(),
            0,
            "dropping setup future must not release reap slot while worker owns suspended child"
        );
        let denied = REAP_BUDGET
            .scope(&ONE_SLOT, runner.run(GitCall::new(["--version"])))
            .await;
        assert!(
            matches!(denied, Err(GitError::Io { ref source, .. }) if source.kind() == ErrorKind::WouldBlock),
            "expected WouldBlock while reap slot is held, got {denied:?}"
        );
        assert!(
            !wait_handle_dead(&child_handle, 100),
            "suspended child exited before setup worker release"
        );

        let _ = release_tx.send(());
        let permit = timeout(Duration::from_secs(5), ONE_SLOT.acquire())
            .await
            .expect("reap slot must be released after child reap")
            .unwrap();
        assert!(
            wait_handle_dead(&child_handle, 0),
            "suspended child must already be dead when reap slot is released"
        );
        assert!(
            !marker.exists(),
            "dropped setup future must never resume git"
        );
        assert_eq!(runner.stats().spawned_total, 1);
        drop(permit);

        REAP_BUDGET
            .scope(&ONE_SLOT, runner.run(GitCall::new(["--version"])))
            .await
            .expect("subsequent call must succeed after reap slot release");
        assert_eq!(runner.stats().spawned_total, 2);
    }

    #[tokio::test]
    async fn windows_cancel_at_resume_decision_skips_resume() {
        let tmp = tempfile::tempdir().unwrap();
        let marker = tmp.path().join("cancel-at-resume.cfg");
        let runner = win_runner(1);
        let guard = runner.lock_repo(tmp.path()).await;
        let (mut reply_tx, reply_rx) = tokio::sync::oneshot::channel::<()>();
        let reply_rx = Arc::new(Mutex::new(Some(reply_rx)));
        let child_handle: Arc<Mutex<Option<std::os::windows::io::OwnedHandle>>> =
            Arc::new(Mutex::new(None));
        let attach_handle = Arc::clone(&child_handle);
        let attach_hook: AfterAttachHook = Arc::new(move |pid| {
            let handle = open_sync_handle(pid.expect("spawned git child pid"))
                .expect("suspended git child must exist after attach");
            *attach_handle.lock() = Some(handle);
        });
        let close_rx = Arc::clone(&reply_rx);
        let before_resume_hook: BeforeResumeCheckHook = Arc::new(move || {
            // Exhaust Tokio cooperative budget and close the reply receiver
            // after setup handoff and before the caller-side resume check.
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            loop {
                let (mut tx, rx) = tokio::sync::oneshot::channel::<()>();
                drop(rx);
                if tx.poll_closed(&mut cx).is_pending() {
                    break;
                }
            }
            drop(close_rx.lock().take());
        });
        let resume_called = Arc::new(AtomicBool::new(false));
        let resume_called_flag = Arc::clone(&resume_called);
        let resume_hook: ResumeHook = Arc::new(move |handle, resumed| {
            resume_called_flag.store(true, Ordering::Release);
            crate::win_job::resume_suspended_process_tracking(handle, resumed)
        });
        let call = config_marker_call(&marker, tmp.path());
        let mut cleanup = RunCleanup::default();
        let err = timeout(
            Duration::from_secs(10),
            AFTER_ATTACH_HOOK.scope(
                attach_hook,
                BEFORE_RESUME_CHECK_HOOK.scope(
                    before_resume_hook,
                    RESUME_HOOK.scope(
                        resume_hook,
                        guard.run_until(call, reply_tx.closed(), &mut cleanup),
                    ),
                ),
            ),
        )
        .await
        .expect("cancel at resume decision timed out")
        .expect_err("closed reply at resume decision must return Interrupted");
        assert!(
            matches!(err, GitError::Io { ref source, .. } if source.kind() == ErrorKind::Interrupted),
            "expected Interrupted, got {err}"
        );
        assert!(
            !cleanup.reap_pending,
            "suspended child must reap within limit"
        );
        assert!(!cleanup.may_have_started);
        assert!(
            !resume_called.load(Ordering::Acquire),
            "caller must not resume child after reply closes"
        );
        let handle = child_handle
            .lock()
            .take()
            .expect("attach hook must record child handle");
        assert!(
            wait_handle_dead(&handle, 0),
            "cancelled suspended child must already be dead on return"
        );
        assert!(!marker.exists(), "cancelled child must not write files");
        assert_eq!(runner.stats().spawned_total, 1);
        assert_eq!(runner.stats().in_flight, 0);
    }

    #[test]
    fn windows_background_setup_cleanup_counts_spawned_child() {
        static ONE_BG_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let pause = Arc::new(BgReapPause::default());
        let (runner, handle) = rt.block_on(windows_bg_setup_cleanup_run(
            tmp.path(),
            &ONE_BG_SLOT,
            &pause,
        ));
        rt.shutdown_timeout(Duration::from_secs(5));
        assert_eq!(ONE_BG_SLOT.available_permits(), 0);
        pause.release();
        let end = Instant::now() + Duration::from_secs(5);
        while ONE_BG_SLOT.available_permits() == 0 && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(ONE_BG_SLOT.available_permits() == 1 && wait_handle_dead(&handle, 0));
        assert_eq!(runner.stats().spawned_total, 1);
    }

    async fn windows_bg_setup_cleanup_run(
        dir: &Path,
        slot: &'static tokio::sync::Semaphore,
        pause: &Arc<BgReapPause>,
    ) -> (GitRunner, std::os::windows::io::OwnedHandle) {
        let runner = win_runner(1);
        let (hook, pid_rx, release_tx) = pause_attach_hook();
        let guard = runner.lock_repo(dir).await;
        let mut cleanup = RunCleanup::default();
        let mut child_handle = None;
        let run = guard.run_until(
            GitCall::new(["--version"]).cwd(dir),
            async {
                let pid = pid_rx.await.expect("attach hook must report pid");
                child_handle = Some(open_sync_handle(pid).expect("suspended child must exist"));
            },
            &mut cleanup,
        );
        let scoped = REAP_BUDGET.scope(
            slot,
            BG_REAP_PAUSE.scope(Arc::clone(pause), AFTER_ATTACH_HOOK.scope(hook, run)),
        );
        let err = timeout(Duration::from_secs(10), scoped)
            .await
            .expect("background cleanup handoff timed out")
            .expect_err("cancelled call must return Interrupted");
        assert!(
            matches!(err, GitError::Io { ref source, .. } if source.kind() == ErrorKind::Interrupted),
            "expected Interrupted, got {err}"
        );
        assert!(
            !cleanup.reap_pending,
            "unresumed suspended child must not block caller rollback"
        );
        assert!(!cleanup.may_have_started);
        assert_eq!(
            slot.available_permits(),
            0,
            "background cleanup must retain the reap slot until child exit"
        );
        assert_eq!(
            runner.stats().spawned_total,
            1,
            "spawned child must be counted even when cleanup hands off to background"
        );
        let _ = release_tx.send(());
        timeout(Duration::from_secs(5), pause.entered.notified())
            .await
            .expect("background setup cleanup must enter OS-thread reaper");
        (runner, child_handle.expect("captured child handle"))
    }

    #[tokio::test]
    async fn windows_queued_setup_cancel_releases_reap_slot() {
        static ONE_QUEUED_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let tmp = tempfile::tempdir().unwrap();
        let runner = win_runner(1);
        let (queued_tx, queued_rx) = tokio::sync::oneshot::channel();
        let queued_tx = Arc::new(Mutex::new(Some(queued_tx)));
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(Mutex::new(Some(release_rx)));
        let hook: BeforeSpawnHook = Arc::new(move |_| {
            if let Some(tx) = queued_tx.lock().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = release_rx.lock().take() {
                let _ = rx.recv_timeout(Duration::from_secs(10));
            }
        });
        let guard = runner.lock_repo(tmp.path()).await;
        let mut cleanup = RunCleanup::default();
        let err = timeout(
            Duration::from_secs(5),
            REAP_BUDGET.scope(
                &ONE_QUEUED_SLOT,
                BEFORE_SPAWN_HOOK.scope(
                    hook,
                    guard.run_until(
                        GitCall::new(["--version"]).cwd(tmp.path()),
                        async {
                            queued_rx.await.expect("queued hook must signal");
                            assert_eq!(ONE_QUEUED_SLOT.available_permits(), 0);
                        },
                        &mut cleanup,
                    ),
                ),
            ),
        )
        .await
        .expect("pre-spawn cancel must return promptly")
        .expect_err("cancelled call must return Interrupted");
        assert!(
            matches!(err, GitError::Io { ref source, .. } if source.kind() == ErrorKind::Interrupted),
            "expected Interrupted, got {err}"
        );
        assert!(!cleanup.reap_pending);
        assert!(!cleanup.may_have_started);
        drop(guard);

        // Queued worker is still blocked before spawn: reap permit must already
        // be free so follow-up git calls succeed without WouldBlock.
        assert_eq!(ONE_QUEUED_SLOT.available_permits(), 1);
        let out = REAP_BUDGET
            .scope(
                &ONE_QUEUED_SLOT,
                runner.run(GitCall::new(["--version"]).cwd(tmp.path())),
            )
            .await
            .expect("follow-up call must acquire released reap permit");
        assert_eq!(out.code, 0);
        let _ = release_tx.send(());
        assert_eq!(runner.stats().spawned_total, 1);
        assert_eq!(ONE_QUEUED_SLOT.available_permits(), 1);
    }

    #[tokio::test]
    async fn dropped_windows_future_after_handoff_holds_child_and_reap_slot() {
        static ONE_HANDOFF_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let tmp = tempfile::tempdir().unwrap();
        let pid_file = tmp.path().join("handoff-drop.pid");
        let runner = win_runner(2);
        let pause = Arc::new(BgReapPause::default());
        let child_handle: Arc<Mutex<Option<std::os::windows::io::OwnedHandle>>> =
            Arc::new(Mutex::new(None));
        let attach_handle = Arc::clone(&child_handle);
        let attach_hook: AfterAttachHook = Arc::new(move |pid| {
            let handle = open_sync_handle(pid.expect("spawned git child pid"))
                .expect("spawned git child must exist after attach");
            *attach_handle.lock() = Some(handle);
        });

        let grandchild_handle = {
            let call = git_alias_call("wait", &pid_file, None).unwrap();
            let fut = REAP_BUDGET.scope(
                &ONE_HANDOFF_SLOT,
                BG_REAP_PAUSE.scope(
                    Arc::clone(&pause),
                    AFTER_ATTACH_HOOK.scope(attach_hook, runner.run(call)),
                ),
            );
            tokio::pin!(fut);
            let grandchild_pid = timeout(Duration::from_secs(10), async {
                loop {
                    tokio::select! {
                        biased;
                        res = &mut fut => panic!("post-handoff call finished before drop: {res:?}"),
                        () = tokio::task::yield_now() => {
                            if let Ok(text) = std::fs::read_to_string(&pid_file)
                                && let Ok(pid) = text.trim().parse::<u32>()
                            {
                                break pid;
                            }
                        }
                    }
                }
            })
            .await
            .expect("timed out waiting for resumed helper after handoff");
            let handle = open_sync_handle(grandchild_pid)
                .expect("helper grandchild must be alive after handoff");
            assert!(!wait_handle_dead(&handle, 0));
            assert_eq!(ONE_HANDOFF_SLOT.available_permits(), 0);
            handle
        };

        // Future dropped after handoff while running: drop guard must keep the
        // reap slot occupied until background reap completes.
        assert_eq!(
            ONE_HANDOFF_SLOT.available_permits(),
            0,
            "dropping future after handoff must not release reap slot early"
        );
        timeout(Duration::from_secs(5), pause.entered.notified())
            .await
            .expect("drop guard must hand child and reap slot to background reap");
        assert_eq!(ONE_HANDOFF_SLOT.available_permits(), 0);
        let denied = REAP_BUDGET
            .scope(&ONE_HANDOFF_SLOT, runner.run(GitCall::new(["--version"])))
            .await;
        assert!(
            matches!(denied, Err(GitError::Io { ref source, .. }) if source.kind() == ErrorKind::WouldBlock),
            "expected WouldBlock while background reap holds permit, got {denied:?}"
        );

        pause.release();
        let permit = timeout(Duration::from_secs(5), ONE_HANDOFF_SLOT.acquire())
            .await
            .expect("background reap must release reap slot after child exit")
            .unwrap();
        let child_handle = child_handle
            .lock()
            .take()
            .expect("attach hook must record git child handle");
        assert!(
            wait_handle_dead(&child_handle, 0),
            "git child must already be dead when reap slot is released"
        );
        assert!(
            wait_handle_dead(&grandchild_handle, 5_000),
            "helper grandchild must terminate with Job Object on drop"
        );
        drop(permit);

        REAP_BUDGET
            .scope(&ONE_HANDOFF_SLOT, runner.run(GitCall::new(["--version"])))
            .await
            .expect("subsequent call must succeed after background reap completes");
    }

    thread_local! {
        static FORCE_REAP_SPAWN_FAIL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    pub(super) fn take_forced_reap_spawn_fail() -> Option<std::io::Error> {
        FORCE_REAP_SPAWN_FAIL
            .with(|f| f.replace(false))
            .then(|| std::io::Error::new(ErrorKind::WouldBlock, "forced spawn failure"))
    }

    #[test]
    fn background_reap_thread_survives_tokio_runtime_shutdown() {
        static SHUTDOWN_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (job, handle) = rt.block_on(async {
            let c = suspended_self_command().unwrap().spawn().unwrap();
            let job = crate::win_job::WinJob::attach(c.raw_handle().unwrap()).unwrap();
            let h = open_sync_handle(c.id().unwrap()).unwrap();
            spawn_background_reap(Box::new(c), SHUTDOWN_SLOT.try_acquire().unwrap(), None);
            (job, h)
        });
        rt.shutdown_timeout(Duration::from_secs(5));
        assert!(!wait_handle_dead(&handle, 0) && SHUTDOWN_SLOT.available_permits() == 0);
        drop(job);
        let end = Instant::now() + Duration::from_secs(5);
        while SHUTDOWN_SLOT.available_permits() == 0 && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(SHUTDOWN_SLOT.available_permits() == 1 && wait_handle_dead(&handle, 0));
    }

    #[tokio::test]
    async fn background_reap_spawn_failure_parks_and_reclaims_permit_after_exit() {
        static SPAWN_FAIL_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let runner = win_runner(1);
        let c = suspended_self_command().unwrap().spawn().unwrap();
        let job = crate::win_job::WinJob::attach(c.raw_handle().unwrap()).unwrap();
        let handle = open_sync_handle(c.id().unwrap()).unwrap();
        let started = Instant::now();
        FORCE_REAP_SPAWN_FAIL.with(|f| f.set(true));
        spawn_background_reap(Box::new(c), SPAWN_FAIL_SLOT.try_acquire().unwrap(), None);
        assert!(started.elapsed() < Duration::from_millis(500));
        assert_eq!(SPAWN_FAIL_SLOT.available_permits(), 0);
        assert!(!wait_handle_dead(&handle, 0));
        let busy = REAP_BUDGET
            .scope(&SPAWN_FAIL_SLOT, runner.run(GitCall::new(["--version"])))
            .await
            .unwrap_err();
        assert!(
            matches!(busy, GitError::Io { ref source, .. } if source.kind() == ErrorKind::WouldBlock),
            "expected WouldBlock while parked child is alive, got {busy}"
        );
        drop(job);
        assert!(wait_handle_dead(&handle, 5_000));
        let out = REAP_BUDGET
            .scope(&SPAWN_FAIL_SLOT, runner.run(GitCall::new(["--version"])))
            .await
            .unwrap();
        assert_eq!(out.code, 0);
        assert_eq!(SPAWN_FAIL_SLOT.available_permits(), 1);
    }

    #[tokio::test]
    async fn background_reap_try_wait_error_parks_and_reclaims_on_admission() {
        static WAIT_ERR_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let runner = win_runner(1);
        let c = suspended_self_command().unwrap().spawn().unwrap();
        let job = crate::win_job::WinJob::attach(c.raw_handle().unwrap()).unwrap();
        let handle = open_sync_handle(c.id().unwrap()).unwrap();
        let pause = Arc::new(BgReapPause::default());
        pause.fail_try_wait.store(true, Ordering::Release);
        pause.release();
        spawn_background_reap(
            Box::new(c),
            WAIT_ERR_SLOT.try_acquire().unwrap(),
            Some(Arc::clone(&pause)),
        );
        timeout(Duration::from_secs(5), pause.settled.notified())
            .await
            .expect("background reaper must settle after try_wait error");
        assert_eq!(WAIT_ERR_SLOT.available_permits(), 0);
        assert!(!wait_handle_dead(&handle, 0));
        let busy = REAP_BUDGET
            .scope(&WAIT_ERR_SLOT, runner.run(GitCall::new(["--version"])))
            .await
            .unwrap_err();
        assert!(
            matches!(busy, GitError::Io { ref source, .. } if source.kind() == ErrorKind::WouldBlock),
            "expected WouldBlock while parked child is alive, got {busy}"
        );
        drop(job);
        assert!(wait_handle_dead(&handle, 5_000));
        let out = REAP_BUDGET
            .scope(&WAIT_ERR_SLOT, runner.run(GitCall::new(["--version"])))
            .await
            .unwrap();
        assert_eq!(out.code, 0);
        assert_eq!(WAIT_ERR_SLOT.available_permits(), 1);
    }

    #[tokio::test]
    async fn windows_stalled_dir_verify_honors_timeout_and_releases_reap_slot() {
        static SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let (tmp, runner) = (tempfile::tempdir().unwrap(), win_runner(1));
        let (rtx, rrx) = std::sync::mpsc::channel();
        let (hit, rrx) = (Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(rrx)));
        let h2 = Arc::clone(&hit);
        let hook: DirVerifyHook = Arc::new(move |_| {
            h2.store(true, Ordering::Release);
            let _ = rrx.lock().recv_timeout(Duration::from_secs(5));
            Ok(())
        });
        let call = GitCall::new(["--version"]).cwd(tmp.path());
        let call = call.timeout(Duration::from_millis(120));
        let t0 = Instant::now();
        let fut = REAP_BUDGET.scope(&SLOT, DIR_VERIFY_HOOK.scope(hook, runner.run(call)));
        assert!(matches!(fut.await, Err(GitError::Timeout { .. })));
        assert!(t0.elapsed() < Duration::from_secs(2) && hit.load(Ordering::Acquire));
        assert!(SLOT.available_permits() == 1 && runner.stats().spawned_total == 0);
        let _ = rtx.send(());
    }
}
