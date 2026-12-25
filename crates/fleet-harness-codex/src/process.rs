//! Spawning real `codex app-server` processes through `fleet-proc`.

use std::collections::{BTreeSet, HashSet};
use std::ffi::OsString;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::model::PermissionMode;
use fleet_core::session_credential::cut_tail;
use fleet_harness::EnvInherit;
use fleet_harness::endpoint::GatewayEnvNames;
#[cfg(any(not(windows), test))]
use fleet_harness::endpoint::RESERVED_CODEX_ENV_NAMES;
#[cfg(windows)]
use fleet_harness::endpoint::{
    CODEX_HOME_ENV, WINDOWS_ESSENTIAL_ENV_NAMES, is_essential_windows_env_name,
};
#[cfg(windows)]
use fleet_proc::WinEnvKey;
use fleet_proc::{Child, EnvPolicy, SAFE_ENV_ALLOWLIST, ShutdownLadder, SpawnSpec, Supervisor};

use crate::connection::{Connection, ConnectionConfig, ExitProbe};
use crate::error::CodexError;

/// Exact names the app-server process inherits on top of
/// [`SAFE_ENV_ALLOWLIST`] under [`EnvScope::Minimal`].
///
/// * Proxy variables (both spellings): Codex reaches the model API through
///   corporate proxies; without them the process cannot connect at all.
/// * `SSL_CERT_FILE` / `SSL_CERT_DIR`: custom CA bundles for TLS-intercepting
///   proxies (`CODEX_CA_CERTIFICATE` is covered by the `CODEX_` prefix).
/// * `XDG_*` base directories: commands the agent runs (git, cargo, ...) find
///   the user's tool configuration there.
pub const CODEX_ENV_NAMES: &[&str] = &[
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "all_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "XDG_STATE_HOME",
];

/// Name prefixes inherited under [`EnvScope::Minimal`]: `OPENAI_*` (API key,
/// base URL, organization: the key-based login path) and `CODEX_*`
/// (`CODEX_HOME`, CA bundle, sandbox switches).
pub const CODEX_ENV_PREFIXES: &[&str] = &["OPENAI_", "CODEX_"];

/// Windows baseline variables inherited under [`EnvScope::Minimal`] so the
/// child can resolve DLLs, sockets, profiles, temp paths, and executables.
#[cfg(windows)]
const WINDOWS_ENV_NAMES: &[&str] = &[
    "SYSTEMROOT",
    "WINDIR",
    "SYSTEMDRIVE",
    "COMSPEC",
    "PATHEXT",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "HOMEDRIVE",
    "HOMEPATH",
    "APPDATA",
    "LOCALAPPDATA",
    "PROGRAMDATA",
    "PROGRAMFILES",
    "PROGRAMFILES(X86)",
    "COMMONPROGRAMFILES",
    "OS",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
];

/// How much of the daemon's environment an app-server process inherits.
///
/// Part of the process identity: pooled processes are shared, so sessions
/// with different policies must not share one (a session that asked for
/// `Minimal` must never run on a process that inherited everything).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum EnvScope {
    /// [`SAFE_ENV_ALLOWLIST`] + [`CODEX_ENV_NAMES`] + [`CODEX_ENV_PREFIXES`].
    #[default]
    Minimal,
    /// `Minimal` plus these exact names (sorted, deduplicated, non-empty).
    MinimalPlus(Vec<String>),
    /// The daemon's full environment.
    All,
}

impl From<&EnvInherit> for EnvScope {
    fn from(inherit: &EnvInherit) -> Self {
        match inherit {
            EnvInherit::Minimal => Self::Minimal,
            EnvInherit::MinimalPlus(extra) => {
                let mut extra = extra.clone();
                extra.sort();
                extra.dedup();
                extra.retain(|n| !n.is_empty());
                if extra.is_empty() {
                    Self::Minimal
                } else {
                    Self::MinimalPlus(extra)
                }
            }
            EnvInherit::All => Self::All,
        }
    }
}

impl EnvScope {
    /// The base environment policy for a spawn (before explicit edits).
    ///
    /// Prefix matches are resolved against the daemon's environment now, so
    /// the policy is a plain name allowlist.
    #[cfg(not(windows))]
    pub(crate) fn base_policy(&self) -> EnvPolicy {
        match self.allowed_names(std::env::vars_os().map(|(name, _)| name)) {
            Some(names) => EnvPolicy::allowlist(names),
            None => EnvPolicy::inherit(),
        }
    }

    /// The base environment policy for a Windows spawn, omitting any ambient
    /// variables whose folded name is in `suppressed`.
    #[cfg(windows)]
    fn base_policy_excluding(&self, suppressed: &HashSet<WinEnvKey>) -> EnvPolicy {
        match self.allowed_names_excluding(std::env::vars_os().map(|(name, _)| name), suppressed) {
            Some(names) => EnvPolicy::allowlist(names),
            None => EnvPolicy::inherit(),
        }
    }

    #[cfg(windows)]
    fn allowed_names_excluding(
        &self,
        present: impl Iterator<Item = OsString>,
        suppressed: &HashSet<WinEnvKey>,
    ) -> Option<Vec<OsString>> {
        let mut names = self.allowed_names(present)?;
        if !suppressed.is_empty() {
            names.retain(|name| !suppressed.contains(&WinEnvKey::from_os(name)));
        }
        Some(names)
    }

    /// The variable names to copy from an environment holding `present`, or
    /// `None` for "inherit everything".
    fn allowed_names(&self, present: impl Iterator<Item = OsString>) -> Option<Vec<OsString>> {
        let extra: &[String] = match self {
            Self::All => return None,
            Self::Minimal => &[],
            Self::MinimalPlus(extra) => extra,
        };
        let mut allowed: Vec<OsString> = SAFE_ENV_ALLOWLIST
            .iter()
            .chain(CODEX_ENV_NAMES)
            .map(OsString::from)
            .chain(extra.iter().map(OsString::from))
            .collect();
        #[cfg(windows)]
        allowed.extend(WINDOWS_ENV_NAMES.iter().map(OsString::from));
        #[cfg(windows)]
        let prefixes: Vec<WinEnvKey> = CODEX_ENV_PREFIXES
            .iter()
            .map(|p| WinEnvKey::from_name(p))
            .collect();
        allowed.extend(present.filter(|name| {
            #[cfg(windows)]
            {
                let key = WinEnvKey::from_os(name);
                prefixes.iter().any(|p| key.starts_with(p))
            }
            #[cfg(not(windows))]
            {
                let n = name.to_string_lossy();
                CODEX_ENV_PREFIXES.iter().any(|p| n.starts_with(p))
            }
        }));
        Some(allowed)
    }
}

/// Immutable identity of an app-server process: processes are shared only
/// between sessions with an equal profile.
///
/// The permission mode is part of the identity: the daemon holds a harness
/// process to the lowest autonomy of every thread it has served (ARCHITECTURE
/// section 4, "Reach"), so a `plan` thread sharing a process with
/// `full_access` threads would lower them all. Each mode gets its own
/// processes.
///
/// `config_overrides` are `-c key=value` pairs (values are TOML literals) and
/// `env` entries set (`Some`) or remove (`None`) a variable. Both are
/// canonicalized (sorted, last write wins) so equal intent compares equal.
/// The [`EnvScope`] is part of the identity. `Debug` shows keys only: values
/// may be credentials.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct SpawnProfile {
    pub(crate) binary: OsString,
    #[cfg(unix)]
    install_file: Option<(u64, u64)>,
    mode: PermissionMode,
    pub(crate) external_origin: bool,
    config_overrides: Vec<(String, String)>,
    env: Vec<(String, Option<String>)>,
    session_assignments: BTreeSet<String>,
    env_scope: EnvScope,
}

impl SpawnProfile {
    /// Builds a canonical profile for threads opened in `mode`.
    #[must_use]
    pub fn new(
        binary: impl Into<OsString>,
        mode: PermissionMode,
        config_overrides: impl IntoIterator<Item = (String, String)>,
        env: impl IntoIterator<Item = (String, Option<String>)>,
    ) -> Self {
        Self {
            binary: binary.into(),
            #[cfg(unix)]
            install_file: None,
            mode,
            external_origin: false,
            config_overrides: canonicalize(config_overrides),
            env: canonicalize_env(env),
            session_assignments: BTreeSet::new(),
            env_scope: EnvScope::default(),
        }
    }

    #[cfg(unix)]
    pub(crate) fn with_install_key(mut self) -> Self {
        if let Some((path, file)) = self.install_key() {
            self.install_file = file;
            self.binary = path.into_os_string();
        }
        self
    }

    /// The program file this profile resolves to now, as a fresh open
    /// resolves it: the canonical path, and the file's device and inode.
    #[cfg(unix)]
    fn install_key(&self) -> Option<(std::path::PathBuf, Option<(u64, u64)>)> {
        use rustix::fs::{self, Access};
        use std::{env, os::unix::fs::MetadataExt as _};
        let explicit = self.binary.as_encoded_bytes().contains(&b'/');
        let search = match self.env.iter().find(|(name, _)| name == "PATH") {
            _ if explicit => Some(OsString::new()),
            Some((_, path)) => path.as_ref().map(OsString::from),
            None => env::var_os("PATH").map(|path| fleet_proc::harness_path(&path).unwrap_or(path)),
        };
        let path = env::split_paths(&search.unwrap_or_else(|| "/usr/bin:/bin".into()))
            .map(|dir| dir.join(&self.binary))
            .find(|path| explicit || path.is_file() && fs::access(path, Access::EXEC_OK).is_ok())?
            .canonicalize()
            .ok()?;
        let file = path.metadata().ok().map(|meta| (meta.dev(), meta.ino()));
        Some((path, file))
    }

    /// Whether this configured profile (taken before a launch rewrites it)
    /// now resolves to another program file than `key`, a pool key. A missing
    /// program is no change.
    #[cfg(unix)]
    pub(crate) fn install_moved(&self, key: &Self) -> bool {
        self.install_key().is_some_and(|(path, file)| {
            file.is_some() && (path.as_os_str() != key.binary || file != key.install_file)
        })
    }

    /// Sets how much of the daemon's environment the process inherits.
    #[must_use]
    pub fn with_env_scope(mut self, scope: EnvScope) -> Self {
        self.env_scope = scope;
        self
    }

    /// The inherited-environment policy.
    #[must_use]
    pub fn env_scope(&self) -> &EnvScope {
        &self.env_scope
    }

    /// The program to run.
    #[must_use]
    pub fn binary(&self) -> &OsString {
        &self.binary
    }

    /// The permission mode every thread on these processes is opened in.
    #[must_use]
    pub fn mode(&self) -> PermissionMode {
        self.mode
    }

    /// `-c` overrides, sorted by key.
    #[must_use]
    pub fn config_overrides(&self) -> &[(String, String)] {
        &self.config_overrides
    }

    /// Environment edits, sorted by key.
    #[must_use]
    pub fn env(&self) -> &[(String, Option<String>)] {
        &self.env
    }

    pub(crate) fn with_session_env(mut self, edits: Vec<(String, Option<String>)>) -> Self {
        if !edits.is_empty() {
            let edits = canonicalize_env(edits);
            self.session_assignments.extend(
                edits
                    .iter()
                    .filter_map(|(name, value)| value.as_ref().map(|_| name.clone())),
            );
            self.env = canonicalize_env(self.env.into_iter().chain(edits));
        }
        self
    }

    pub(crate) fn with_env_removals(mut self, names: &BTreeSet<String>) -> Self {
        if !names.is_empty() {
            #[cfg(windows)]
            let session_protected: HashSet<WinEnvKey> = self
                .session_assignments
                .iter()
                .map(|name| WinEnvKey::from_name(name))
                .collect();
            #[cfg(not(windows))]
            let protected: HashSet<&str> = RESERVED_CODEX_ENV_NAMES
                .iter()
                .copied()
                .chain(self.session_assignments.iter().map(String::as_str))
                .collect();
            self.env = canonicalize_env(
                self.env.into_iter().chain(
                    names
                        .iter()
                        .filter(|name| {
                            #[cfg(windows)]
                            {
                                !is_essential_windows_env_name(name)
                                    && !session_protected.contains(&WinEnvKey::from_name(name))
                            }
                            #[cfg(not(windows))]
                            {
                                !protected.contains(name.as_str())
                            }
                        })
                        .map(|name| (name.clone(), None)),
                ),
            );
        }
        self
    }
}

/// Sorts by key keeping the last value written for each key.
fn canonicalize<V>(pairs: impl IntoIterator<Item = (String, V)>) -> Vec<(String, V)> {
    let mut map = std::collections::BTreeMap::new();
    for (k, v) in pairs {
        map.insert(k, v);
    }
    map.into_iter().collect()
}

/// Canonicalizes environment edits, folding Windows case variants with
/// `fleet_proc::WinEnvKey` so canonicalization matches launcher key order and
/// last-write-wins yields one entry per environment variable name.
fn canonicalize_env(
    pairs: impl IntoIterator<Item = (String, Option<String>)>,
) -> Vec<(String, Option<String>)> {
    #[cfg(windows)]
    {
        let mut map = std::collections::BTreeMap::new();
        for (k, v) in pairs {
            map.insert(WinEnvKey::from_name(&k), (k, v));
        }
        map.into_values().collect()
    }
    #[cfg(not(windows))]
    {
        canonicalize(pairs)
    }
}

impl fmt::Debug for SpawnProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpawnProfile")
            .field("binary", &self.binary)
            .field("mode", &self.mode)
            .field(
                "config_override_keys",
                &self
                    .config_overrides
                    .iter()
                    .map(|(k, _)| k.as_str())
                    .collect::<Vec<_>>(),
            )
            .field(
                "env_keys",
                &self.env.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            )
            .field("env_scope", &self.env_scope)
            .field("session_assignment_count", &self.session_assignments.len())
            .finish_non_exhaustive()
    }
}

/// A started app-server process the pool can share.
#[derive(Debug)]
pub struct Process {
    /// The initialized connection.
    pub connection: Connection,
    /// How to stop the process.
    pub control: Box<dyn ProcessControl>,
}

impl Process {
    /// Closes the connection (sessions see an orderly shutdown, the child's
    /// stdin reaches EOF) and stops the process.
    pub async fn shutdown(&self) -> Result<(), CodexError> {
        self.connection.close(crate::connection::SHUTDOWN_REASON);
        self.control.shutdown().await
    }
}

/// Stops a process.
#[async_trait]
pub trait ProcessControl: Send + Sync + fmt::Debug {
    /// Stops the process (stdin EOF → SIGTERM → SIGKILL).
    /// Returns success only after termination is confirmed.
    async fn shutdown(&self) -> Result<(), CodexError>;
}

/// Starts app-server processes for the pool.
#[async_trait]
pub trait Connector: Send + Sync + 'static {
    /// Starts a process for `profile` and completes the handshake.
    async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError>;

    /// Starts a process with the current removals. An OS connector applies
    /// them at each synchronous start, not just before the handshake.
    async fn connect_with_env_removals(
        &self,
        profile: &SpawnProfile,
        removals: Option<&GatewayEnvNames>,
    ) -> Result<Process, CodexError> {
        if let Some(removals) = removals {
            let profile = profile.clone().with_env_removals(&removals.read());
            self.connect(&profile).await
        } else {
            self.connect(profile).await
        }
    }
}

/// The production [`Connector`]: `codex app-server` under a [`Supervisor`].
#[derive(Debug, Clone)]
pub struct SpawnConnector {
    supervisor: Supervisor,
    connection: ConnectionConfig,
    ladder: ShutdownLadder,
}

impl SpawnConnector {
    /// A connector spawning through `supervisor`.
    #[must_use]
    pub fn new(supervisor: Supervisor, connection: ConnectionConfig) -> Self {
        Self {
            supervisor,
            connection,
            ladder: ShutdownLadder::default()
                .grace_stdin(Duration::from_secs(2))
                .grace_term(Duration::from_secs(2)),
        }
    }
}

/// The supervisor label of every `codex app-server` fleet starts. A
/// restarted daemon finds the ones its orphan sweep found still running by it (see
/// [`crate::CodexConfig::swept_app_servers`]).
pub const APP_SERVER_LABEL: &str = "codex app-server";

fn build_spawn_env<'a>(
    profile: &'a SpawnProfile,
    removals: Option<&GatewayEnvNames>,
) -> (EnvPolicy, Vec<&'a str>) {
    #[cfg(windows)]
    let suppressed: HashSet<WinEnvKey> = removals
        .map(|set| {
            set.read()
                .iter()
                .filter(|name| !is_essential_windows_env_name(name))
                .map(|name| WinEnvKey::from_name(name))
                .collect()
        })
        .unwrap_or_default();
    #[cfg(windows)]
    let mut env = profile
        .env_scope()
        .base_policy_excluding(&suppressed)
        .with_harness_path();
    #[cfg(not(windows))]
    let mut env = {
        let _ = removals;
        profile.env_scope().base_policy().with_harness_path()
    };
    for (key, value) in profile.env() {
        env = match value {
            Some(value) => env.set(key, value),
            None => env.remove(key),
        };
    }
    #[cfg(windows)]
    let protected: Vec<&'a str> = WINDOWS_ESSENTIAL_ENV_NAMES
        .iter()
        .copied()
        .chain(
            (!suppressed.contains(&WinEnvKey::from_name(CODEX_HOME_ENV))).then_some(CODEX_HOME_ENV),
        )
        .chain(profile.session_assignments.iter().map(String::as_str))
        .collect();
    #[cfg(not(windows))]
    let protected: Vec<&'a str> = RESERVED_CODEX_ENV_NAMES
        .iter()
        .copied()
        .chain(profile.session_assignments.iter().map(String::as_str))
        .collect();
    (env, protected)
}

#[async_trait]
impl Connector for SpawnConnector {
    async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
        self.connect_with_env_removals(profile, None).await
    }

    async fn connect_with_env_removals(
        &self,
        profile: &SpawnProfile,
        removals: Option<&GatewayEnvNames>,
    ) -> Result<Process, CodexError> {
        let program = profile.binary().to_string_lossy().into_owned();
        let (env, protected) = build_spawn_env(profile, removals);
        let mut spec = SpawnSpec::new(profile.binary())
            .arg("app-server")
            .label(APP_SERVER_LABEL)
            .env(env);
        for (key, value) in profile.config_overrides() {
            spec = spec.arg("-c").arg(format!("{key}={value}"));
        }
        let child =
            self.supervisor
                .spawn_with_env_removals(spec, removals.map(Arc::as_ref), &protected);
        let mut child = match child {
            Ok(child) => child,
            Err(error) => {
                let missing = matches!(&error, fleet_proc::ProcError::Spawn { source, .. } if source.kind() == std::io::ErrorKind::NotFound);
                #[cfg(unix)]
                let missing = missing && {
                    let profile = profile.clone();
                    tokio::task::spawn_blocking(move || {
                        if profile.binary().as_encoded_bytes().contains(&b'/') {
                            return matches!(std::fs::exists(profile.binary()), Ok(false));
                        }
                        profile.with_install_key().install_file.is_none()
                    })
                    .await
                    .unwrap_or(false)
                };
                if missing {
                    return Err(CodexError::MissingStartFile(program));
                }
                return Err(CodexError::Launch {
                    program,
                    message: error.to_string(),
                });
            }
        };
        let (Some(stdin), Some(stdout)) = (child.take_stdin(), child.take_stdout()) else {
            return Err(CodexError::Launch {
                program,
                message: "child has no stdio pipes".to_owned(),
            });
        };
        let child = Arc::new(child);
        let probe: Arc<dyn ExitProbe> = Arc::new(ChildProbe(Arc::clone(&child)));
        // The child list names the server before its first thread, for a restart after a crash.
        // Before the handshake, because until then a cancelled start drops and stops the child.
        let listed = tokio::time::timeout(Duration::from_secs(2), async {
            if let Some(children) = self.supervisor.orphan_registry() {
                while !children.flush().await {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        });
        if listed.await.is_err() {
            tracing::warn!(
                "The child list does not name a new Codex server yet. If Fleet crashes now, the next start does not know this Codex server."
            );
        }
        let connection =
            Connection::connect(stdout, stdin, self.connection.clone(), Some(probe)).await?;
        Ok(Process {
            connection,
            control: Box::new(ChildControl {
                child,
                ladder: self.ladder,
            }),
        })
    }
}

#[derive(Debug)]
struct ChildProbe(Arc<Child>);

#[async_trait]
impl ExitProbe for ChildProbe {
    fn pid(&self) -> Option<u32> {
        Some(self.0.pid())
    }

    async fn describe(&self) -> String {
        let status = tokio::time::timeout(Duration::from_secs(1), self.0.wait()).await;
        let status = match status {
            Ok(Ok(status)) => format!("exit {status}"),
            Ok(Err(err)) => format!("exit unknown ({err})"),
            Err(_) => "still running".to_owned(),
        };
        let tail = self.0.stderr_tail();
        let (tail, cut) = cut_tail(&tail, 1024, self.0.stderr_dropped_bytes() > 0);
        if tail.is_empty() && !cut {
            return status;
        }
        // Keep the last ~1 KiB, on a char boundary.
        format!("{status}; stderr: …{tail}")
    }
}

#[derive(Debug)]
struct ChildControl {
    child: Arc<Child>,
    ladder: ShutdownLadder,
}

#[async_trait]
impl ProcessControl for ChildControl {
    async fn shutdown(&self) -> Result<(), CodexError> {
        // The connection's writer task owns the child's stdin and drops it
        // when the connection closes (the caller closes it first), which is
        // the polite "please exit" for a stdio server. `Child::shutdown` only
        // waits for that EOF when it still holds the pipe, so wait here.
        let result = match tokio::time::timeout(self.ladder.grace_stdin, self.child.wait()).await {
            Ok(result) => result.map(|_| ()),
            Err(_) => self.child.shutdown(self.ladder).await.map(|_| ()),
        };
        result.map_err(|err| CodexError::Shutdown(err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn install_key_skips_an_inaccessible_path_entry() {
        use std::{env, fs, os::unix::fs::PermissionsExt as _};

        if rustix::process::getuid().is_root() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let denied = dir.path().join("denied");
        let allowed = dir.path().join("allowed");
        for (directory, mode) in [(&denied, 0o001), (&allowed, 0o755)] {
            fs::create_dir(directory).unwrap();
            let binary = directory.join("codex");
            fs::write(&binary, []).unwrap();
            fs::set_permissions(binary, fs::Permissions::from_mode(mode)).unwrap();
        }
        let path = env::join_paths([denied, allowed.clone()]).unwrap();
        let edits = [("PATH".into(), Some(path.into_string().unwrap()))];
        let key = SpawnProfile::new("codex", PermissionMode::Ask, [], edits).with_install_key();
        let expected = allowed.join("codex").canonicalize().unwrap();
        assert_eq!(
            key.binary(),
            expected.as_os_str(),
            "use the executable PATH entry"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_child_list_names_a_new_app_server_before_its_first_thread() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("codex");
        let script = r#"#!/bin/sh
read l
echo '{"id":1,"result":{"userAgent":"x/1"}}'
cat >/dev/null
"#;
        std::fs::write(&binary, script).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = dir.path().join("children.json");
        // The first write fails, and the list does not repeat it for an hour.
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        std::fs::create_dir(&tmp).unwrap();
        let children = fleet_proc::OrphanRegistry::open_with(&path, Duration::from_hours(1));
        let supervisor = Supervisor::with_config(fleet_proc::SupervisorConfig {
            orphans: Some(children.unwrap()),
            ..fleet_proc::SupervisorConfig::default()
        });
        let connector = SpawnConnector::new(supervisor, ConnectionConfig::default());
        let profile = SpawnProfile::new(&binary, PermissionMode::Ask, [], []);
        // A start that is cancelled before the list names the server stops it.
        let start = connector.connect(&profile);
        let start = tokio::time::timeout(Duration::from_millis(300), start).await;
        assert!(start.is_err());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(connector.supervisor.live_count(), 0);
        let (process, ()) = tokio::join!(connector.connect(&profile), async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            std::fs::remove_dir(&tmp).unwrap();
        });
        let listed = fleet_proc::OrphanRegistry::open(&path).unwrap().inherited();
        assert_eq!(listed[0].pid, process.unwrap().connection.os_pid().unwrap());
    }

    #[test]
    fn profiles_are_canonical() {
        let a = SpawnProfile::new(
            "codex",
            PermissionMode::Ask,
            [
                ("b".to_owned(), "1".to_owned()),
                ("a".to_owned(), "2".to_owned()),
            ],
            [
                ("Z".to_owned(), Some("z".to_owned())),
                ("Y".to_owned(), None),
            ],
        );
        let b = SpawnProfile::new(
            "codex",
            PermissionMode::Ask,
            [
                ("a".to_owned(), "2".to_owned()),
                ("b".to_owned(), "0".to_owned()),
                ("b".to_owned(), "1".to_owned()),
            ],
            [
                ("Y".to_owned(), None),
                ("Z".to_owned(), Some("z".to_owned())),
            ],
        );
        assert_eq!(a, b);
        let c = SpawnProfile::new("codex2", PermissionMode::Ask, [], []);
        assert_ne!(a, c);
    }

    /// The daemon holds a process to the lowest mode it served,
    /// so threads opened in different modes must never share one.
    #[test]
    fn the_permission_mode_is_part_of_the_profile_identity() {
        let profile = |mode| {
            SpawnProfile::new(
                "codex",
                mode,
                [("model".to_owned(), "\"gpt\"".to_owned())],
                [],
            )
        };
        let plan = profile(PermissionMode::Plan);
        let full = profile(PermissionMode::FullAccess);
        assert_ne!(plan, full);
        assert_eq!(full, profile(PermissionMode::FullAccess));
        assert_eq!(full.mode(), PermissionMode::FullAccess);
        let set: std::collections::HashSet<_> = [plan, full].into_iter().collect();
        assert_eq!(set.len(), 2);
    }

    #[test]
    fn debug_never_shows_values() {
        let p = SpawnProfile::new(
            "codex",
            PermissionMode::Ask,
            [(
                "model_providers.x.http_headers.Authorization".to_owned(),
                "\"Bearer hunter2\"".to_owned(),
            )],
            [("KEY".to_owned(), Some("hunter3".to_owned()))],
        );
        let dbg = format!("{p:?}");
        assert!(!dbg.contains("hunter"));
        assert!(dbg.contains("http_headers.Authorization") && dbg.contains("KEY"));
    }

    #[test]
    fn minimal_scope_allows_safe_codex_proxy_and_prefixed_names_only() {
        let present = [
            "PATH",
            "HOME",
            "OPENAI_API_KEY",
            "CODEX_HOME",
            "HTTPS_proxy",
            "https_proxy",
            "SSL_CERT_FILE",
            "AWS_SECRET_ACCESS_KEY",
            "ANTHROPIC_API_KEY",
            "GITHUB_TOKEN",
            "FLEET_ADMIN_TOKEN",
            "SSH_AUTH_SOCK",
            "MY_OPENAI_THING",
        ]
        .map(OsString::from);
        let allowed = |scope: &EnvScope| -> Vec<String> {
            let mut names: Vec<String> = scope
                .allowed_names(present.iter().cloned())
                .expect("a name list")
                .into_iter()
                .map(|n| n.to_string_lossy().into_owned())
                .collect();
            names.sort();
            names.dedup();
            names
        };
        let minimal = allowed(&EnvScope::Minimal);
        for name in [
            "PATH",
            "HOME",
            "OPENAI_API_KEY",
            "CODEX_HOME",
            "https_proxy",
            "SSL_CERT_FILE",
        ] {
            assert!(
                minimal.iter().any(|n| n == name),
                "{name} must be inherited"
            );
        }
        // Other providers' keys, fleet's own secrets and ambient credentials
        // stay out; so does a name that merely contains a prefix.
        for name in [
            "AWS_SECRET_ACCESS_KEY",
            "ANTHROPIC_API_KEY",
            "GITHUB_TOKEN",
            "FLEET_ADMIN_TOKEN",
            "SSH_AUTH_SOCK",
            "MY_OPENAI_THING",
        ] {
            // The allowlist is a name list: an unlisted name is never copied.
            assert!(
                !minimal.iter().any(|n| n == name),
                "{name} must not be inherited"
            );
        }
        // `MinimalPlus` adds exactly the named variables.
        let plus = allowed(&EnvScope::MinimalPlus(vec!["SSH_AUTH_SOCK".into()]));
        assert!(plus.iter().any(|n| n == "SSH_AUTH_SOCK"));
        assert!(!plus.iter().any(|n| n == "GITHUB_TOKEN"));
        // `All` is "no allowlist at all".
        assert!(
            EnvScope::All
                .allowed_names(present.iter().cloned())
                .is_none()
        );
    }

    #[test]
    fn env_scope_is_part_of_the_profile_identity() {
        let base = SpawnProfile::new("codex", PermissionMode::Ask, [], []);
        assert_eq!(
            base,
            SpawnProfile::new("codex", PermissionMode::Ask, [], [])
                .with_env_scope(EnvScope::Minimal)
        );
        assert_ne!(
            base,
            SpawnProfile::new("codex", PermissionMode::Ask, [], []).with_env_scope(EnvScope::All)
        );
        let mut h = std::collections::HashSet::new();
        h.insert(base.clone());
        assert!(!h.contains(&base.clone().with_env_scope(EnvScope::All)));
    }

    #[cfg(unix)]
    mod spawn {
        use std::os::unix::fs::PermissionsExt;
        use std::path::Path;

        use super::super::*;

        /// Runs a freshly written script once, so its first exec is not inside a
        /// timed call, retrying while another test's fork still holds it open for
        /// writing (Linux ETXTBSY, errno 26). The script answers `__warm_up__` at once.
        fn warm_up(path: &Path) {
            for _ in 0..500 {
                match std::process::Command::new(path).arg("__warm_up__").status() {
                    Err(e) if e.raw_os_error() == Some(26) => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    status => {
                        assert!(status.is_ok(), "{}: {status:?}", path.display());
                        return;
                    }
                }
            }
            panic!("{} stayed busy (ETXTBSY) for 5 s", path.display());
        }

        /// Writes an executable fake `codex` that performs the handshake
        /// (the first request id is always 1) and then runs `tail`.
        fn fake_codex(dir: &Path, tail: &str) -> std::path::PathBuf {
            let path = dir.join("codex");
            let script = format!(
                "#!/bin/sh\n\
                 [ \"$1\" = __warm_up__ ] && exit 0\n\
                 echo \"$@\" > \"$FAKE_ARGS\"\n\
                 echo \"fleet=$FLEET_FAKE_VAR\" >> \"$FAKE_ARGS\"\n\
                 read line\n\
                 printf '%s\\n' '{{\"id\":1,\"result\":{{\"userAgent\":\"fake/1\",\"codexHome\":\"/h\"}}}}'\n\
                 read line\n\
                 {tail}\n"
            );
            std::fs::write(&path, script).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            warm_up(&path);
            path
        }

        fn profile(binary: &Path, dir: &Path) -> SpawnProfile {
            SpawnProfile::new(
                binary,
                PermissionMode::Ask,
                [("model".to_owned(), "\"gpt-x\"".to_owned())],
                [
                    (
                        "FAKE_ARGS".to_owned(),
                        Some(dir.join("args").display().to_string()),
                    ),
                    ("FLEET_FAKE_VAR".to_owned(), Some("hello".to_owned())),
                ],
            )
        }

        fn connector() -> SpawnConnector {
            SpawnConnector::new(Supervisor::new(), ConnectionConfig::default())
        }

        #[tokio::test]
        async fn runs_app_server_with_overrides_and_env_and_shuts_down_on_stdin_eof() {
            let dir = tempfile::tempdir().unwrap();
            let done = dir.path().join("done");
            let binary = fake_codex(
                dir.path(),
                &format!("while read line; do :; done; touch '{}'", done.display()),
            );
            let process = connector()
                .connect(&profile(&binary, dir.path()))
                .await
                .unwrap();
            assert_eq!(
                process.connection.server_info().unwrap().user_agent,
                "fake/1"
            );
            let args = std::fs::read_to_string(dir.path().join("args")).unwrap();
            assert_eq!(args, "app-server -c model=\"gpt-x\"\nfleet=hello\n");

            // Closing the connection closes stdin; the child sees EOF and
            // exits on its own (first rung of the ladder).
            process.connection.close("test");
            process.control.shutdown().await.unwrap();
            assert!(done.exists(), "child did not observe stdin EOF");
        }

        #[tokio::test]
        async fn child_exit_is_reported_with_status_and_stderr_tail() {
            let dir = tempfile::tempdir().unwrap();
            // The full buffer starts inside the credential and ends with space.
            let value = format!("{}.{}", fleet_core::SessionId::new(), "ab".repeat(32));
            let script = format!("printf '{value} fatal: sqlite is locked%16326s' '' >&2; exit 3");
            let binary = fake_codex(dir.path(), &script);
            let process = connector()
                .connect(&profile(&binary, dir.path()))
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(10), process.connection.closed())
                .await
                .expect("connection never noticed the exit");
            let reason = process.connection.closed_reason().unwrap();
            assert!(reason.contains("exit"), "{reason}");
            assert!(reason.contains("stderr: …fatal: sqlite is locked"));
            assert!(!process.connection.closed_by_shutdown());
        }

        /// Records only whether the named variables are present.
        async fn child_env(
            scope: EnvScope,
            dir: &Path,
            name: &str,
            removals: Option<&GatewayEnvNames>,
        ) -> String {
            let out = dir.join("env-out");
            let binary = fake_codex(
                dir,
                &format!(
                    "printf '%s\\n' \"${{PATH+x}}:${{FLEET_FAKE_VAR+x}}:${{{name}+x}}\" > '{}'; while read line; do :; done",
                    out.display()
                ),
            );
            let profile = profile(&binary, dir).with_env_scope(scope);
            let process = connector()
                .connect_with_env_removals(&profile, removals)
                .await
                .unwrap();
            process.connection.close("test");
            process.control.shutdown().await.unwrap();
            std::fs::read_to_string(&out).unwrap()
        }

        #[tokio::test]
        async fn gateway_removals_cannot_remove_reserved_process_environment() {
            use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV};
            use fleet_harness::endpoint::CODEX_KEY_ENV;

            let dir = tempfile::tempdir().unwrap();
            let out = dir.path().join("env-out");
            let binary = fake_codex(
                dir.path(),
                &format!(
                    "printf '%s\\n' \"${{{SESSION_HOME_ENV}+x}}:${{{SESSION_CREDENTIAL_ENV}+x}}:${{{CODEX_KEY_ENV}+x}}\" > '{out}'; if [ \"${{PATH-}}\" = obvious-fake-value ] && [ \"${{HOME-}}\" = obvious-fake-value ]; then printf '%s\\n' 'path and home preserved' >> '{out}'; fi",
                    out = out.display()
                ),
            );
            let mut profile = profile(&binary, dir.path());
            let names = [
                SESSION_HOME_ENV,
                SESSION_CREDENTIAL_ENV,
                CODEX_KEY_ENV,
                "PATH",
                "HOME",
            ];
            profile.env = canonicalize(
                profile
                    .env
                    .into_iter()
                    .chain(names.map(|name| (name.to_owned(), Some("obvious-fake-value".into())))),
            );
            let removals = GatewayEnvNames::default();
            removals.write().extend(names.map(str::to_owned));
            let process = connector()
                .connect_with_env_removals(&profile, Some(&removals))
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(10), process.connection.closed())
                .await
                .expect("the scripted child must exit on its own");
            assert_eq!(
                std::fs::read_to_string(out).unwrap(),
                "x:x:x\npath and home preserved\n"
            );
        }

        #[tokio::test]
        async fn the_child_gets_a_minimal_environment_unless_told_otherwise() {
            // Any variable of the test process that is on no allowlist.
            let allowed = EnvScope::Minimal
                .allowed_names(std::env::vars_os().map(|(k, _)| k))
                .unwrap();
            let Some(secret_like) = std::env::vars_os()
                .map(|(k, _)| k.to_string_lossy().into_owned())
                .find(|k| {
                    k.chars().all(|c| c.is_ascii_uppercase() || c == '_')
                        && !allowed.iter().any(|a| a.to_string_lossy() == *k)
                })
            else {
                return; // a bare environment: nothing to leak
            };
            let dir = tempfile::tempdir().unwrap();
            let minimal = child_env(EnvScope::Minimal, dir.path(), &secret_like, None).await;
            assert_eq!(minimal, "x:x:\n");

            let dir = tempfile::tempdir().unwrap();
            let plus = child_env(
                EnvScope::MinimalPlus(vec![secret_like.clone()]),
                dir.path(),
                &secret_like,
                None,
            )
            .await;
            assert_eq!(plus, "x:x:x\n");

            let dir = tempfile::tempdir().unwrap();
            let all = child_env(EnvScope::All, dir.path(), &secret_like, None).await;
            assert_eq!(all, "x:x:x\n");

            let dir = tempfile::tempdir().unwrap();
            let removals = GatewayEnvNames::default();
            removals
                .write()
                .extend([secret_like.clone(), "FLEET_FAKE_VAR".into()]);
            let scrubbed =
                child_env(EnvScope::All, dir.path(), &secret_like, Some(&removals)).await;
            assert_eq!(scrubbed, "x::\n");
        }

        #[tokio::test]
        async fn missing_binary_is_a_launch_error() {
            let err = connector()
                .connect(&SpawnProfile::new(
                    "/nonexistent/fleet-codex",
                    PermissionMode::Ask,
                    [],
                    [],
                ))
                .await
                .unwrap_err();
            assert!(matches!(err, CodexError::MissingStartFile(_)), "{err:?}");
        }

        #[tokio::test]
        async fn a_child_that_never_answers_initialize_fails_the_handshake() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("codex");
            std::fs::write(
                &path,
                "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\nsleep 30\n",
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            warm_up(&path);
            let connector = SpawnConnector::new(
                Supervisor::new(),
                ConnectionConfig {
                    initialize_timeout: Duration::from_millis(200),
                    ..ConnectionConfig::default()
                },
            );
            let err = connector
                .connect(&SpawnProfile::new(&path, PermissionMode::Ask, [], []))
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    CodexError::Timeout {
                        method: "initialize"
                    }
                ),
                "{err:?}"
            );
        }
    }

    #[cfg(windows)]
    mod win_tests {
        use super::super::*;

        #[test]
        fn windows_minimal_scope_includes_system_vars_and_matches_prefixes_ci() {
            let present = [
                "openai_api_key",
                "Codex_Home",
                "my_openai_var",
                "AWS_SECRET_ACCESS_KEY",
            ]
            .map(OsString::from);
            let names: Vec<String> = EnvScope::Minimal
                .allowed_names(present.into_iter())
                .unwrap()
                .into_iter()
                .map(|n| n.to_string_lossy().into_owned())
                .collect();
            for expected in [
                "SYSTEMROOT",
                "USERPROFILE",
                "LOCALAPPDATA",
                "PATHEXT",
                "openai_api_key",
                "Codex_Home",
            ] {
                assert!(
                    names.iter().any(|n| n == expected),
                    "{expected} must be in Windows minimal allowlist"
                );
            }
            for excluded in ["my_openai_var", "AWS_SECRET_ACCESS_KEY"] {
                assert!(
                    !names.iter().any(|n| n == excluded),
                    "{excluded} must stay outside Windows minimal allowlist"
                );
            }
        }

        #[test]
        fn windows_env_removals_match_reserved_and_session_names_ci() {
            use fleet_core::session_credential::SESSION_CREDENTIAL_ENV;
            use fleet_harness::endpoint::CODEX_KEY_ENV;

            let profile = SpawnProfile::new(
                "codex.exe",
                PermissionMode::Ask,
                [],
                [
                    ("other_gateway_key".to_owned(), Some("v".to_owned())),
                    ("session_var".to_owned(), Some("old".to_owned())),
                    ("APP_\u{00E9}".to_owned(), Some("config".to_owned())),
                    ("REMOVE_\u{00E9}".to_owned(), Some("keep".to_owned())),
                ],
            )
            .with_session_env(vec![
                ("FLEET_SESSION_ONLY".into(), Some("v".into())),
                ("SESSION_VAR".into(), Some("new".into())),
                ("app_\u{00C9}".into(), Some("session".into())),
            ]);
            assert_eq!(
                profile
                    .env()
                    .iter()
                    .filter(|(k, _)| k.eq_ignore_ascii_case("SESSION_VAR"))
                    .collect::<Vec<_>>(),
                vec![&("SESSION_VAR".to_owned(), Some("new".to_owned()))]
            );
            assert_eq!(
                profile
                    .env()
                    .iter()
                    .filter(|(k, _)| k.to_uppercase() == "APP_\u{00C9}")
                    .collect::<Vec<_>>(),
                vec![&("app_\u{00C9}".to_owned(), Some("session".to_owned()))]
            );
            let removals: BTreeSet<String> = [
                "path".to_owned(),
                "home".to_owned(),
                "user".to_owned(),
                "shell".to_owned(),
                "tmpdir".to_owned(),
                "lang".to_owned(),
                "systemroot".to_owned(),
                "windir".to_owned(),
                "comspec".to_owned(),
                "pathext".to_owned(),
                "userprofile".to_owned(),
                "appdata".to_owned(),
                "localappdata".to_owned(),
                "temp".to_owned(),
                "tmp".to_owned(),
                SESSION_CREDENTIAL_ENV.to_ascii_lowercase(),
                CODEX_KEY_ENV.to_ascii_lowercase(),
                "fleet_session_only".to_owned(),
                "OTHER_GATEWAY_KEY".to_owned(),
                "APP_\u{00E9}".to_owned(),
                "remove_\u{00C9}".to_owned(),
            ]
            .into_iter()
            .collect();
            let updated = profile.with_env_removals(&removals);
            assert_eq!(
                updated
                    .env()
                    .iter()
                    .filter(|(k, _)| k.eq_ignore_ascii_case("OTHER_GATEWAY_KEY"))
                    .collect::<Vec<_>>(),
                vec![&("OTHER_GATEWAY_KEY".to_owned(), None)]
            );
            assert_eq!(
                updated
                    .env()
                    .iter()
                    .filter(|(k, _)| k.to_uppercase() == "APP_\u{00C9}")
                    .collect::<Vec<_>>(),
                vec![&("app_\u{00C9}".to_owned(), Some("session".to_owned()))]
            );
            assert_eq!(
                updated
                    .env()
                    .iter()
                    .filter(|(k, _)| k.to_uppercase() == "REMOVE_\u{00C9}")
                    .collect::<Vec<_>>(),
                vec![&("remove_\u{00C9}".to_owned(), None)]
            );
            for kept in [
                "path",
                "home",
                "user",
                "shell",
                "tmpdir",
                "lang",
                "systemroot",
                "windir",
                "comspec",
                "pathext",
                "userprofile",
                "appdata",
                "localappdata",
                "temp",
                "tmp",
                "fleet_session_only",
                &SESSION_CREDENTIAL_ENV.to_ascii_lowercase(),
                &CODEX_KEY_ENV.to_ascii_lowercase(),
            ] {
                assert!(
                    !updated
                        .env()
                        .iter()
                        .any(|(k, v)| k.eq_ignore_ascii_case(kept) && v.is_none()),
                    "{kept} must not be cleared by removals"
                );
            }
            assert_ne!(
                WinEnvKey::from_name("OPENAI_KEY"),
                WinEnvKey::from_name("OPENAI_\u{212a}EY")
            );
            assert_ne!(
                WinEnvKey::from_name("CODEX_SS"),
                WinEnvKey::from_name("CODEX_\u{00df}")
            );
            assert_ne!(
                WinEnvKey::from_name("SHELL"),
                WinEnvKey::from_name("\u{017f}hell")
            );
            assert_ne!(
                WinEnvKey::from_name("WINDIR"),
                WinEnvKey::from_name("W\u{0131}NDIR")
            );
        }

        #[tokio::test]
        async fn windows_missing_binary_and_batch_script_errors() {
            let connector = SpawnConnector::new(Supervisor::new(), ConnectionConfig::default());
            let missing = connector
                .connect(&SpawnProfile::new(
                    r"C:\nonexistent-fleet-codex\codex.exe",
                    PermissionMode::Ask,
                    [],
                    [],
                ))
                .await
                .unwrap_err();
            assert!(
                matches!(missing, CodexError::MissingStartFile(_)),
                "{missing:?}"
            );

            let dir = tempfile::tempdir().unwrap();
            let batch = dir.path().join("codex.cmd");
            std::fs::write(&batch, "@echo off\r\nexit /b 0\r\n").unwrap();
            let launch = connector
                .connect(&SpawnProfile::new(&batch, PermissionMode::Ask, [], []))
                .await
                .unwrap_err();
            assert!(matches!(launch, CodexError::Launch { .. }), "{launch:?}");
        }

        #[tokio::test]
        async fn windows_codex_home_spellings_and_essential_vars_spawn_policy() {
            use tokio::io::{AsyncBufReadExt as _, BufReader};

            const HELPER_ENV: &str = "FLEET_CODEX_SPAWN_SUPPRESS_HELPER";
            const AMBIENT_PARENT_ENV: &str = "FLEET_CODEX_AMBIENT_PARENT_MODE";
            const TEST_NAME: &str = "process::tests::win_tests::windows_codex_home_spellings_and_essential_vars_spawn_policy";

            if std::env::var_os(HELPER_ENV).is_some() {
                use std::io::Write as _;
                let read = |k: &str| std::env::var(k).unwrap_or_else(|_| "<missing>".to_owned());
                let mut out = std::io::stdout();
                writeln!(out, "ENV_CODEX_HOME={}", read("CODEX_HOME")).unwrap();
                writeln!(out, "ENV_REJECTED_KEY={}", read("OPENAI_REJECTED_TOKEN")).unwrap();
                writeln!(out, "ENV_HOME={}", read("HOME")).unwrap();
                writeln!(out, "ENV_SYSTEMROOT={}", read("SYSTEMROOT")).unwrap();
                out.flush().unwrap();
                return;
            }

            if let Ok(mode) = std::env::var(AMBIENT_PARENT_ENV) {
                let removals = GatewayEnvNames::default();
                match mode.as_str() {
                    "exact" => {
                        removals.write().extend([
                            "CODEX_HOME".to_owned(),
                            "OPENAI_REJECTED_TOKEN".to_owned(),
                            "home".to_owned(),
                            "systemroot".to_owned(),
                        ]);
                    }
                    "mixed" => {
                        removals.write().extend([
                            "Codex_Home".to_owned(),
                            "OPENAI_REJECTED_TOKEN".to_owned(),
                            "HOME".to_owned(),
                            "SYSTEMROOT".to_owned(),
                        ]);
                    }
                    "unlisted" => {
                        removals
                            .write()
                            .extend(["OPENAI_REJECTED_TOKEN".to_owned(), "home".to_owned()]);
                    }
                    other => panic!("unexpected mode: {other}"),
                }
                let exe = std::env::current_exe().unwrap();
                let supervisor = Supervisor::new();
                let run_child = |profile: SpawnProfile| {
                    let removals = Arc::clone(&removals);
                    let exe = exe.clone();
                    let supervisor = supervisor.clone();
                    async move {
                        let (env, protected) = build_spawn_env(&profile, Some(&removals));
                        let spec = SpawnSpec::new(&exe)
                            .arg("--exact")
                            .arg(TEST_NAME)
                            .arg("--nocapture")
                            .env(env)
                            .stdin(fleet_proc::StdioMode::Null);
                        let mut child = supervisor
                            .spawn_with_env_removals(spec, Some(removals.as_ref()), &protected)
                            .expect("spawn helper");
                        let stdout = child.take_stdout().expect("stdout");
                        let mut lines = BufReader::new(stdout).lines();
                        let (mut codex_home, mut rejected_key, mut home, mut systemroot) =
                            (None, None, None, None);
                        while let Some(line) = lines.next_line().await.expect("read stdout") {
                            if let Some(v) = line.strip_prefix("ENV_CODEX_HOME=") {
                                codex_home = Some(v.to_owned());
                            } else if let Some(v) = line.strip_prefix("ENV_REJECTED_KEY=") {
                                rejected_key = Some(v.to_owned());
                            } else if let Some(v) = line.strip_prefix("ENV_HOME=") {
                                home = Some(v.to_owned());
                            } else if let Some(v) = line.strip_prefix("ENV_SYSTEMROOT=") {
                                systemroot = Some(v.to_owned());
                            }
                        }
                        let status = child.wait().await.expect("wait helper");
                        assert!(status.success(), "helper failed: {status:?}");
                        (
                            codex_home.expect("ENV_CODEX_HOME"),
                            rejected_key.expect("ENV_REJECTED_KEY"),
                            home.expect("ENV_HOME"),
                            systemroot.expect("ENV_SYSTEMROOT"),
                        )
                    }
                };

                // Also verify direct build_spawn_env without pre-applied with_env_removals
                // (the path hit when removals grow before OS spawn).
                let live_unrouted = SpawnProfile::new(&exe, PermissionMode::Ask, [], [])
                    .with_session_env(vec![(HELPER_ENV.to_owned(), Some("1".to_owned()))]);
                let (codex_home, rejected_key, home, systemroot) = run_child(live_unrouted).await;
                if mode == "unlisted" {
                    assert_eq!(codex_home, r"C:\ambient\codex-home");
                } else {
                    assert_eq!(codex_home, "<missing>");
                }
                assert_eq!(rejected_key, "<missing>");
                assert_eq!(home, r"C:\ambient\home");
                assert_ne!(systemroot, "<missing>");

                let unrouted = SpawnProfile::new(&exe, PermissionMode::Ask, [], [])
                    .with_session_env(vec![(HELPER_ENV.to_owned(), Some("1".to_owned()))])
                    .with_env_removals(&removals.read());
                let (codex_home, rejected_key, home, systemroot) = run_child(unrouted).await;
                if mode == "unlisted" {
                    assert_eq!(codex_home, r"C:\ambient\codex-home");
                } else {
                    assert_eq!(codex_home, "<missing>");
                }
                assert_eq!(rejected_key, "<missing>");
                assert_eq!(home, r"C:\ambient\home");
                assert_ne!(systemroot, "<missing>");

                let explicit = SpawnProfile::new(&exe, PermissionMode::Ask, [], [])
                    .with_session_env(vec![
                        (HELPER_ENV.to_owned(), Some("1".to_owned())),
                        (
                            "CODEX_HOME".to_owned(),
                            Some(r"C:\fleet\explicit-codex".to_owned()),
                        ),
                    ])
                    .with_env_removals(&removals.read());
                let (codex_home, rejected_key, home, systemroot) = run_child(explicit).await;
                assert_eq!(codex_home, r"C:\fleet\explicit-codex");
                assert_eq!(rejected_key, "<missing>");
                assert_eq!(home, r"C:\ambient\home");
                assert_ne!(systemroot, "<missing>");
                return;
            }

            // Both exact CODEX_HOME and mixed-case Codex_Home exclude ambient CODEX_HOME
            // from the minimal allowlist while keeping essential vars intact.
            for spelling in ["CODEX_HOME", "Codex_Home", "codex_home"] {
                let suppressed: HashSet<WinEnvKey> = [WinEnvKey::from_name(spelling)].into();
                let filtered: Vec<String> = EnvScope::Minimal
                    .allowed_names_excluding(
                        ["Codex_Home", "CODEX_HOME", "CODEX_CA_CERT"]
                            .into_iter()
                            .map(OsString::from),
                        &suppressed,
                    )
                    .unwrap()
                    .into_iter()
                    .map(|n| n.to_string_lossy().into_owned())
                    .collect();
                assert!(
                    !filtered
                        .iter()
                        .any(|n| n.eq_ignore_ascii_case("CODEX_HOME")),
                    "suppressed {spelling} must be omitted from minimal allowlist: {filtered:?}"
                );
                assert!(filtered.iter().any(|n| n == "CODEX_CA_CERT"));
            }

            // Drive real ambient env inheritance through a child helper without unsafe set_var.
            let exe = std::env::current_exe().unwrap();
            for mode in ["exact", "mixed", "unlisted"] {
                let output = std::process::Command::new(&exe)
                    .args(["--exact", TEST_NAME, "--nocapture"])
                    .env(AMBIENT_PARENT_ENV, mode)
                    .env("CODEX_HOME", r"C:\ambient\codex-home")
                    .env("OPENAI_REJECTED_TOKEN", "ambient-rejected-token")
                    .env("HOME", r"C:\ambient\home")
                    .output()
                    .expect("run ambient parent helper");
                assert!(
                    output.status.success(),
                    "mode {mode} failed:\nstdout:\n{}\nstderr:\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }

        #[tokio::test]
        async fn windows_spawn_env_precedence_matches_fleet_proc_key_folding() {
            use tokio::io::{AsyncBufReadExt as _, BufReader};

            const HELPER_ENV: &str = "FLEET_CODEX_PRECEDENCE_HELPER";
            const TEST_NAME: &str = "process::tests::win_tests::windows_spawn_env_precedence_matches_fleet_proc_key_folding";

            if std::env::var_os(HELPER_ENV).is_some() {
                use std::io::Write as _;
                let read = |k: &str| std::env::var(k).unwrap_or_else(|_| "<missing>".to_owned());
                let mut out = std::io::stdout();
                writeln!(out, "ENV_APP_SS={}", read("APP_SS")).unwrap();
                writeln!(out, "ENV_APP_SHARP_S={}", read("APP_\u{00df}")).unwrap();
                writeln!(out, "ENV_APP_ASCII={}", read("APP_ASCII_CASE")).unwrap();
                writeln!(out, "ENV_APP_EACUTE={}", read("APP_\u{00e9}")).unwrap();
                out.flush().unwrap();
                return;
            }

            let exe = std::env::current_exe().unwrap();
            let supervisor = Supervisor::new();
            let profile = SpawnProfile::new(
                &exe,
                PermissionMode::Ask,
                [],
                [
                    ("APP_\u{00df}".to_owned(), Some("config-sharp-s".to_owned())),
                    ("app_ascii_case".to_owned(), Some("config-ascii".to_owned())),
                    ("APP_\u{00e9}".to_owned(), Some("config-e-acute".to_owned())),
                ],
            )
            .with_session_env(vec![
                (HELPER_ENV.to_owned(), Some("1".to_owned())),
                ("APP_SS".to_owned(), Some("session-ss".to_owned())),
                (
                    "APP_ASCII_CASE".to_owned(),
                    Some("session-ascii".to_owned()),
                ),
                (
                    "app_\u{00c9}".to_owned(),
                    Some("session-e-acute".to_owned()),
                ),
            ]);

            let (env, protected) = build_spawn_env(&profile, None);
            let spec = SpawnSpec::new(&exe)
                .arg("--exact")
                .arg(TEST_NAME)
                .arg("--nocapture")
                .env(env)
                .stdin(fleet_proc::StdioMode::Null);
            let mut child = supervisor
                .spawn_with_env_removals(spec, None, &protected)
                .expect("spawn precedence helper");
            let stdout = child.take_stdout().expect("stdout");
            let mut lines = BufReader::new(stdout).lines();
            let (mut ss, mut sharp_s, mut ascii, mut eacute) = (None, None, None, None);
            while let Some(line) = lines.next_line().await.expect("read stdout") {
                if let Some(v) = line.strip_prefix("ENV_APP_SS=") {
                    ss = Some(v.to_owned());
                } else if let Some(v) = line.strip_prefix("ENV_APP_SHARP_S=") {
                    sharp_s = Some(v.to_owned());
                } else if let Some(v) = line.strip_prefix("ENV_APP_ASCII=") {
                    ascii = Some(v.to_owned());
                } else if let Some(v) = line.strip_prefix("ENV_APP_EACUTE=") {
                    eacute = Some(v.to_owned());
                }
            }
            let status = child.wait().await.expect("wait helper");
            assert!(status.success(), "helper failed: {status:?}");
            assert_eq!(ss.as_deref(), Some("session-ss"));
            assert_eq!(sharp_s.as_deref(), Some("config-sharp-s"));
            assert_eq!(ascii.as_deref(), Some("session-ascii"));
            assert_eq!(eacute.as_deref(), Some("session-e-acute"));
        }
    }

    #[test]
    fn env_removals_keep_protected_and_drop_unprotected_batch() {
        let mut removals: BTreeSet<String> = (0..128).map(|i| format!("GATEWAY_VAR_{i}")).collect();
        for &reserved in RESERVED_CODEX_ENV_NAMES {
            removals.insert(reserved.to_owned());
        }
        #[cfg(windows)]
        {
            for essential in ["systemroot", "userprofile", "appdata", "temp", "home"] {
                removals.insert(essential.to_owned());
            }
        }
        removals.insert("APP_\u{00E9}".to_owned());
        #[cfg(windows)]
        removals.insert("app_\u{00C9}".to_owned());

        let profile = SpawnProfile::new(
            "codex",
            PermissionMode::Ask,
            [],
            [("GATEWAY_VAR_0".to_owned(), Some("old".to_owned()))],
        )
        .with_session_env(vec![("APP_\u{00E9}".to_owned(), Some("kept".to_owned()))]);

        let updated = profile.with_env_removals(&removals);
        assert!(
            updated
                .env()
                .iter()
                .any(|(k, v)| k == "APP_\u{00E9}" && v.as_deref() == Some("kept"))
        );
        for &reserved in RESERVED_CODEX_ENV_NAMES {
            #[cfg(windows)]
            if reserved.eq_ignore_ascii_case(CODEX_HOME_ENV) {
                assert!(
                    updated
                        .env()
                        .iter()
                        .any(|(k, v)| k.eq_ignore_ascii_case(CODEX_HOME_ENV) && v.is_none()),
                    "exact CODEX_HOME in removals must suppress ambient CODEX_HOME without session assignment"
                );
                continue;
            }
            assert!(
                !updated
                    .env()
                    .iter()
                    .any(|(k, v)| k == reserved && v.is_none()),
                "{reserved} must stay protected"
            );
        }
        #[cfg(windows)]
        for essential in ["systemroot", "userprofile", "appdata", "temp", "home"] {
            assert!(
                !updated
                    .env()
                    .iter()
                    .any(|(k, v)| k.eq_ignore_ascii_case(essential) && v.is_none()),
                "{essential} must stay protected"
            );
        }
        let dropped = updated
            .env()
            .iter()
            .filter(|(k, v)| k.starts_with("GATEWAY_VAR_") && v.is_none())
            .count();
        assert_eq!(dropped, 128);
    }
}
