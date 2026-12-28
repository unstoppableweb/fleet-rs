//! Declarative description of a child to spawn.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Path, PathBuf};

/// Environment variables that are generally safe to pass to an untrusted-ish
/// child when starting from a clean environment.
pub const SAFE_ENV_ALLOWLIST: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "LC_CTYPE", "TERM", "TMPDIR", "SHELL",
    "TZ",
];

pub const HARNESS_FALLBACK_DIRS: [&str; 2] = ["/opt/homebrew/bin", "/usr/local/bin"];

/// Where the child's environment starts from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum EnvBase {
    /// Everything the parent has (default).
    #[default]
    Inherit,
    /// Nothing at all.
    Clean,
    /// Nothing, plus the named variables copied from the parent if present.
    Allowlist(Vec<OsString>),
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum EnvOp {
    Set(OsString, OsString),
    Remove(OsString),
}

/// Environment policy: a base, then ordered explicit `set`/`remove` edits.
///
/// Later edits win over earlier ones. The default is [`EnvPolicy::inherit`].
#[derive(Clone, Default, PartialEq, Eq)]
pub struct EnvPolicy {
    base: EnvBase,
    ops: Vec<EnvOp>,
    inherited: usize,
}

impl EnvPolicy {
    /// Inherit the parent's whole environment.
    #[must_use]
    pub fn inherit() -> Self {
        Self::default()
    }

    /// Start from an empty environment.
    #[must_use]
    pub fn clean() -> Self {
        Self {
            base: EnvBase::Clean,
            ..Self::default()
        }
    }

    pub fn snapshot(vars: &[(OsString, OsString)]) -> Self {
        let mut policy = vars
            .iter()
            .fold(Self::clean(), |p, (name, value)| p.set(name, value));
        policy.inherited = vars.len();
        policy
    }

    pub(crate) fn stderr_values(self) -> Vec<(String, String)> {
        const READABLE: &[&str] = &[
            "FLEET_HOME",
            "FLEET_SESSION_HOME",
            "FLEET_SESSION_ID",
            "PATH",
            "HOME",
            "PWD",
            "USERPROFILE",
            "SYSTEMROOT",
            "WINDIR",
            "FERRIC_HOME",
            "FERRIC_PRUNE_SWEEP",
            "CARGO_BUILD_JOBS",
            "CARGO_INCREMENTAL",
            "CLAUDE_ENV_FILE",
            "CLAUDE_CODE_ENTRYPOINT",
            "CLAUDE_CODE_SDK_READS_SESSION_STATE",
            "MODEL_PROVIDER",
        ];
        let mut values = Vec::new();
        let mut add = |name: OsString, value: OsString, inherited: bool| {
            let text = value.to_string_lossy();
            let mut found = Vec::new();
            let mut address = |url: &str, part: &str| {
                let (scheme, _) = url.split_once("://").unwrap_or_default();
                let Some((login, host)) = part.rsplit_once('@') else {
                    return;
                };
                let (user, pass) = login.split_once(':').unwrap_or_default();
                let host = host.split(['/', '?', '#']).next().unwrap_or_default();
                let ok = |ch: char| ch.is_alphanumeric() || ".-_:[]".contains(ch);
                let bare = user != "mailto" && !host.is_empty() && host.chars().all(ok);
                if !pass.is_empty()
                    && !user.contains(['/', '?', '#'])
                    && (bare || !scheme.is_empty())
                {
                    found.push((url.to_owned(), pass.to_owned()));
                }
            };
            // The complete value first: a password can hold a separator of a list.
            if let Some((_, rest)) = text.split_once("://") {
                address(
                    &text,
                    rest.split(['/', '?', '#']).next().unwrap_or_default(),
                );
            }
            for url in text.split(|ch: char| ",;|".contains(ch) || ch.is_whitespace()) {
                let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
                address(url, rest.split(['/', '?', '#']).next().unwrap_or_default());
                address(url, rest);
            }
            found.dedup();
            for (url, pass) in found {
                let key = name.to_string_lossy().into_owned();
                if pass.chars().filter(|ch| !ch.is_whitespace()).count() >= 8 {
                    values.push((key.clone(), pass));
                }
                values.push((key, url));
            }
            #[cfg(windows)]
            let readable = |key: &str| crate::windows_env_key_eq(&name, OsStr::new(key));
            #[cfg(not(windows))]
            let readable = |key: &str| name == key;
            if READABLE.iter().copied().any(readable) {
                return;
            }
            let name = name.to_string_lossy();
            if inherited {
                let lower = name.to_ascii_lowercase();
                if !["key", "token", "secret", "password", "credential"]
                    .iter()
                    .any(|part| lower.contains(part))
                {
                    return;
                }
            }
            let value = value
                .into_string()
                .unwrap_or_else(|raw| raw.to_string_lossy().into_owned());
            let mut visible = value.chars().filter(|ch| !ch.is_whitespace());
            if visible.nth(7).is_some() {
                values.push((name.into_owned(), value));
            }
        };
        for (index, op) in self.ops.into_iter().enumerate() {
            if let EnvOp::Set(name, value) = op {
                add(name, value, index < self.inherited);
            }
        }
        match self.base {
            EnvBase::Clean => {}
            EnvBase::Inherit => {
                for (name, value) in std::env::vars_os() {
                    add(name, value, true);
                }
            }
            EnvBase::Allowlist(names) => {
                for name in names {
                    if let Some(value) = std::env::var_os(&name) {
                        add(name, value, true);
                    }
                }
            }
        }
        values
    }

    /// Start empty, then copy only the named variables from the parent.
    #[must_use]
    pub fn allowlist<I, S>(names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let names = names
            .into_iter()
            .map(|n| n.as_ref().to_os_string())
            .collect();
        Self {
            base: EnvBase::Allowlist(names),
            ..Self::default()
        }
    }

    /// [`EnvPolicy::allowlist`] over [`SAFE_ENV_ALLOWLIST`].
    #[must_use]
    pub fn safe_defaults() -> Self {
        Self::allowlist(SAFE_ENV_ALLOWLIST)
    }

    /// Append missing Unix fallback directories to the effective nonempty PATH.
    #[must_use]
    pub fn with_harness_path(self) -> Self {
        let path = match self.ops.iter().rev().find(|op| match op {
            EnvOp::Set(name, _) | EnvOp::Remove(name) => name == "PATH",
        }) {
            Some(EnvOp::Set(_, path)) => Some(path.clone()),
            Some(EnvOp::Remove(_)) => return self,
            None => match &self.base {
                EnvBase::Clean => None,
                EnvBase::Allowlist(names) if !names.iter().any(|name| name == "PATH") => None,
                _ => std::env::var_os("PATH"),
            },
        };
        match path.as_deref().and_then(harness_path) {
            Some(normalized) if path.as_ref() != Some(&normalized) => self.set("PATH", normalized),
            _ => self,
        }
    }

    /// Set (or override) a variable.
    #[must_use]
    pub fn set(mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> Self {
        self.ops.push(EnvOp::Set(
            key.as_ref().to_os_string(),
            value.as_ref().to_os_string(),
        ));
        self
    }

    /// Remove a variable (even one the base would have provided).
    #[must_use]
    pub fn remove(mut self, key: impl AsRef<OsStr>) -> Self {
        self.ops.push(EnvOp::Remove(key.as_ref().to_os_string()));
        self
    }

    /// Apply the policy to a command.
    pub fn apply(&self, cmd: &mut tokio::process::Command) {
        match &self.base {
            EnvBase::Inherit => {}
            EnvBase::Clean => {
                cmd.env_clear();
            }
            EnvBase::Allowlist(names) => {
                cmd.env_clear();
                for name in names {
                    if let Some(value) = std::env::var_os(name) {
                        cmd.env(name, value);
                    }
                }
            }
        }
        for op in &self.ops {
            match op {
                EnvOp::Set(k, v) => {
                    cmd.env(k, v);
                }
                EnvOp::Remove(k) => {
                    cmd.env_remove(k);
                }
            }
        }
    }

    #[cfg(windows)]
    pub(crate) fn base(&self) -> &EnvBase {
        &self.base
    }

    #[cfg(windows)]
    pub(crate) fn ops(&self) -> &[EnvOp] {
        &self.ops
    }
}

/// Append fixed Unix fallback directories to a nonempty PATH.
pub fn harness_path(path: &OsStr) -> Option<OsString> {
    if !cfg!(unix) || path.is_empty() {
        return None;
    }
    let mut entries: Vec<_> = std::env::split_paths(path).collect();
    for dir in HARNESS_FALLBACK_DIRS.map(PathBuf::from) {
        if !entries.contains(&dir) {
            entries.push(dir);
        }
    }
    std::env::join_paths(entries).ok()
}

impl fmt::Debug for EnvPolicy {
    /// Shows variable *names* only: values may be secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let set: Vec<&OsString> = self
            .ops
            .iter()
            .filter_map(|op| {
                if let EnvOp::Set(k, _) = op {
                    Some(k)
                } else {
                    None
                }
            })
            .collect();
        let removed: Vec<&OsString> = self
            .ops
            .iter()
            .filter_map(|op| {
                if let EnvOp::Remove(k) = op {
                    Some(k)
                } else {
                    None
                }
            })
            .collect();
        f.debug_struct("EnvPolicy")
            .field("base", &self.base)
            .field("set_keys", &set)
            .field("removed", &removed)
            .field("inherited", &self.inherited)
            .finish()
    }
}

/// How a standard stream of the child is wired.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StdioMode {
    /// A pipe to/from the supervisor (default).
    #[default]
    Piped,
    /// `/dev/null`.
    Null,
}

impl From<StdioMode> for std::process::Stdio {
    fn from(mode: StdioMode) -> Self {
        match mode {
            StdioMode::Piped => Self::piped(),
            StdioMode::Null => Self::null(),
        }
    }
}

/// CPU scheduling hint for the whole child group.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Priority {
    /// Inherit the daemon's priority (default).
    #[default]
    Normal,
    /// Nice +10 via `setpriority(PRIO_PGRP)` on Unix, applied right after
    /// spawn (a few instructions of the child's life run at normal priority).
    /// A documented no-op on other platforms.
    Background,
}

/// Everything needed to start one child. Build with the chained setters.
#[derive(Debug, Clone)]
pub struct SpawnSpec {
    /// Asked about the original stderr text; only the answer is kept.
    pub stderr_probe: Option<fn(&str) -> bool>,
    pub(crate) program: OsString,
    pub(crate) args: Vec<OsString>,
    pub(crate) cwd: Option<PathBuf>,
    pub(crate) env: EnvPolicy,
    pub(crate) stdin: StdioMode,
    pub(crate) stdout: StdioMode,
    pub(crate) stderr: StdioMode,
    pub(crate) label: Option<String>,
    pub(crate) priority: Priority,
    pub(crate) stderr_tail_bytes: Option<usize>,
    pub(crate) log_stderr: bool,
    pub(crate) private_stderr: bool,
}

impl SpawnSpec {
    /// Start a spec for `program` (resolved via `PATH` of the *parent*).
    #[must_use]
    pub fn new(program: impl AsRef<OsStr>) -> Self {
        Self {
            program: program.as_ref().to_os_string(),
            stderr_probe: None,
            args: Vec::new(),
            cwd: None,
            env: EnvPolicy::default(),
            stdin: StdioMode::Piped,
            stdout: StdioMode::Piped,
            stderr: StdioMode::Piped,
            label: None,
            priority: Priority::Normal,
            stderr_tail_bytes: None,
            log_stderr: true,
            private_stderr: false,
        }
    }

    /// Append one argument.
    #[must_use]
    pub fn arg(mut self, arg: impl AsRef<OsStr>) -> Self {
        self.args.push(arg.as_ref().to_os_string());
        self
    }

    /// Append several arguments.
    #[must_use]
    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.args
            .extend(args.into_iter().map(|a| a.as_ref().to_os_string()));
        self
    }

    /// Working directory.
    #[must_use]
    pub fn cwd(mut self, dir: impl AsRef<Path>) -> Self {
        self.cwd = Some(dir.as_ref().to_path_buf());
        self
    }

    /// Replace the environment policy.
    #[must_use]
    pub fn env(mut self, policy: EnvPolicy) -> Self {
        self.env = policy;
        self
    }

    /// Environment policy the supervisor applies to the child.
    #[must_use]
    pub fn env_policy(&self) -> &EnvPolicy {
        &self.env
    }

    /// Shorthand: set one variable on the current policy.
    #[must_use]
    pub fn set_env(mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> Self {
        self.env = self.env.set(key, value);
        self
    }

    /// Shorthand: remove one variable on the current policy.
    #[must_use]
    pub fn remove_env(mut self, key: impl AsRef<OsStr>) -> Self {
        self.env = self.env.remove(key);
        self
    }

    /// Wire stdin (default [`StdioMode::Piped`]).
    #[must_use]
    pub fn stdin(mut self, mode: StdioMode) -> Self {
        self.stdin = mode;
        self
    }

    /// Wire stdout (default [`StdioMode::Piped`]).
    #[must_use]
    pub fn stdout(mut self, mode: StdioMode) -> Self {
        self.stdout = mode;
        self
    }

    /// Wire stderr (default [`StdioMode::Piped`]).
    #[must_use]
    pub fn stderr(mut self, mode: StdioMode) -> Self {
        self.stderr = mode;
        self
    }

    /// Human label used in logs and the registry (default: program basename).
    #[must_use]
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// Scheduling hint.
    #[must_use]
    pub fn priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// Override the stderr ring capacity for this child.
    #[must_use]
    pub fn stderr_tail_bytes(mut self, bytes: usize) -> Self {
        self.stderr_tail_bytes = Some(bytes);
        self
    }

    /// Capture stderr for caller-side redaction without forwarding it to tracing.
    #[must_use]
    pub fn capture_only_stderr(mut self) -> Self {
        self.log_stderr = false;
        self
    }

    /// Keep the full byte tail without forwarding stderr to tracing.
    #[must_use]
    pub fn private_stderr(mut self) -> Self {
        self.private_stderr = true;
        self.capture_only_stderr()
    }

    /// The program being run.
    #[must_use]
    pub fn program(&self) -> &OsStr {
        &self.program
    }

    pub(crate) fn resolved_label(&self) -> String {
        self.label.clone().unwrap_or_else(|| {
            Path::new(&self.program)
                .file_name()
                .unwrap_or(&self.program)
                .to_string_lossy()
                .into_owned()
        })
    }
}

#[test]
fn readable_path_uses_platform_case() {
    let policy = EnvPolicy::clean().set("Path", "/fixture/bin");
    assert_eq!(policy.stderr_values().is_empty(), cfg!(windows));
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    async fn assert_child_path(policy: EnvPolicy, expected: &str) -> crate::Result<()> {
        let child = crate::Supervisor::new().spawn(
            SpawnSpec::new("/bin/sh")
                .args(["-c", "test \"${PATH-}\" = \"$1\"", "fixture", expected])
                .env(policy),
        )?;
        assert!(child.wait().await?.success(), "unexpected child PATH");
        Ok(())
    }

    #[tokio::test]
    async fn harness_child_path_adds_fallbacks() {
        const FIXTURE: &str = "FLEET_SYNTHETIC_PATH_FIXTURE";
        if std::env::var_os(FIXTURE).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "spec::tests::harness_child_path_adds_fallbacks"])
                .env_clear()
                .env(FIXTURE, "1")
                .env("PATH", "/fixture/bin")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        for policy in [EnvPolicy::safe_defaults(), EnvPolicy::inherit()] {
            assert_child_path(
                policy.with_harness_path(),
                "/fixture/bin:/opt/homebrew/bin:/usr/local/bin",
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn harness_child_path_keeps_order_without_duplicates() {
        let policy = EnvPolicy::clean().set("PATH", "/fixture/first:/usr/local/bin:/fixture/last");
        assert_child_path(
            policy.with_harness_path().with_harness_path(),
            "/fixture/first:/usr/local/bin:/fixture/last:/opt/homebrew/bin",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn harness_child_path_explicit_override_wins() {
        assert_child_path(
            EnvPolicy::clean()
                .set("PATH", "/fixture/bin")
                .with_harness_path()
                .set("PATH", "/explicit/first:/explicit/last"),
            "/explicit/first:/explicit/last",
        )
        .await
        .unwrap();
    }

    #[test]
    fn harness_child_path_explicit_removal_wins() {
        let policy = EnvPolicy::clean()
            .set("PATH", "/fixture/bin")
            .with_harness_path()
            .remove("PATH");
        assert!(
            env_of(&policy).get("PATH").is_none_or(Option::is_none),
            "explicit PATH removal must win"
        );
        let policy = EnvPolicy::inherit()
            .set("PATH", "/fixture/bin")
            .remove("PATH");
        assert_eq!(env_of(&policy.with_harness_path()).get("PATH"), Some(&None));
    }

    #[test]
    fn harness_child_path_leaves_missing_or_empty_path_alone() {
        for policy in [EnvPolicy::clean(), EnvPolicy::clean().set("PATH", "")] {
            assert_eq!(
                policy.clone().with_harness_path(),
                policy,
                "missing or empty PATH must remain unchanged"
            );
        }
    }

    fn env_of(policy: &EnvPolicy) -> std::collections::HashMap<String, Option<String>> {
        let mut cmd = tokio::process::Command::new("true");
        policy.apply(&mut cmd);
        cmd.as_std()
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.map(|v| v.to_string_lossy().into_owned()),
                )
            })
            .collect()
    }

    #[test]
    fn allowlist_copies_only_named_and_edits_apply_in_order() {
        let p = EnvPolicy::allowlist(["PATH"])
            .set("A", "1")
            .set("A", "2")
            .remove("B");
        let env = env_of(&p);
        assert_eq!(env.get("A"), Some(&Some("2".to_string())));
        assert!(env.get("B").is_none_or(Option::is_none));
        assert!(env.contains_key("PATH"));
        assert!(!env.contains_key("HOME"));
    }

    #[test]
    fn debug_hides_values() {
        let p = EnvPolicy::clean().set("TOKEN", "hunter2");
        let dbg = format!("{p:?}");
        assert!(dbg.contains("TOKEN") && !dbg.contains("hunter2"));
    }

    #[test]
    fn label_defaults_to_basename() {
        assert_eq!(SpawnSpec::new("/usr/bin/sleep").resolved_label(), "sleep");
        assert_eq!(SpawnSpec::new("x").label("y").resolved_label(), "y");
    }
}
