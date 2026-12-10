//! Declarative description of a child to spawn.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Path, PathBuf};

/// Environment variables that are generally safe to pass to an untrusted-ish
/// child when starting from a clean environment.
#[cfg(not(windows))]
pub const SAFE_ENV_ALLOWLIST: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "LC_CTYPE", "TERM", "TMPDIR", "SHELL",
    "TZ",
];

/// Environment variables that are generally safe to pass to an untrusted-ish
/// child when starting from a clean environment.
#[cfg(windows)]
pub const SAFE_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TMPDIR",
    "SHELL",
    "TZ",
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
    "TEMP",
    "TMP",
    "PATHEXT",
    "PROGRAMFILES",
    "PROGRAMFILES(X86)",
    "COMMONPROGRAMFILES",
    "SYSTEMDRIVE",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
    "HOMEDRIVE",
    "HOMEPATH",
];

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

#[derive(Debug, Clone, PartialEq, Eq)]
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
            ops: Vec::new(),
        }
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
            ops: Vec::new(),
        }
    }

    /// [`EnvPolicy::allowlist`] over [`SAFE_ENV_ALLOWLIST`].
    #[must_use]
    pub fn safe_defaults() -> Self {
        Self::allowlist(SAFE_ENV_ALLOWLIST)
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
    #[cfg(not(windows))]
    pub(crate) fn apply(&self, cmd: &mut tokio::process::Command) {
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
}

impl SpawnSpec {
    /// Start a spec for `program` (resolved via `PATH` of the *parent*).
    #[must_use]
    pub fn new(program: impl AsRef<OsStr>) -> Self {
        Self {
            program: program.as_ref().to_os_string(),
            args: Vec::new(),
            cwd: None,
            env: EnvPolicy::default(),
            stdin: StdioMode::Piped,
            stdout: StdioMode::Piped,
            stderr: StdioMode::Piped,
            label: None,
            priority: Priority::Normal,
            stderr_tail_bytes: None,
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;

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
