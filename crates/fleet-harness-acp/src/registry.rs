//! Parsing of the ACP agent registry JSON (parsing only: no network, no
//! installs).
//!
//! The registry lives at
//! `https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json`.
//! Fetching and provisioning are the daemon's job; this module turns a
//! document the daemon already has into typed entries and, given an
//! [`InstallLayout`] describing where provisioned agents live, into
//! [`AcpAgentConfig`]s. Each agent is validated independently: a bad entry is
//! reported in [`Registry::skipped`] and never poisons the rest.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

use serde::Deserialize;

use crate::agents::{AcpAgentConfig, preset_inherit};

/// Largest registry document accepted (matches what the clients that fetch it
/// enforce).
pub const MAX_REGISTRY_BYTES: usize = 1024 * 1024;
/// Most agents read from one document.
pub const MAX_REGISTRY_AGENTS: usize = 512;
/// Most `args` accepted per agent.
const MAX_ARGS: usize = 64;

/// Why a registry document or entry could not be used.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RegistryError {
    /// The document is not valid registry JSON.
    #[error("invalid registry document: {0}")]
    Document(String),
    /// The document exceeds [`MAX_REGISTRY_BYTES`].
    #[error("registry document is {0} bytes (limit {MAX_REGISTRY_BYTES})")]
    TooLarge(usize),
    /// One entry failed validation.
    #[error("invalid registry entry: {0}")]
    Entry(String),
    /// The entry cannot be turned into a launch config in this layout.
    #[error("cannot resolve agent `{id}`: {reason}")]
    Unresolvable {
        /// Agent id.
        id: String,
        /// Cause.
        reason: String,
    },
}

/// A parsed registry document.
#[derive(Debug, Clone, PartialEq)]
pub struct Registry {
    /// Registry format version string.
    pub version: String,
    /// Valid entries, in document order.
    pub agents: Vec<RegistryAgent>,
    /// `(id or index, reason)` for every dropped entry.
    pub skipped: Vec<(String, String)>,
}

/// One validated registry entry.
#[derive(Debug, Clone, PartialEq)]
pub struct RegistryAgent {
    /// Agent id (`^[a-z0-9][a-z0-9._-]*$`).
    pub id: String,
    /// Display name.
    pub name: String,
    /// Exact version.
    pub version: String,
    /// Description.
    pub description: String,
    /// How the agent is distributed.
    pub distribution: Distribution,
}

/// A distribution mechanism fleet can launch from a provisioned install.
#[derive(Clone, PartialEq)]
pub enum Distribution {
    /// An npm package pinned to an exact version.
    Npx {
        /// Package name (scoped names included).
        package: String,
        /// Exact version.
        version: String,
        /// Extra arguments after the bin path.
        args: Vec<String>,
        /// Extra environment.
        env: BTreeMap<String, String>,
    },
    /// Per-platform prebuilt binaries (`darwin-aarch64`, `linux-x86_64`, ...).
    Binary {
        /// Targets by platform key.
        targets: BTreeMap<String, BinaryTarget>,
    },
}

/// One platform's binary distribution.
#[derive(Clone, PartialEq)]
pub struct BinaryTarget {
    /// Archive URL (informational: downloading is out of scope here).
    pub archive: String,
    /// Executable path inside the archive; always `./relative` with no `..`.
    pub cmd: String,
    /// Arguments.
    pub args: Vec<String>,
    /// Environment.
    pub env: BTreeMap<String, String>,
    /// Archive checksum, if the registry provides one.
    pub sha256: Option<String>,
}

impl std::fmt::Debug for Distribution {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Npx { package, env, .. } => fmt
                .debug_struct("Npx")
                .field("package", package)
                .field("env", &env.keys())
                .finish_non_exhaustive(),
            Self::Binary { targets } => fmt.debug_tuple("Binary").field(targets).finish(),
        }
    }
}

impl std::fmt::Debug for BinaryTarget {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("BinaryTarget")
            .field("cmd", &self.cmd)
            .field("env", &self.env.keys())
            .finish_non_exhaustive()
    }
}

/// Where provisioned agents live; configuration, never hard-coded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallLayout {
    /// Node.js executable used for `npx` distributions.
    pub node: PathBuf,
    /// npm install prefix containing `node_modules/<package>`.
    pub npm_prefix: PathBuf,
    /// Root of extracted binary agents: `<root>/<id>/<version>/<cmd>`.
    pub binary_root: PathBuf,
    /// Platform key to select binary targets with.
    pub platform: String,
}

impl InstallLayout {
    /// A layout for the current platform.
    #[must_use]
    pub fn for_current_platform(
        node: impl Into<PathBuf>,
        npm_prefix: impl Into<PathBuf>,
        binary_root: impl Into<PathBuf>,
    ) -> Self {
        Self {
            node: node.into(),
            npm_prefix: npm_prefix.into(),
            binary_root: binary_root.into(),
            platform: current_platform_key(),
        }
    }
}

/// `{darwin|linux|windows}-{aarch64|x86_64}` for the running process.
#[must_use]
pub fn current_platform_key() -> String {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    };
    format!("{os}-{}", std::env::consts::ARCH)
}

#[derive(Deserialize)]
struct RawRegistry {
    #[serde(default)]
    version: String,
    agents: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
struct RawAgent {
    id: String,
    name: String,
    version: String,
    #[serde(default)]
    description: String,
    distribution: RawDistribution,
}

#[derive(Deserialize)]
struct RawDistribution {
    npx: Option<RawNpx>,
    binary: Option<BTreeMap<String, RawBinary>>,
}

#[derive(Deserialize)]
struct RawNpx {
    package: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct RawBinary {
    archive: String,
    cmd: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    sha256: Option<String>,
}

/// Parses a registry document. Entries are validated independently.
pub fn parse_registry(json: &str) -> Result<Registry, RegistryError> {
    if json.len() > MAX_REGISTRY_BYTES {
        return Err(RegistryError::TooLarge(json.len()));
    }
    let raw: RawRegistry =
        serde_json::from_str(json).map_err(|e| RegistryError::Document(e.to_string()))?;
    let mut agents = Vec::new();
    let mut skipped = Vec::new();
    for (index, value) in raw.agents.into_iter().take(MAX_REGISTRY_AGENTS).enumerate() {
        let label = value
            .get("id")
            .and_then(serde_json::Value::as_str)
            .map_or_else(|| format!("#{index}"), str::to_owned);
        match serde_json::from_value::<RawAgent>(value)
            .map_err(|e| RegistryError::Entry(e.to_string()))
            .and_then(validate_agent)
        {
            Ok(agent) => agents.push(agent),
            Err(error) => skipped.push((label, error.to_string())),
        }
    }
    Ok(Registry {
        version: raw.version,
        agents,
        skipped,
    })
}

fn validate_agent(raw: RawAgent) -> Result<RegistryAgent, RegistryError> {
    let bad = |msg: &str| Err(RegistryError::Entry(format!("{}: {msg}", raw.id)));
    if !valid_id(&raw.id) {
        return bad("id must match ^[a-z0-9][a-z0-9._-]*$");
    }
    if !valid_version(&raw.version) {
        return bad("version is not a plain version string");
    }
    let distribution = if let Some(npx) = raw.distribution.npx.as_ref() {
        if npx.args.len() > MAX_ARGS {
            return bad("too many args");
        }
        let Some((package, version)) = split_package(&npx.package) else {
            return bad("npx package must be pinned to an exact version");
        };
        if !valid_npm_name(package) {
            return bad("npx package is not a valid npm package name");
        }
        Distribution::Npx {
            package: package.to_owned(),
            version: version.to_owned(),
            args: npx.args.clone(),
            env: npx.env.clone(),
        }
    } else if let Some(binary) = raw.distribution.binary.as_ref() {
        let mut targets = BTreeMap::new();
        for (platform, target) in binary {
            if target.args.len() > MAX_ARGS {
                return bad("too many args");
            }
            if !valid_binary_cmd(&target.cmd) {
                return bad("binary cmd must be ./relative without ..");
            }
            targets.insert(
                platform.clone(),
                BinaryTarget {
                    archive: target.archive.clone(),
                    cmd: target.cmd.clone(),
                    args: target.args.clone(),
                    env: target.env.clone(),
                    sha256: target.sha256.clone(),
                },
            );
        }
        if targets.is_empty() {
            return bad("no binary targets");
        }
        Distribution::Binary { targets }
    } else {
        return bad("no supported distribution (npx or binary)");
    };
    Ok(RegistryAgent {
        id: raw.id,
        name: raw.name,
        version: raw.version,
        description: raw.description,
        distribution,
    })
}

fn valid_id(id: &str) -> bool {
    let mut chars = id.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        && chars
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-'))
}

/// A version becomes a directory name: no separators, not `.`/`..`.
fn valid_version(version: &str) -> bool {
    !version.is_empty()
        && version != "."
        && version != ".."
        && version
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '+' | '_'))
}

/// Splits `@scope/name@1.2.3` into `(@scope/name, 1.2.3)`; `None` when the
/// version is missing or not exact (`latest`, ranges, tags).
fn split_package(spec: &str) -> Option<(&str, &str)> {
    let at = spec.rfind('@').filter(|&i| i > 0)?;
    let (name, version) = (&spec[..at], &spec[at + 1..]);
    let exact = version.chars().next().is_some_and(|c| c.is_ascii_digit())
        && version
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '+'));
    (exact && !name.is_empty()).then_some((name, version))
}

/// An npm package name (`name` or `@scope/name`): lower-case, URL-safe, and
/// therefore never a path (`../x`, `/abs`, `a/b/c`, `.`/`..`).
fn valid_npm_name(name: &str) -> bool {
    fn part(part: &str) -> bool {
        let mut chars = part.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '~'))
            && chars.all(|c| {
                c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '.' | '_' | '~')
            })
    }
    name.len() <= 214
        && match name.strip_prefix('@') {
            Some(scoped) => scoped
                .split_once('/')
                .is_some_and(|(scope, name)| part(scope) && part(name)),
            None => part(name),
        }
}

/// Returns whether a single relative path segment is a plain component.
fn valid_rel_segment(segment: &str) -> bool {
    if segment.is_empty()
        || segment == "."
        || segment == ".."
        || segment.contains(['\\', ':', '\0'])
    {
        return false;
    }
    let mut components = Path::new(segment).components();
    matches!(components.next(), Some(Component::Normal(name)) if name == segment)
        && components.next().is_none()
}

fn valid_posix_rel(rest: &str) -> bool {
    !rest.is_empty() && rest.split('/').all(valid_rel_segment)
}

/// A `bin` path from an installed `package.json`: relative, inside the
/// package (only plain segments after an optional `./`).
fn valid_package_bin(bin: &str) -> bool {
    valid_posix_rel(bin.strip_prefix("./").unwrap_or(bin))
}

fn valid_binary_cmd(cmd: &str) -> bool {
    cmd.strip_prefix("./").is_some_and(valid_posix_rel)
}

fn push_posix_rel(base: &Path, rel: &str) -> Option<PathBuf> {
    let rest = rel.strip_prefix("./").unwrap_or(rel);
    if rest.is_empty() {
        return None;
    }
    let mut path = base.to_path_buf();
    for part in rest.split('/') {
        if !valid_rel_segment(part) {
            return None;
        }
        #[cfg(windows)]
        if fleet_core::win_fs::is_reserved_device_name(part) {
            return None;
        }
        path.push(part);
    }
    Some(path)
}

impl RegistryAgent {
    /// Resolves this entry to a launch config inside `layout`.
    ///
    /// Reads the installed package's `package.json` (npx) to find the bin;
    /// never runs npm.
    pub fn to_config(&self, layout: &InstallLayout) -> Result<AcpAgentConfig, RegistryError> {
        let unresolvable = |reason: String| RegistryError::Unresolvable {
            id: self.id.clone(),
            reason,
        };
        match &self.distribution {
            Distribution::Npx {
                package, args, env, ..
            } => {
                if !valid_npm_name(package) {
                    return Err(unresolvable(format!(
                        "npm package `{package}` is not a valid package name"
                    )));
                }
                let root = push_posix_rel(&layout.npm_prefix.join("node_modules"), package)
                    .ok_or_else(|| {
                        unresolvable(format!("npm package `{package}` is not a relative path"))
                    })?;
                let bin = read_package_bin(&root, package).map_err(unresolvable)?;
                let bin_path = valid_package_bin(&bin)
                    .then(|| push_posix_rel(&root, &bin))
                    .flatten()
                    .ok_or_else(|| {
                        unresolvable(format!(
                            "package.json `bin` path `{bin}` is not a relative path inside the package"
                        ))
                    })?;
                let mut cfg = AcpAgentConfig::new(self.id.as_str(), &layout.node)
                    .inherit_env(preset_inherit(&self.id).iter().copied())
                    .display_name(&self.name)
                    .version(&self.version)
                    .args([bin_path.to_string_lossy().into_owned()])
                    .args(args.iter().cloned());
                for (k, v) in env {
                    cfg = cfg.env(k, v);
                }
                Ok(cfg)
            }
            Distribution::Binary { targets } => {
                let target = targets.get(&layout.platform).ok_or_else(|| {
                    unresolvable(format!("no binary for platform `{}`", layout.platform))
                })?;
                let command = valid_binary_cmd(&target.cmd)
                    .then(|| {
                        push_posix_rel(&layout.binary_root, &self.id)
                            .and_then(|dir| push_posix_rel(&dir, &self.version))
                            .and_then(|dir| push_posix_rel(&dir, &target.cmd))
                    })
                    .flatten()
                    .ok_or_else(|| {
                        unresolvable(format!(
                            "binary cmd `{}` is not a relative path inside the archive",
                            target.cmd
                        ))
                    })?;
                let mut cfg = AcpAgentConfig::new(self.id.as_str(), command)
                    .display_name(&self.name)
                    .version(&self.version)
                    .args(target.args.iter().cloned());
                for (k, v) in &target.env {
                    cfg = cfg.env(k, v);
                }
                Ok(cfg)
            }
        }
    }
}

/// The relative `bin` path of an installed npm package.
fn read_package_bin(root: &Path, package: &str) -> Result<String, String> {
    let manifest = root.join("package.json");
    let text = std::fs::read_to_string(&manifest)
        .map_err(|e| format!("cannot read {}: {e}", manifest.display()))?;
    let json: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("bad package.json: {e}"))?;
    let unscoped = package.rsplit('/').next().unwrap_or(package);
    match json.get("bin") {
        Some(serde_json::Value::String(path)) => Ok(path.clone()),
        Some(serde_json::Value::Object(map)) => map
            .get(unscoped)
            .or_else(|| map.values().next())
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| "package.json `bin` is empty".to_owned()),
        _ => Err("package.json has no `bin`".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = include_str!("../tests/fixtures/registry-sample.json");

    #[test]
    fn debug_lists_only_environment_names() {
        let mut registry = parse_registry(SAMPLE).unwrap();
        for agent in &mut registry.agents {
            let env = match &mut agent.distribution {
                Distribution::Npx { env, .. } => env,
                Distribution::Binary { targets } => &mut targets.values_mut().next().unwrap().env,
            };
            env.insert("COLOR".into(), "fake-lavender".into());
            let text = format!("{agent:?}");
            assert!(text.contains("COLOR") && !text.contains("fake-lavender"));
        }
    }

    #[test]
    fn parses_good_entries_and_reports_bad_ones() {
        let reg = parse_registry(SAMPLE).unwrap();
        let ids: Vec<_> = reg.agents.iter().map(|a| a.id.as_str()).collect();
        assert_eq!(ids, ["claude-acp", "codex-acp", "gemini", "goose"]);
        let skipped: Vec<_> = reg.skipped.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(skipped, ["fast-agent", "Bad Id!", "floating"]);
        assert_eq!(reg.version, "1.0.0");
    }

    #[test]
    fn npx_entry_resolves_through_installed_package_json() {
        let dir = tempfile::tempdir().unwrap();
        let pkg = dir
            .path()
            .join("node_modules/@agentclientprotocol/claude-agent-acp");
        std::fs::create_dir_all(&pkg).unwrap();
        std::fs::write(
            pkg.join("package.json"),
            r#"{"bin":{"claude-agent-acp":"dist/index.js"}}"#,
        )
        .unwrap();
        let layout = InstallLayout {
            node: "/usr/bin/node".into(),
            npm_prefix: dir.path().to_owned(),
            binary_root: dir.path().join("bin"),
            platform: "darwin-aarch64".into(),
        };
        let reg = parse_registry(SAMPLE).unwrap();
        let claude = reg.agents.iter().find(|a| a.id == "claude-acp").unwrap();
        let cfg = claude.to_config(&layout).unwrap();
        assert_eq!(cfg.command, PathBuf::from("/usr/bin/node"));
        assert_eq!(cfg.version, "0.100.0");
        assert_eq!(cfg.args.len(), 1);
        assert!(Path::new(&cfg.args[0]).ends_with("claude-agent-acp/dist/index.js"));

        // Not installed: a clear error, never an npm invocation.
        let codex = reg.agents.iter().find(|a| a.id == "codex-acp").unwrap();
        assert!(matches!(
            codex.to_config(&layout),
            Err(RegistryError::Unresolvable { .. })
        ));
    }

    #[test]
    fn binary_entry_selects_platform_and_builds_versioned_path() {
        let layout = InstallLayout {
            node: "node".into(),
            npm_prefix: "/n".into(),
            binary_root: "/agents".into(),
            platform: "darwin-aarch64".into(),
        };
        let reg = parse_registry(SAMPLE).unwrap();
        let goose = reg.agents.iter().find(|a| a.id == "goose").unwrap();
        let cfg = goose.to_config(&layout).unwrap();
        assert_eq!(cfg.command, PathBuf::from("/agents/goose/1.57.0/goose"));
        assert_eq!(cfg.args, ["acp"]);

        let other = InstallLayout {
            platform: "windows-x86_64".into(),
            ..layout
        };
        assert!(goose.to_config(&other).is_err());
    }

    #[test]
    fn rejects_unpinned_packages_and_path_escapes() {
        assert_eq!(
            split_package("@scope/name@1.2.3"),
            Some(("@scope/name", "1.2.3"))
        );
        assert_eq!(split_package("pkg@latest"), None);
        assert_eq!(split_package("pkg@^1.0.0"), None);
        assert_eq!(split_package("@scope/name"), None);
        assert!(valid_binary_cmd("./bin/agent"));
        assert!(!valid_binary_cmd("./bin\\agent"));
        assert!(!valid_binary_cmd("../agent"));
        assert!(!valid_binary_cmd("./a/../../b"));
        assert!(!valid_binary_cmd("/abs"));
        assert!(!valid_version(".."));
    }

    #[test]
    fn npm_names_cannot_be_paths() {
        for ok in ["pkg", "@scope/name", "a.b-c_d", "@a/b"] {
            assert!(valid_npm_name(ok), "{ok}");
        }
        for bad in [
            "",
            "..",
            ".",
            "../x",
            "/abs",
            "@scope/../x",
            "@scope",
            "@scope/a/b",
            "a/b",
            "A",
            "@/x",
            "a\\b",
            ".hidden",
        ] {
            assert!(!valid_npm_name(bad), "{bad:?}");
        }
    }

    #[test]
    fn bin_paths_must_stay_inside_the_package() {
        for ok in ["dist/index.js", "./dist/index.js", "cli.js"] {
            assert!(valid_package_bin(ok), "{ok}");
        }
        for bad in [
            "",
            "../x.js",
            "dist/../../x.js",
            "/etc/passwd",
            "./",
            "a\\b",
            "./../x",
        ] {
            assert!(!valid_package_bin(bad), "{bad:?}");
        }
    }

    #[test]
    fn a_hostile_package_json_bin_is_not_resolved() {
        let dir = tempfile::tempdir().unwrap();
        let pkg = dir
            .path()
            .join("node_modules/@agentclientprotocol/claude-agent-acp");
        std::fs::create_dir_all(&pkg).unwrap();
        let layout = InstallLayout {
            node: "node".into(),
            npm_prefix: dir.path().to_owned(),
            binary_root: dir.path().join("bin"),
            platform: "darwin-aarch64".into(),
        };
        let reg = parse_registry(SAMPLE).unwrap();
        let claude = reg.agents.iter().find(|a| a.id == "claude-acp").unwrap();
        for hostile in ["../../../evil.js", "/usr/bin/evil"] {
            std::fs::write(
                pkg.join("package.json"),
                format!(r#"{{"bin":"{hostile}"}}"#),
            )
            .unwrap();
            assert!(
                matches!(
                    claude.to_config(&layout),
                    Err(RegistryError::Unresolvable { .. })
                ),
                "{hostile}"
            );
        }
    }

    #[test]
    fn a_path_like_package_name_skips_the_entry() {
        let doc = r#"{"version":"1","agents":[{"id":"evil","name":"E","version":"1.0.0",
            "distribution":{"npx":{"package":"../../evil@1.0.0"}}}]}"#;
        let reg = parse_registry(doc).unwrap();
        assert_eq!(reg.agents.len(), 0);
        assert_eq!(reg.skipped.len(), 1);
    }

    #[test]
    fn registry_presets_inherit_their_providers_env() {
        let dir = tempfile::tempdir().unwrap();
        let pkg = dir
            .path()
            .join("node_modules/@agentclientprotocol/claude-agent-acp");
        std::fs::create_dir_all(&pkg).unwrap();
        std::fs::write(pkg.join("package.json"), r#"{"bin":"dist/index.js"}"#).unwrap();
        let layout = InstallLayout {
            node: "node".into(),
            npm_prefix: dir.path().to_owned(),
            binary_root: dir.path().join("bin"),
            platform: "darwin-aarch64".into(),
        };
        let reg = parse_registry(SAMPLE).unwrap();
        let claude = reg.agents.iter().find(|a| a.id == "claude-acp").unwrap();
        assert_eq!(
            claude.to_config(&layout).unwrap().env_inherit,
            ["ANTHROPIC_*", "CLAUDE_*"]
        );
    }

    #[test]
    fn rejects_drive_and_colon_interior_segments() {
        let dir = tempfile::tempdir().unwrap();
        let pkg = dir
            .path()
            .join("node_modules/@agentclientprotocol/claude-agent-acp");
        std::fs::create_dir_all(&pkg).unwrap();
        let layout = InstallLayout {
            node: "node".into(),
            npm_prefix: dir.path().to_owned(),
            binary_root: dir.path().join("bin"),
            platform: "windows-x86_64".into(),
        };
        let reg = parse_registry(SAMPLE).unwrap();
        let claude = reg.agents.iter().find(|a| a.id == "claude-acp").unwrap();
        let base = dir.path().join("root");

        for bad in [
            "bin/C:tool.exe",
            "bin/C:\\tool.exe",
            "bin/foo:bar",
            "C:tool.exe",
            "bin/./tool.exe",
            "bin//tool.exe",
            "bin/tool.exe/",
        ] {
            assert!(!valid_package_bin(bad), "bin {bad:?}");
            let with_dot = format!("./{bad}");
            assert!(!valid_package_bin(&with_dot), "dot bin {with_dot:?}");
            assert!(!valid_binary_cmd(&with_dot), "cmd {with_dot:?}");
            assert_eq!(push_posix_rel(&base, bad), None, "join {bad:?}");
            assert_eq!(push_posix_rel(&base, &with_dot), None, "join {with_dot:?}");

            let manifest = serde_json::json!({ "bin": bad });
            std::fs::write(pkg.join("package.json"), manifest.to_string()).unwrap();
            assert!(
                matches!(
                    claude.to_config(&layout),
                    Err(RegistryError::Unresolvable { .. })
                ),
                "npx to_config {bad:?}"
            );

            let agent = RegistryAgent {
                id: "tool".into(),
                name: "Tool".into(),
                version: "1.0.0".into(),
                description: String::new(),
                distribution: Distribution::Binary {
                    targets: BTreeMap::from([(
                        "windows-x86_64".into(),
                        BinaryTarget {
                            archive: "https://example.invalid/tool.zip".into(),
                            cmd: with_dot.clone(),
                            args: Vec::new(),
                            env: BTreeMap::new(),
                            sha256: None,
                        },
                    )]),
                },
            };
            assert!(
                matches!(
                    agent.to_config(&layout),
                    Err(RegistryError::Unresolvable { .. })
                ),
                "binary to_config {with_dot:?}"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn rejects_windows_reserved_device_names_and_trailing_dots_or_spaces() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("root");

        for bad in [
            "CON",
            "con",
            "PRN",
            "AUX",
            "NUL",
            "NUL.exe",
            "COM1",
            "LPT9.txt",
            "bin.",
            "bin ",
            "bin/NUL.exe",
            "bin./tool.exe",
            "bin /tool.exe",
        ] {
            let with_dot = format!("./{bad}");
            assert!(valid_package_bin(bad), "parser bin {bad:?}");
            assert!(valid_binary_cmd(&with_dot), "parser cmd {with_dot:?}");
            assert_eq!(push_posix_rel(&base, bad), None, "join {bad:?}");
            assert_eq!(push_posix_rel(&base, &with_dot), None, "join {with_dot:?}");
        }

        for ok in ["bin/tool.exe", "dist/index.js", "bin/console.exe"] {
            assert!(valid_package_bin(ok), "bin {ok:?}");
            let with_dot = format!("./{ok}");
            assert!(valid_binary_cmd(&with_dot), "cmd {with_dot:?}");
            assert!(push_posix_rel(&base, ok).is_some(), "join {ok:?}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_target_resolves_when_unix_target_uses_windows_only_name() {
        let dir = tempfile::tempdir().unwrap();
        let layout = InstallLayout {
            node: "node.exe".into(),
            npm_prefix: dir.path().to_owned(),
            binary_root: dir.path().join("bin"),
            platform: current_platform_key(),
        };
        let doc = serde_json::json!({
            "version": "1.0.0",
            "agents": [{
                "id": "cross-tool",
                "name": "Cross Tool",
                "version": "1.0.0",
                "distribution": {
                    "binary": {
                        "linux-x86_64": { "archive": "https://example.invalid/l.tgz", "cmd": "./bin/tool." },
                        "linux-aarch64": { "archive": "https://example.invalid/la.tgz", "cmd": "./CON" },
                        "windows-x86_64": { "archive": "https://example.invalid/wx.zip", "cmd": "./bin/tool.exe" },
                        "windows-aarch64": { "archive": "https://example.invalid/wa.zip", "cmd": "./bin/tool.exe" }
                    }
                }
            }]
        })
        .to_string();
        let reg = parse_registry(&doc).unwrap();
        assert!(reg.skipped.is_empty(), "skipped: {:?}", reg.skipped);
        assert_eq!(reg.agents.len(), 1);
        let cfg = reg.agents[0].to_config(&layout).unwrap();
        assert_eq!(
            cfg.command,
            dir.path().join("bin/cross-tool/1.0.0/bin/tool.exe")
        );

        for bad_cmd in ["./bin/tool.", "./bin/tool ", "./CON", "./bin/NUL.exe"] {
            let bad_doc = serde_json::json!({
                "version": "1.0.0",
                "agents": [{
                    "id": "bad-win",
                    "name": "Bad Win",
                    "version": "1.0.0",
                    "distribution": {
                        "binary": {
                            layout.platform.clone(): {
                                "archive": "https://example.invalid/w.zip",
                                "cmd": bad_cmd
                            }
                        }
                    }
                }]
            })
            .to_string();
            let bad_reg = parse_registry(&bad_doc).unwrap();
            assert_eq!(bad_reg.agents.len(), 1, "parse {bad_cmd}");
            assert!(
                matches!(
                    bad_reg.agents[0].to_config(&layout),
                    Err(RegistryError::Unresolvable { .. })
                ),
                "resolve {bad_cmd}"
            );
        }
    }

    #[test]
    fn rejects_malformed_documents() {
        assert!(matches!(
            parse_registry("{"),
            Err(RegistryError::Document(_))
        ));
        let huge = " ".repeat(MAX_REGISTRY_BYTES + 1);
        assert!(matches!(
            parse_registry(&huge),
            Err(RegistryError::TooLarge(_))
        ));
    }
}
