//! MCP server definitions found in plugins, and their removal.
//!
//! Plugin-declared MCP servers can carry secrets (env values, auth headers)
//! and process-local routes, so published roots never contain them. Fleet
//! strips them with [`strip_mcp`] and re-hosts the returned definitions itself
//! (for Codex via thread-scoped `config.mcp_servers`, see
//! [`codex_mcp_config`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use bytes::Bytes;
use serde_json::{Map, Value, json};

use crate::error::ProjectionError;
use crate::filemap::{FileMap, FileMapExt};
use crate::layout::Layout;
use crate::path::resolve_within;

/// One MCP server declared by a plugin.
#[derive(Clone, PartialEq, Eq)]
pub struct McpServer {
    /// The key it was declared under.
    pub name: String,
    /// How to reach it.
    pub transport: McpTransport,
}

/// How an MCP server is reached.
#[derive(Clone, PartialEq, Eq)]
pub enum McpTransport {
    /// A local process speaking MCP over stdio.
    Stdio {
        /// Executable.
        command: String,
        /// Arguments.
        args: Vec<String>,
        /// Environment (values may be secrets).
        env: BTreeMap<String, String>,
        /// Working directory, if declared.
        cwd: Option<String>,
    },
    /// A remote server over streamable HTTP or SSE.
    Http {
        /// Endpoint (the query string may carry credentials).
        url: String,
        /// Request headers (values may be secrets).
        headers: BTreeMap<String, String>,
        /// Declared `"type": "sse"`.
        sse: bool,
    },
}

// Values of `env` and `headers`, and URL queries, are credentials in practice:
// `Debug` shows keys only so a stray `{:?}` or `tracing` field cannot leak them.
impl fmt::Debug for McpTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stdio {
                command,
                args,
                env,
                cwd,
            } => f
                .debug_struct("Stdio")
                .field("command", command)
                .field("args", &args.len())
                .field("env_keys", &env.keys().collect::<Vec<_>>())
                .field("cwd", cwd)
                .finish(),
            Self::Http { url, headers, sse } => f
                .debug_struct("Http")
                .field("url", &url.split('?').next().unwrap_or_default())
                .field("header_keys", &headers.keys().collect::<Vec<_>>())
                .field("sse", sse)
                .finish(),
        }
    }
}

impl fmt::Debug for McpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpServer")
            .field("name", &self.name)
            .field("transport", &self.transport)
            .finish()
    }
}

impl McpServer {
    /// Parses one `mcpServers` entry.
    pub fn from_json(name: &str, value: &Value) -> Result<Self, String> {
        let obj = value.as_object().ok_or("entry is not an object")?;
        let kind = obj.get("type").and_then(Value::as_str);
        let string_map = |key: &str| -> Result<BTreeMap<String, String>, String> {
            match obj.get(key) {
                None | Some(Value::Null) => Ok(BTreeMap::new()),
                Some(Value::Object(m)) => m
                    .iter()
                    .map(|(k, v)| {
                        v.as_str()
                            .map(|s| (k.clone(), s.to_owned()))
                            .ok_or_else(|| format!("`{key}.{k}` is not a string"))
                    })
                    .collect(),
                Some(_) => Err(format!("`{key}` is not an object")),
            }
        };
        let command = obj.get("command").and_then(Value::as_str);
        let url = obj.get("url").and_then(Value::as_str);
        let transport = match (command, url, kind) {
            (Some(command), _, None | Some("stdio")) => McpTransport::Stdio {
                command: command.to_owned(),
                args: match obj.get("args") {
                    None | Some(Value::Null) => Vec::new(),
                    Some(Value::Array(items)) => items
                        .iter()
                        .map(|v| {
                            v.as_str()
                                .map(str::to_owned)
                                .ok_or("`args` must contain only strings")
                        })
                        .collect::<Result<_, _>>()?,
                    Some(_) => return Err("`args` is not an array".into()),
                },
                env: string_map("env")?,
                cwd: obj.get("cwd").and_then(Value::as_str).map(str::to_owned),
            },
            (_, Some(url), _) => McpTransport::Http {
                url: url.to_owned(),
                headers: string_map("headers")?,
                sse: kind == Some("sse"),
            },
            _ => return Err("neither `command` nor `url` is set".into()),
        };
        Ok(Self {
            name: name.to_owned(),
            transport,
        })
    }
}

/// Extracts the server table from an MCP config document: either
/// `{ "mcpServers": { … } }` or a bare `{ name: server, … }`.
fn server_table(config: &Value) -> Option<&Map<String, Value>> {
    let obj = config.as_object()?;
    match obj.get("mcpServers") {
        Some(Value::Object(inner)) => Some(inner),
        _ => Some(obj),
    }
}

/// Parses every server in `config`; entries that fail are reported, not fatal.
pub fn parse_servers(config: &Value) -> (Vec<McpServer>, Vec<String>) {
    let mut servers = Vec::new();
    let mut warnings = Vec::new();
    for (name, value) in server_table(config).into_iter().flatten() {
        if !value.is_object() {
            continue;
        }
        match McpServer::from_json(name, value) {
            Ok(server) => servers.push(server),
            Err(reason) => warnings.push(format!("MCP server \"{name}\" skipped: {reason}")),
        }
    }
    (servers, warnings)
}

/// What [`strip_mcp`] found and removed.
#[derive(Debug, Default)]
pub struct StrippedMcp {
    /// The plugin without any MCP declarations.
    pub files: FileMap,
    /// The extracted definitions, ordered by name, secrets included.
    /// Handle with care: never write these into a root or a log.
    pub servers: Vec<McpServer>,
    /// Non-fatal problems (unparseable entries, unreadable config files).
    pub warnings: Vec<String>,
}

/// Removes every MCP declaration from a plugin and returns it separately.
///
/// * Claude / Codex: the manifest's `mcpServers` key (inline object, a path,
///   or a list of paths) and the files it references; the default
///   `.mcp.json` is removed even when the manifest does not name it. The
///   manifest is re-serialized with sorted keys when it had an `mcpServers`
///   key (otherwise its bytes are untouched).
/// * Source: `.mcp.json` and `mcp/.mcp.json`.
/// * Antigravity: remove configuration files and manifest declarations without
///   extracting any servers.
///
/// Nothing else is modified; hook scripts that spawn servers themselves are
/// out of scope.
pub fn strip_mcp(files: &FileMap, layout: Layout) -> Result<StrippedMcp, ProjectionError> {
    let exclusions = (layout == Layout::Agy).then(|| referenced_mcp_configs(files));
    strip_mcp_with_exclusions(files, layout, exclusions.as_ref())
}

pub(crate) fn strip_mcp_with_exclusions(
    files: &FileMap,
    layout: Layout,
    exclusions: Option<&BTreeSet<String>>,
) -> Result<StrippedMcp, ProjectionError> {
    if let Some(paths) = exclusions {
        validate_agents_mcp_paths(paths)?;
    }
    let mut found = Collector {
        out: files.clone(),
        servers: Vec::new(),
        warnings: Vec::new(),
        extract: layout != Layout::Agy,
    };
    if layout == Layout::Source {
        found.take_file(".mcp.json");
        found.take_file("mcp/.mcp.json");
    } else {
        if let Some(manifest_file) = layout.manifest_path(files)
            && let Some(bytes) = files.get(manifest_file)
        {
            let mut manifest: Value = serde_json::from_slice(bytes)?;
            if let Some(declared) = manifest
                .as_object_mut()
                .and_then(|obj| obj.remove("mcpServers"))
            {
                for item in mcp_items(&declared) {
                    match item {
                        Value::String(path) => found.take_file(path),
                        inline if found.extract => found.add_document(inline),
                        _ => {}
                    }
                }
                let mut text = serde_json::to_string_pretty(&manifest)?;
                text.push('\n');
                found.out.insert_text(manifest_file, text)?;
            }
        }
        found.take_file(".mcp.json");
    }
    if let Some(paths) = exclusions {
        let manifest = layout.manifest_path(files);
        found
            .out
            .retain(|path, _| Some(path.as_str()) == manifest || !is_agents_mcp_file(paths, path));
    }
    // A server may be declared twice (manifest list + default file): first wins.
    let mut seen = std::collections::BTreeSet::new();
    found.servers.retain(|s| seen.insert(s.name.clone()));
    Ok(StrippedMcp {
        files: found.out,
        servers: found.servers,
        warnings: found.warnings,
    })
}

fn mcp_items(config: &Value) -> &[Value] {
    config
        .as_array()
        .map_or_else(|| std::slice::from_ref(config), Vec::as_slice)
}

pub(crate) fn is_mcp_config_name(name: &str) -> bool {
    [".mcp.json", "mcp_config.json"]
        .into_iter()
        .any(|known| name.eq_ignore_ascii_case(known))
}

pub(crate) fn referenced_mcp_configs(files: &FileMap) -> BTreeSet<String> {
    let mut paths = BTreeSet::new();
    for marker in [Layout::Claude, Layout::Codex, Layout::Agy]
        .into_iter()
        .flat_map(Layout::marker_paths)
    {
        if let Some(manifest) = files
            .get(*marker)
            .and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok())
            && let Some(declared) = manifest.get("mcpServers")
        {
            paths.extend(
                mcp_items(declared)
                    .iter()
                    .filter_map(Value::as_str)
                    .filter_map(|path| resolve_within("", path))
                    .map(|path| path.to_ascii_lowercase()),
            );
        }
    }
    paths
}

pub(crate) fn validate_agents_mcp_paths(paths: &BTreeSet<String>) -> Result<(), ProjectionError> {
    for path in paths {
        if !path.is_ascii() {
            return Err(ProjectionError::AgentsMcpPath("paths must be ASCII"));
        }
        if path.rsplit('/').next() == Some("skill.md") {
            return Err(ProjectionError::AgentsMcpPath(
                "a skill marker is not an MCP file",
            ));
        }
    }
    Ok(())
}

pub(crate) fn is_agents_mcp_file(paths: &BTreeSet<String>, path: &crate::RelPath) -> bool {
    is_mcp_config_name(path.file_name())
        || (!paths.is_empty() && paths.contains(path.as_str().to_ascii_lowercase().as_str()))
}

/// Accumulates what [`strip_mcp`] removes.
struct Collector {
    out: FileMap,
    servers: Vec<McpServer>,
    warnings: Vec<String>,
    extract: bool,
}

impl Collector {
    /// Removes the referenced config file (if it is a valid plugin-relative
    /// path that exists) and records its servers.
    fn take_file(&mut self, path: &str) {
        let Some(path) = resolve_within("", path) else {
            return;
        };
        let Some(bytes) = self.out.remove(path.as_str()) else {
            return;
        };
        if !self.extract {
            return;
        }
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(doc) => self.add_document(&doc),
            Err(e) => self.warnings.push(format!(
                "MCP config `{path}` is not valid JSON ({e}); removed"
            )),
        }
    }

    fn add_document(&mut self, doc: &Value) {
        let (found, warns) = parse_servers(doc);
        self.servers.extend(found);
        self.warnings.extend(warns);
    }
}

/// Codex `config.mcp_servers` entries for some servers, plus env vars the
/// entries refer to.
#[derive(Debug, Default)]
pub struct CodexMcp {
    /// Server name -> Codex config table (`command`/`args`/`cwd`/`env` or
    /// `url`/`bearer_token_env_var`/`http_headers`).
    pub config: BTreeMap<String, Value>,
    /// `(ENV_VAR, secret)` pairs: bearer tokens lifted out of headers. The
    /// config only names the variable; the host must set it.
    pub env: Vec<(String, String)>,
}

fn env_prefix(plugin: &str, server: &str) -> String {
    let up = |s: &str| {
        crate::markdown::sanitize_kebab(s)
            .replace('-', "_")
            .to_ascii_uppercase()
    };
    format!("FLEET_PLUGIN_{}_{}_TOKEN", up(plugin), up(server))
}

fn replace_root(value: &str, plugin_root: &str) -> String {
    value.replace("${CLAUDE_PLUGIN_ROOT}", plugin_root)
}

/// Converts servers to Codex thread config (Canopy's `buildPluginMcpProjection`
/// with `FLEET_` instead of `CANOPY_` token variables).
///
/// `${CLAUDE_PLUGIN_ROOT}` is replaced by `plugin_root`; stdio servers
/// without a `cwd` get `plugin_root`. `Authorization: Bearer <t>` headers
/// become `bearer_token_env_var` + an entry in [`CodexMcp::env`].
#[must_use]
pub fn codex_mcp_config(plugin_name: &str, servers: &[McpServer], plugin_root: &str) -> CodexMcp {
    let mut result = CodexMcp::default();
    for server in servers {
        let entry = match &server.transport {
            McpTransport::Stdio {
                command,
                args,
                env,
                cwd,
            } => {
                let mut table = Map::new();
                table.insert("command".into(), json!(replace_root(command, plugin_root)));
                if !args.is_empty() {
                    table.insert(
                        "args".into(),
                        json!(
                            args.iter()
                                .map(|a| replace_root(a, plugin_root))
                                .collect::<Vec<_>>()
                        ),
                    );
                }
                table.insert(
                    "cwd".into(),
                    json!(
                        cwd.as_deref().map_or_else(
                            || plugin_root.to_owned(),
                            |c| replace_root(c, plugin_root)
                        )
                    ),
                );
                if !env.is_empty() {
                    table.insert(
                        "env".into(),
                        Value::Object(
                            env.iter()
                                .map(|(k, v)| (k.clone(), json!(replace_root(v, plugin_root))))
                                .collect(),
                        ),
                    );
                }
                Value::Object(table)
            }
            McpTransport::Http { url, headers, .. } => {
                let mut table = Map::new();
                table.insert("url".into(), json!(replace_root(url, plugin_root)));
                let mut plain = Map::new();
                let mut counter = 0usize;
                let mut bearer = None;
                for (name, value) in headers {
                    let value = replace_root(value, plugin_root);
                    let token = (name.eq_ignore_ascii_case("authorization"))
                        .then(|| {
                            value
                                .get(..7)
                                .filter(|p| p.eq_ignore_ascii_case("bearer "))
                                .map(|_| value[7..].trim().to_owned())
                        })
                        .flatten()
                        .filter(|t| !t.is_empty());
                    if let Some(token) = token {
                        let var = format!("{}_{counter}", env_prefix(plugin_name, &server.name));
                        counter += 1;
                        result.env.push((var.clone(), token));
                        bearer = Some(var);
                    } else {
                        plain.insert(name.clone(), json!(value));
                    }
                }
                if let Some(var) = bearer {
                    table.insert("bearer_token_env_var".into(), json!(var));
                }
                if !plain.is_empty() {
                    table.insert("http_headers".into(), Value::Object(plain));
                }
                Value::Object(table)
            }
        };
        result.config.insert(server.name.clone(), entry);
    }
    result
}

/// Serializes a Codex `.mcp.json` (`{"mcpServers": …}`), 2-space indented, no
/// trailing newline (as Canopy writes it).
pub(crate) fn render_codex_mcp_json(
    config: &BTreeMap<String, Value>,
) -> Result<Bytes, serde_json::Error> {
    serde_json::to_vec_pretty(&json!({ "mcpServers": config })).map(Bytes::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(entries: &[(&str, &str)]) -> FileMap {
        let mut m = FileMap::new();
        for (p, c) in entries {
            m.insert_text(p, *c).unwrap();
        }
        m
    }

    #[test]
    fn parses_stdio_and_http_servers() {
        let doc = json!({"mcpServers": {
            "a": {"command": "npx", "args": ["-y", "x"], "env": {"TOKEN": "s3cret"}},
            "b": {"type": "http", "url": "https://x.io/mcp?key=abc", "headers": {"Authorization": "Bearer t"}},
            "c": {"type": "sse", "url": "https://x.io/sse"},
            "bad": {"args": []},
            "worse": {"command": "x", "args": [1]},
            "skipped": "not-an-object"
        }});
        let (servers, warnings) = parse_servers(&doc);
        assert_eq!(
            servers.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert!(matches!(
            &servers[2].transport,
            McpTransport::Http { sse: true, .. }
        ));
    }

    #[test]
    fn accepts_bare_server_table() {
        let (servers, _) = parse_servers(&json!({"a": {"command": "x"}}));
        assert_eq!(servers.len(), 1);
    }

    #[test]
    fn debug_never_prints_secrets() {
        let (servers, _) = parse_servers(&json!({"mcpServers": {
            "a": {"command": "x", "env": {"API_KEY": "hunter2"}},
            "b": {"url": "https://x.io/mcp?token=hunter3", "headers": {"Authorization": "Bearer hunter4"}}
        }}));
        let dump = format!("{servers:?}");
        for secret in ["hunter2", "hunter3", "hunter4"] {
            assert!(!dump.contains(secret), "{dump}");
        }
        assert!(dump.contains("API_KEY") && dump.contains("Authorization"));
    }

    #[test]
    fn strips_claude_default_file_and_inline_manifest_entry() {
        let map = files(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"p","version":"1.0.0","mcpServers":{"inline":{"command":"i"}}}"#,
            ),
            (
                ".mcp.json",
                r#"{"mcpServers":{"file":{"command":"f","env":{"K":"v"}}}}"#,
            ),
            ("skills/s/SKILL.md", "x"),
        ]);
        let stripped = strip_mcp(&map, Layout::Claude).unwrap();
        assert!(!stripped.files.contains_key(".mcp.json"));
        assert!(stripped.files.contains_key("skills/s/SKILL.md"));
        let manifest: Value =
            serde_json::from_slice(&stripped.files[".claude-plugin/plugin.json"]).unwrap();
        assert_eq!(manifest, json!({"name": "p", "version": "1.0.0"}));
        assert_eq!(
            stripped
                .servers
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            ["inline", "file"]
        );
        assert!(
            !stripped
                .files
                .values()
                .any(|b| std::str::from_utf8(b).is_ok_and(|t| t.contains("\"K\"")))
        );
    }

    #[test]
    fn strips_manifest_referenced_paths_and_lists() {
        let map = files(&[
            (
                ".codex-plugin/plugin.json",
                r#"{"name":"p","mcpServers":["./mcp/a.json","./mcp/b.json"]}"#,
            ),
            ("mcp/a.json", r#"{"a":{"url":"https://a"}}"#),
            ("mcp/b.json", r#"{"mcpServers":{"b":{"command":"b"}}}"#),
            ("mcp/keep.json", "{}"),
        ]);
        let stripped = strip_mcp(&map, Layout::Codex).unwrap();
        assert!(
            !stripped.files.contains_key("mcp/a.json")
                && !stripped.files.contains_key("mcp/b.json")
        );
        assert!(stripped.files.contains_key("mcp/keep.json"));
        assert_eq!(stripped.servers.len(), 2);
    }

    #[test]
    fn untouched_manifest_bytes_when_no_mcp() {
        let manifest = "{\"version\": \"1\",  \"name\": \"p\"}";
        let map = files(&[(".claude-plugin/plugin.json", manifest)]);
        let stripped = strip_mcp(&map, Layout::Claude).unwrap();
        assert_eq!(stripped.files, map);
        assert!(stripped.servers.is_empty(), "nothing to extract");
    }

    #[test]
    fn strips_source_layout_files() {
        let map = files(&[
            ("plugin.yaml", "name: p\n"),
            (".mcp.json", r#"{"mcpServers":{"a":{"command":"x"}}}"#),
            ("mcp/.mcp.json", r#"{"mcpServers":{"b":{"command":"y"}}}"#),
        ]);
        let stripped = strip_mcp(&map, Layout::Source).unwrap();
        assert_eq!(stripped.files.len(), 1);
        assert_eq!(stripped.servers.len(), 2);
    }

    #[test]
    fn invalid_config_is_removed_with_warning() {
        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
            (".mcp.json", "{not json"),
        ]);
        let stripped = strip_mcp(&map, Layout::Claude).unwrap();
        assert!(!stripped.files.contains_key(".mcp.json"));
        assert_eq!(stripped.warnings.len(), 1);
    }

    #[test]
    fn invalid_manifest_json_is_an_error() {
        let map = files(&[(".claude-plugin/plugin.json", "{")]);
        assert!(strip_mcp(&map, Layout::Claude).is_err());
    }

    #[test]
    fn codex_config_lifts_bearer_tokens_into_env() {
        let (servers, _) = parse_servers(&json!({"mcpServers": {
            "local": {"command": "${CLAUDE_PLUGIN_ROOT}/bin/srv", "args": ["--root", "${CLAUDE_PLUGIN_ROOT}"], "env": {"A": "b"}},
            "remote": {"url": "https://x.io/mcp", "headers": {"Authorization": "Bearer tok", "X-Org": "o"}}
        }}));
        let out = codex_mcp_config("my-plugin", &servers, "/roots/abc");
        assert_eq!(
            out.config["local"],
            json!({"command": "/roots/abc/bin/srv", "args": ["--root", "/roots/abc"], "cwd": "/roots/abc", "env": {"A": "b"}})
        );
        assert_eq!(
            out.config["remote"],
            json!({"url": "https://x.io/mcp", "bearer_token_env_var": "FLEET_PLUGIN_MY_PLUGIN_REMOTE_TOKEN_0", "http_headers": {"X-Org": "o"}})
        );
        assert_eq!(
            out.env,
            [(
                "FLEET_PLUGIN_MY_PLUGIN_REMOTE_TOKEN_0".to_owned(),
                "tok".to_owned()
            )]
        );
        assert!(
            !serde_json::to_string(&out.config)
                .unwrap()
                .contains("tok\"")
        );
    }
}
