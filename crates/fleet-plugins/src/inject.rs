//! Per-harness injection plans.
//!
//! A plan says how to start a harness session so that it sees a set of
//! published roots without anything being written to the user's `~/.claude`
//! or `~/.codex`:
//!
//! | Harness | Mechanism | Evidence |
//! |---|---|---|
//! | Claude Code | `--plugin-dir <root>` per plugin (session-only) | `claude --help`; Canopy passes SDK `plugins:[{type:'local',path}]` |
//! | Codex app-server | `thread/start` param `selectedCapabilityRoots` + thread config `features.plugins=true` | Codex 0.164 schema `SelectedCapabilityRoot`; live probe: a root loads its plugin-declared MCP server in that thread only, and loads nothing when `features.plugins=false` |
//! | ACP over `claude-agent-acp` | `session/new` `_meta.claudeCode.options.plugins` (SDK option pass-through) | `docs/research/acp-and-zed-agent-servers.md` |
//! | ACP over `codex-acp` / generic ACP | not possible | see [`PlanError::Unsupported`] |
//!
//! Plans are pure data: building one stats the store (the root must exist and
//! carry the layout the harness reads) but starts nothing.

use std::ffi::OsString;
use std::path::Path;

use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::error::PlanError;
use crate::layout::Layout;
use crate::root::{PluginRef, RootId, selection_fingerprint};
use crate::store::PluginStore;

/// Which ACP adapter is behind an ACP session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpFlavor {
    /// `claude-agent-acp` (wraps Claude Code through the SDK).
    ClaudeAdapter,
    /// `codex-acp` (wraps `codex`).
    CodexAdapter,
    /// Any other ACP agent.
    Generic,
}

/// The harness a plan is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Harness {
    /// Claude Code CLI / stream-json.
    Claude,
    /// Codex app-server.
    Codex,
    /// An ACP agent.
    Acp(AcpFlavor),
}

/// How the root path is written in `selectedCapabilityRoots[].location.path`.
///
/// Codex 0.164 accepts both (verified live); the schema documents an absolute
/// path, Canopy sends a `file://` URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CodexPathStyle {
    /// Plain absolute path (default).
    #[default]
    Absolute,
    /// `file://` URL.
    FileUrl,
}

/// One entry of Codex `ThreadStartParams.selectedCapabilityRoots`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CapabilityRoot {
    /// Stable id (the root's content id; Codex reports it as the plugin id).
    pub id: String,
    /// Where the root lives.
    pub location: CapabilityLocation,
}

/// Where a capability root is resolved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum CapabilityLocation {
    /// A path in an execution environment (`local` for fleetd's own host).
    #[serde(rename_all = "camelCase")]
    Environment {
        /// Environment id; Codex's built-in local environment is `local`.
        environment_id: String,
        /// Absolute path or `file://` URL.
        path: String,
    },
}

/// What a Codex thread needs.
#[derive(Debug, Clone, PartialEq)]
pub struct CodexInjection {
    /// Value for `thread/start.selectedCapabilityRoots`. An empty list is
    /// meaningful (no capabilities) and must still be sent: omitting the field
    /// leaves discovery unspecified.
    pub selected_capability_roots: Vec<CapabilityRoot>,
    /// Thread-scoped `config` entries (dotted key -> JSON value) the roots
    /// depend on. Includes `features.plugins = true`: with it `false` the
    /// selected roots are ignored.
    pub thread_config: Vec<(String, Value)>,
    /// `selectedCapabilityRoots` is an experimental field: `initialize` must
    /// have sent `capabilities.experimentalApi = true`.
    pub requires_experimental_api: bool,
}

impl CodexInjection {
    /// The extra `thread/start` params, camelCase as on the wire.
    #[must_use]
    pub fn thread_start_params(&self) -> Map<String, Value> {
        let mut params = Map::new();
        params.insert(
            "selectedCapabilityRoots".into(),
            serde_json::to_value(&self.selected_capability_roots)
                .unwrap_or(Value::Array(Vec::new())),
        );
        params
    }
}

/// How to start one harness session with a set of plugin roots.
#[derive(Debug, Clone, PartialEq)]
pub struct InjectionPlan {
    /// Target harness.
    pub harness: Harness,
    /// Order-independent fingerprint of the selection ([`selection_fingerprint`]).
    pub fingerprint: String,
    /// Root directories, in canonical (id) order.
    pub roots: Vec<std::path::PathBuf>,
    /// Extra command-line arguments (Claude: `--plugin-dir <root>` pairs).
    pub args: Vec<OsString>,
    /// Extra environment variables for the harness process (none today:
    /// no supported mechanism needs one).
    pub env: Vec<(OsString, OsString)>,
    /// Codex thread parameters.
    pub codex: Option<CodexInjection>,
    /// ACP `_meta` for `session/new` / `session/load`.
    pub session_meta: Option<Value>,
}

impl InjectionPlan {
    /// Claude Code: `--plugin-dir <root>` for each plugin.
    ///
    /// `--plugin-dir` is "for this session only", reads the directory in place
    /// and writes nothing to `~/.claude`. It adds to, and does not isolate
    /// from, plugins the user installed; limiting ambient sources is a
    /// separate launch concern.
    pub fn for_claude(store: &PluginStore, plugins: &[PluginRef]) -> Result<Self, PlanError> {
        let roots = resolve(store, plugins, Layout::Claude, "claude")?;
        let mut args = Vec::with_capacity(roots.len() * 2);
        for (_, path) in &roots {
            args.push(OsString::from("--plugin-dir"));
            args.push(path.clone().into_os_string());
        }
        Ok(Self::new(Harness::Claude, plugins, roots, args, None, None))
    }

    /// Codex app-server with absolute root paths. See [`Self::for_codex_with`].
    pub fn for_codex(store: &PluginStore, plugins: &[PluginRef]) -> Result<Self, PlanError> {
        Self::for_codex_with(store, plugins, CodexPathStyle::default())
    }

    /// Codex app-server: `selectedCapabilityRoots` plus `features.plugins`.
    ///
    /// No `CODEX_HOME` overlay is needed or built: thread-scoped roots are
    /// loaded in place by one shared app-server process, and an overlay home
    /// would hide the user's credentials and thread history.
    pub fn for_codex_with(
        store: &PluginStore,
        plugins: &[PluginRef],
        style: CodexPathStyle,
    ) -> Result<Self, PlanError> {
        let roots = resolve(store, plugins, Layout::Codex, "codex")?;
        let selected = roots
            .iter()
            .map(|(id, path)| {
                let text = path.to_str().ok_or(PlanError::Unsupported {
                    harness: "codex",
                    reason: "the store path is not valid UTF-8, which the app-server protocol requires",
                })?;
                Ok(CapabilityRoot {
                    id: id.to_hex(),
                    location: CapabilityLocation::Environment {
                        environment_id: "local".into(),
                        path: match style {
                            CodexPathStyle::Absolute => text.to_owned(),
                            CodexPathStyle::FileUrl => file_url(path)?,
                        },
                    },
                })
            })
            .collect::<Result<Vec<_>, PlanError>>()?;
        let codex = CodexInjection {
            selected_capability_roots: selected,
            thread_config: vec![("features.plugins".into(), Value::Bool(true))],
            requires_experimental_api: true,
        };
        Ok(Self::new(
            Harness::Codex,
            plugins,
            roots,
            Vec::new(),
            Some(codex),
            None,
        ))
    }

    /// ACP: best effort per adapter. Only `claude-agent-acp` has a pass-through
    /// (`_meta.claudeCode.options.plugins`); the others are
    /// [`PlanError::Unsupported`].
    pub fn for_acp(
        store: &PluginStore,
        plugins: &[PluginRef],
        flavor: AcpFlavor,
    ) -> Result<Self, PlanError> {
        match flavor {
            AcpFlavor::ClaudeAdapter => {
                let roots = resolve(store, plugins, Layout::Claude, "acp")?;
                let entries: Vec<Value> = roots
                    .iter()
                    .map(|(_, path)| json!({ "type": "local", "path": path.to_string_lossy() }))
                    .collect();
                let meta = json!({ "claudeCode": { "options": { "plugins": entries } } });
                Ok(Self::new(
                    Harness::Acp(flavor),
                    plugins,
                    roots,
                    Vec::new(),
                    None,
                    Some(meta),
                ))
            }
            AcpFlavor::CodexAdapter => Err(PlanError::Unsupported {
                harness: "acp (codex-acp)",
                reason: "codex-acp starts its own app-server and exposes no thread/start parameters; only a CODEX_HOME overlay could inject plugins, and an overlay hides credentials and thread state",
            }),
            AcpFlavor::Generic => Err(PlanError::Unsupported {
                harness: "acp",
                reason: "the Agent Client Protocol defines no plugin or skill injection",
            }),
        }
    }

    fn new(
        harness: Harness,
        requested: &[PluginRef],
        roots: Vec<(RootId, std::path::PathBuf)>,
        args: Vec<OsString>,
        codex: Option<CodexInjection>,
        session_meta: Option<Value>,
    ) -> Self {
        Self {
            harness,
            fingerprint: selection_fingerprint(requested),
            roots: roots.into_iter().map(|(_, p)| p).collect(),
            args,
            env: Vec::new(),
            codex,
            session_meta,
        }
    }
}

/// Canonicalizes the selection (sorted by id, de-duplicated) and resolves paths,
/// checking each root exists and carries `needs`.
fn resolve(
    store: &PluginStore,
    plugins: &[PluginRef],
    needs: Layout,
    harness: &'static str,
) -> Result<Vec<(RootId, std::path::PathBuf)>, PlanError> {
    let mut sorted: Vec<&PluginRef> = plugins.iter().collect();
    sorted.sort_by_key(|p| p.id());
    sorted.dedup_by_key(|p| p.id());
    sorted
        .into_iter()
        .map(|plugin| {
            if !plugin.layouts().contains(needs) {
                return Err(PlanError::WrongLayout {
                    id: plugin.id(),
                    harness,
                    needs,
                    has: plugin.layouts().to_string(),
                });
            }
            if !store.contains(plugin) {
                return Err(PlanError::RootMissing(plugin.id()));
            }
            Ok((plugin.id(), store.root_path(plugin)))
        })
        .collect()
}

fn file_url(path: &Path) -> Result<String, PlanError> {
    let raw = path.to_str().ok_or(PlanError::Unsupported {
        harness: "codex",
        reason: "the store path cannot be encoded as a file URL",
    })?;
    file_url_for(raw, cfg!(windows)).ok_or(PlanError::Unsupported {
        harness: "codex",
        reason: "the store path cannot be encoded as a file URL",
    })
}

fn file_url_for(raw: &str, windows: bool) -> Option<String> {
    if windows {
        encode_windows_file_url(raw)
    } else {
        encode_posix_file_url(raw)
    }
}

fn encode_windows_file_url(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let is_sep = |b: u8| matches!(b, b'/' | b'\\');
    if bytes.len() >= 2 && is_sep(bytes[0]) && is_sep(bytes[1]) {
        if raw.starts_with(r"\\?\") {
            return fleet_core::file_uri::path_to_encoded_uri(Path::new(raw));
        }
        let rest = &raw[2..];
        if rest.starts_with(['/', '\\', '?', '.']) {
            return None;
        }
        let normalized = format!(r"\\{rest}");
        return fleet_core::file_uri::path_to_encoded_uri(Path::new(&normalized));
    }
    if raw.starts_with(['/', '\\']) || !fleet_core::file_uri::is_windows_drive_path(raw) {
        return None;
    }
    fleet_core::file_uri::path_to_encoded_uri(Path::new(raw))
}

fn encode_posix_file_url(raw: &str) -> Option<String> {
    use std::fmt::Write as _;

    if !raw.starts_with('/') || raw.contains('\0') {
        return None;
    }
    let mut out = String::with_capacity("file://".len() + raw.len());
    out.push_str("file://");
    for &byte in raw.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use crate::test_tempdir as tempfile;

    use super::*;
    use crate::filemap::{FileMap, FileMapExt};

    fn plugin_map(layout: Layout, name: &str) -> FileMap {
        let mut m = FileMap::new();
        m.insert_text(layout.marker_path(), format!("{{\"name\":\"{name}\"}}"))
            .unwrap();
        m
    }

    fn store() -> (tempfile::TempDir, PluginStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = PluginStore::open(dir.path().join("plugins")).unwrap();
        (dir, store)
    }

    #[test]
    fn claude_plan_has_one_plugin_dir_pair_per_root_in_canonical_order() {
        let (_g, store) = store();
        let a = store.ingest_map(&plugin_map(Layout::Claude, "a")).unwrap();
        let b = store.ingest_map(&plugin_map(Layout::Claude, "b")).unwrap();
        let forward = InjectionPlan::for_claude(&store, &[a, b]).unwrap();
        let backward = InjectionPlan::for_claude(&store, &[b, a, b]).unwrap();
        assert_eq!(
            forward, backward,
            "selection order and duplicates must not matter"
        );
        assert_eq!(forward.args.len(), 4);
        assert_eq!(forward.args[0], "--plugin-dir");
        assert_eq!(forward.args[2], "--plugin-dir");
        assert!(Path::new(&forward.args[1]).starts_with(store.base()));
        assert!(forward.env.is_empty() && forward.codex.is_none());
        assert_eq!(forward.fingerprint, selection_fingerprint(&[a, b]));
    }

    #[test]
    fn empty_selection_is_valid() {
        let (_g, store) = store();
        let claude = InjectionPlan::for_claude(&store, &[]).unwrap();
        assert!(claude.args.is_empty(), "no roots, no flags");
        let codex = InjectionPlan::for_codex(&store, &[]).unwrap();
        let params = codex.codex.unwrap().thread_start_params();
        assert_eq!(
            params["selectedCapabilityRoots"],
            json!([]),
            "explicit empty array, not omitted"
        );
    }

    #[test]
    fn codex_plan_shape() {
        let (_g, store) = store();
        let p = store.ingest_map(&plugin_map(Layout::Codex, "c")).unwrap();
        let plan = InjectionPlan::for_codex(&store, &[p]).unwrap();
        let codex = plan.codex.as_ref().unwrap();
        assert!(codex.requires_experimental_api);
        assert_eq!(
            codex.thread_config,
            [("features.plugins".to_owned(), Value::Bool(true))]
        );
        let wire = serde_json::to_value(&codex.selected_capability_roots).unwrap();
        let path = store.root_path(&p).to_str().unwrap().to_owned();
        assert_eq!(
            wire,
            json!([{"id": p.id().to_hex(), "location": {"type": "environment", "environmentId": "local", "path": path}}])
        );
        assert!(plan.args.is_empty(), "Codex takes no command-line flags");
        let url = InjectionPlan::for_codex_with(&store, &[p], CodexPathStyle::FileUrl).unwrap();
        let wire = serde_json::to_value(&url.codex.unwrap().selected_capability_roots).unwrap();
        assert!(
            wire[0]["location"]["path"]
                .as_str()
                .unwrap()
                .starts_with("file:///")
        );
    }

    #[test]
    fn file_urls_escape_special_characters() {
        for (raw, want) in [
            ("/a b/c#d", "file:///a%20b/c%23d"),
            ("/tmp/a\tb\nc", "file:///tmp/a%09b%0Ac"),
            (r"/tmp/a\b", "file:///tmp/a%5Cb"),
        ] {
            assert_eq!(file_url_for(raw, false).as_deref(), Some(want), "{raw}");
        }
        for bad in ["relative/path", "/tmp/a\0b"] {
            assert_eq!(file_url_for(bad, false), None, "{bad}");
        }
        for (raw, want) in [
            (
                r"\\?\unc\srv\my share\dir a",
                "file://srv/my%20share/dir%20a",
            ),
            (r"\\?\C:\a b\c#d", "file:///C:/a%20b/c%23d"),
            (r"C:\plain\p", "file:///C:/plain/p"),
            ("C:/a b/c#d", "file:///C:/a%20b/c%23d"),
            ("//server/share/plugins", "file://server/share/plugins"),
            ("//srv/my share/dir a", "file://srv/my%20share/dir%20a"),
            (r"//server\share\plugins", "file://server/share/plugins"),
            (r"\/server/share/plugins", "file://server/share/plugins"),
            (r"/\server\share\plugins", "file://server/share/plugins"),
            (r"\/srv\my share/dir a", "file://srv/my%20share/dir%20a"),
        ] {
            assert_eq!(file_url_for(raw, true).as_deref(), Some(want), "{raw}");
        }
        for bad in [
            "/plugins",
            r"\plugins",
            "C:foo",
            "relative/path",
            "///server/share/plugins",
            r"//\server\share\plugins",
            r"\/\server/share/plugins",
            r"/\\server\share\plugins",
            "//?/C:/plugins",
            r"//?\C:\plugins",
            r"\/?/C:/plugins",
            r"/\?\C:\plugins",
            "//./pipe/x",
            r"\/./pipe/x",
            r"/\.\pipe\x",
            "//localhost/share/plugins",
            r"\/localhost/share/plugins",
            r"/\localhost\share\plugins",
            "//server/share/a\tb",
            "//server/share/../x",
            "//server/share/CON",
            "C:\\a\nb",
        ] {
            assert_eq!(file_url_for(bad, true), None, "{bad}");
        }
        #[cfg(windows)]
        {
            assert_eq!(
                file_url(Path::new("//server/share/plugins")).unwrap(),
                "file://server/share/plugins"
            );
            assert!(matches!(
                file_url(Path::new("/plugins")),
                Err(PlanError::Unsupported {
                    harness: "codex",
                    ..
                })
            ));
        }
        #[cfg(not(windows))]
        assert_eq!(
            file_url(Path::new("/tmp/a\tb\nc")).unwrap(),
            "file:///tmp/a%09b%0Ac"
        );
        assert!(matches!(
            file_url(Path::new("relative/path")),
            Err(PlanError::Unsupported {
                harness: "codex",
                ..
            })
        ));
    }

    #[test]
    fn wrong_layout_and_missing_root_are_typed_errors() {
        let (_g, store) = store();
        let claude_only = store.ingest_map(&plugin_map(Layout::Claude, "a")).unwrap();
        assert!(matches!(
            InjectionPlan::for_codex(&store, &[claude_only]),
            Err(PlanError::WrongLayout {
                needs: Layout::Codex,
                ..
            })
        ));
        let codex_only = store.ingest_map(&plugin_map(Layout::Codex, "b")).unwrap();
        assert!(matches!(
            InjectionPlan::for_claude(&store, &[codex_only]),
            Err(PlanError::WrongLayout { .. })
        ));
        let (_g2, other) = self::store();
        assert!(matches!(
            InjectionPlan::for_claude(&other, &[claude_only]),
            Err(PlanError::RootMissing(_))
        ));
    }

    #[test]
    fn dual_layout_root_serves_both_harnesses() {
        let (_g, store) = store();
        let mut m = plugin_map(Layout::Claude, "d");
        m.insert_text(Layout::Codex.marker_path(), "{\"name\":\"d\"}")
            .unwrap();
        let p = store.ingest_map(&m).unwrap();
        assert!(InjectionPlan::for_claude(&store, &[p]).is_ok());
        assert!(InjectionPlan::for_codex(&store, &[p]).is_ok());
    }

    #[test]
    fn acp_flavors() {
        let (_g, store) = store();
        let p = store.ingest_map(&plugin_map(Layout::Claude, "a")).unwrap();
        let plan = InjectionPlan::for_acp(&store, &[p], AcpFlavor::ClaudeAdapter).unwrap();
        let plugins = &plan.session_meta.as_ref().unwrap()["claudeCode"]["options"]["plugins"];
        assert_eq!(plugins[0]["type"], "local");
        assert_eq!(
            plugins[0]["path"].as_str().unwrap(),
            store.root_path(&p).to_str().unwrap()
        );
        assert!(matches!(
            InjectionPlan::for_acp(&store, &[p], AcpFlavor::CodexAdapter),
            Err(PlanError::Unsupported { .. })
        ));
        assert!(matches!(
            InjectionPlan::for_acp(&store, &[p], AcpFlavor::Generic),
            Err(PlanError::Unsupported { .. })
        ));
    }
}
