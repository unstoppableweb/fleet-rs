//! Validation for an executable member of a plugin.

use std::collections::HashSet;

use serde::Deserialize;
use serde_json::Value;
use toml::Value as TomlValue;

use crate::{BUILTIN_PLUGIN_NAME, FileMap};

pub(crate) const MANIFEST: &str = "fleet-extension.toml";
pub(crate) const COMPONENT: &str = "extension.wasm";
pub(crate) const MAX_MANIFEST: usize = 1024 * 1024;
const COMPONENT_HEADER: &[u8] = b"\0asm\x0d\0\x01\0";
const MAX_COMPONENT: usize = 16 * 1024 * 1024;
const MAX_SCHEMA: usize = 16 * 1024;

/// Fixed diagnostics. The type holds no value from the source.
#[derive(Debug, thiserror::Error)]
pub enum ExtensionError {
    #[error("[unsafe_path]: Use regular files with the exact extension file names.")]
    UnsafePath,
    #[error("[unreadable_member]: An extension file could not be read.")]
    UnreadableMember,
    #[error("[member_over_budget]: The extension exceeds the plugin file limits.")]
    MemberOverBudget,
    #[error(
        "[manifest_too_large]: The extension manifest is larger than 1048576 bytes and is ignored."
    )]
    ManifestTooLarge,
    #[error("[invalid_manifest]: Expected a valid extension manifest.")]
    InvalidManifest,
    #[error("[unsupported_api]: Expected extension API 0.1.")]
    UnsupportedApi,
    #[error("[invalid_extension_id]: The plugin name is not a valid extension ID.")]
    InvalidExtensionId,
    #[error("[reserved_extension_id]: The extension ID is reserved.")]
    ReservedExtensionId,
    #[error("[unknown_grant]: The manifest requests an unknown grant.")]
    UnknownGrant,
    #[error("[duplicate_grant]: A grant is listed more than once.")]
    DuplicateGrant,
    #[error("[too_many_tools]: The manifest can declare at most 32 tools.")]
    TooManyTools,
    #[error("[invalid_tool_name]: A tool name is invalid.")]
    InvalidToolName,
    #[error("[duplicate_tool_id]: A tool name is listed more than once.")]
    DuplicateToolId,
    #[error("[invalid_schema]: A tool input schema must have type object.")]
    InvalidSchema,
    #[error("[schema_too_large]: A tool input schema exceeds 16 KiB.")]
    SchemaTooLarge,
    #[error("[too_many_tabs]: The manifest can declare at most four tabs.")]
    TooManyTabs,
    #[error("[invalid_tab_id]: A tab ID is invalid.")]
    InvalidTabId,
    #[error("[duplicate_tab_id]: A tab ID is listed more than once.")]
    DuplicateTabId,
    #[error("[component_missing]: Expected extension.wasm beside the manifest.")]
    ComponentMissing,
    #[error("[component_too_large]: The component exceeds 16 MiB.")]
    ComponentTooLarge,
    #[error("[invalid_component]: Expected a WebAssembly component header.")]
    InvalidComponent,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    api: String,
    #[serde(default)]
    tools: Vec<Tool>,
    #[serde(default)]
    tabs: Vec<Tab>,
    #[serde(default)]
    grants: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tab {
    id: String,
    title: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tool {
    name: String,
    description: String,
    input_schema: TomlValue,
}

pub struct ExtensionTool {
    pub name: String,
    pub description: String,
    pub input_schema: serde_json::Map<String, Value>,
}

impl std::fmt::Debug for ExtensionTool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ExtensionTool(<redacted>)")
    }
}

pub(crate) fn panel(
    files: &FileMap,
    name: &str,
    grants: &[String],
) -> Option<Vec<fleet_core::plugins::PanelTab>> {
    let manifest = parse_extension(files, name).ok()??;
    (manifest.grants == grants && grants.iter().any(|grant| grant == "ui.session_panel")).then(
        || {
            manifest
                .tabs
                .into_iter()
                .map(|Tab { id, title }| fleet_core::plugins::PanelTab { id, title })
                .collect()
        },
    )
}

pub(crate) fn is_extension_file(name: &str) -> bool {
    name.eq_ignore_ascii_case(MANIFEST) || name.eq_ignore_ascii_case(COMPONENT)
}

/// Removes extension entries if the plugin root contains the exact manifest.
pub fn strip_extension_files(files: &mut FileMap) {
    if files.contains_key(MANIFEST) {
        strip_reserved_extension_paths(files);
    }
}

pub(crate) fn strip_reserved_extension_paths(files: &mut FileMap) {
    files.retain(|path, _| {
        let root = path.as_str().split('/').next().unwrap_or_default();
        !is_extension_file(root)
    });
}

/// Returns the validated grants in canonical order, or `None` for no extension.
pub fn validate_extension(
    files: &FileMap,
    plugin_name: &str,
) -> Result<Option<Vec<String>>, ExtensionError> {
    Ok(parse_extension(files, plugin_name)?.map(|manifest| manifest.grants))
}

fn approved_tools(files: &FileMap, plugin_name: &str, grants: &[String]) -> Option<Vec<Tool>> {
    let manifest = parse_extension(files, plugin_name).ok()??;
    (manifest.grants == grants && grants.iter().any(|grant| grant == "tools"))
        .then_some(manifest.tools)
}

pub(crate) fn tool_metadata(
    files: &FileMap,
    plugin_name: &str,
    grants: &[String],
) -> Option<Vec<ExtensionTool>> {
    approved_tools(files, plugin_name, grants)?
        .into_iter()
        .map(|tool| {
            let Value::Object(input_schema) = serde_json::to_value(tool.input_schema).ok()? else {
                return None;
            };
            Some(ExtensionTool {
                name: tool.name,
                description: tool.description,
                input_schema,
            })
        })
        .collect()
}

pub(crate) fn tool_component(
    mut files: FileMap,
    plugin_name: &str,
    grants: &[String],
    tool: &str,
) -> Option<bytes::Bytes> {
    let tools = approved_tools(&files, plugin_name, grants)?;
    if !tools.iter().any(|item| item.name == tool) {
        return None;
    }
    files.remove(COMPONENT)
}

fn parse_extension(files: &FileMap, plugin_name: &str) -> Result<Option<Manifest>, ExtensionError> {
    let Some(manifest) = files.get(MANIFEST) else {
        return Ok(None);
    };
    if manifest.len() > MAX_MANIFEST {
        return Err(ExtensionError::ManifestTooLarge);
    }
    if plugin_name.eq_ignore_ascii_case(BUILTIN_PLUGIN_NAME) {
        return Err(ExtensionError::ReservedExtensionId);
    }
    if !valid_id(plugin_name) {
        return Err(ExtensionError::InvalidExtensionId);
    }
    let component = files
        .get(COMPONENT)
        .ok_or(ExtensionError::ComponentMissing)?;
    if component.len() > MAX_COMPONENT {
        return Err(ExtensionError::ComponentTooLarge);
    }
    if !component.starts_with(COMPONENT_HEADER) {
        return Err(ExtensionError::InvalidComponent);
    }
    let manifest = std::str::from_utf8(manifest).map_err(|_| ExtensionError::InvalidManifest)?;
    if !manifest_nesting_is_bounded(manifest) {
        return Err(ExtensionError::InvalidManifest);
    }
    let mut manifest: Manifest =
        toml::from_str(manifest).map_err(|_| ExtensionError::InvalidManifest)?;
    manifest.validate()?;
    manifest.grants.sort_unstable();
    Ok(Some(manifest))
}

fn manifest_nesting_is_bounded(text: &str) -> bool {
    use toml_parser::parser::{EventKind, RecursionGuard, parse_document};
    let tokens = toml_parser::Source::new(text).lex().into_vec();
    let (mut events, mut error) = (Vec::new(), None);
    let mut guard = RecursionGuard::new(&mut events, 12);
    parse_document(&tokens, &mut guard, &mut error);
    let (mut depth, mut dots) = (0, 0);
    error.is_none()
        && events.into_iter().all(|event| {
            match event.kind() {
                EventKind::InlineTableOpen | EventKind::ArrayOpen => depth += 1,
                EventKind::InlineTableClose | EventKind::ArrayClose => depth -= 1,
                EventKind::KeySep => dots += 1,
                EventKind::Newline if depth == 0 => dots = 0,
                _ => {}
            }
            depth + dots <= 12
        })
}

impl Manifest {
    fn validate(&self) -> Result<(), ExtensionError> {
        if self.api != "0.1" {
            return Err(ExtensionError::UnsupportedApi);
        }
        let mut grants = HashSet::new();
        for grant in &self.grants {
            if !matches!(grant.as_str(), "tools" | "ui.session_panel") {
                return Err(ExtensionError::UnknownGrant);
            }
            if !grants.insert(grant) {
                return Err(ExtensionError::DuplicateGrant);
            }
        }
        if self.tools.len() > 32 {
            return Err(ExtensionError::TooManyTools);
        }
        let mut names = HashSet::new();
        for tool in &self.tools {
            if !valid_name(&tool.name, 24, b'_') {
                return Err(ExtensionError::InvalidToolName);
            }
            if !names.insert(&tool.name) {
                return Err(ExtensionError::DuplicateToolId);
            }
            if !schema_is_json(&tool.input_schema) {
                return Err(ExtensionError::InvalidSchema);
            }
            let schema = serde_json::to_value(&tool.input_schema)
                .map_err(|_| ExtensionError::InvalidSchema)?;
            if schema.get("type").and_then(Value::as_str) != Some("object") {
                return Err(ExtensionError::InvalidSchema);
            }
            let schema = serde_json::to_vec(&schema).map_err(|_| ExtensionError::InvalidSchema)?;
            if schema.len() > MAX_SCHEMA {
                return Err(ExtensionError::SchemaTooLarge);
            }
        }
        if self.tabs.len() > 4 {
            return Err(ExtensionError::TooManyTabs);
        }
        let mut ids = HashSet::new();
        for tab in &self.tabs {
            if !valid_id(&tab.id) {
                return Err(ExtensionError::InvalidTabId);
            }
            if !ids.insert(&tab.id) {
                return Err(ExtensionError::DuplicateTabId);
            }
        }
        Ok(())
    }
}

fn schema_is_json(value: &TomlValue) -> bool {
    match value {
        TomlValue::Datetime(_) => false,
        TomlValue::Float(number) => number.is_finite(),
        TomlValue::Array(values) => values.iter().all(schema_is_json),
        TomlValue::Table(fields) => fields.values().all(schema_is_json),
        _ => true,
    }
}

fn valid_id(id: &str) -> bool {
    !id.starts_with('-') && valid_name(id, 20, b'-')
}

fn valid_name(name: &str, limit: usize, separator: u8) -> bool {
    !name.is_empty()
        && name.len() <= limit
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == separator)
}
