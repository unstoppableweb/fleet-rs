//! Serde models of the Canopy files the importer reads.
//!
//! Only the fields the importer needs are declared; everything else is
//! ignored. Every list is read leniently (see
//! [`lenient_vec`]) and every field has a default, so a
//! file written by a newer or older Canopy still parses as far as it goes.
//! Field names and types follow `packages/desktop-shared/src/types.ts` and
//! `packages/protocol/src/mcp-servers/index.ts` of the Canopy repository.

use std::collections::BTreeMap;
use std::fmt;

use serde::Deserialize;

use super::files::lenient_vec;

/// A string that must never be printed: MCP environment values, header
/// values, tokens. `Debug` shows nothing but its length class.
#[derive(Clone, Deserialize)]
#[serde(transparent)]
pub(super) struct Secret(String);

impl Secret {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The text of a header value up to its first space, when that word is an
    /// authentication scheme (`Bearer`, `Basic`, `Token`): the scheme is not
    /// the credential.
    pub(super) fn auth_scheme(&self) -> Option<&str> {
        let (scheme, rest) = self.0.split_once(' ')?;
        (!rest.trim().is_empty()
            && ["bearer", "basic", "token"]
                .iter()
                .any(|s| scheme.eq_ignore_ascii_case(s)))
        .then_some(scheme)
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_empty() {
            "Secret(<empty>)"
        } else {
            "Secret(<redacted>)"
        })
    }
}

// ---- projects ---------------------------------------------------------------

/// Kinds of workspace in `workspaces/index.json` and `workspace.json`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum WorkspaceKind {
    SingleRepo,
    MultiRepo,
    Cowork,
    #[default]
    #[serde(other)]
    Other,
}

/// `workspaces/index.json`.
#[derive(Debug, Default, Deserialize)]
pub(super) struct WorkspaceIndex {
    #[serde(default, deserialize_with = "lenient_vec")]
    pub(super) workspaces: Vec<IndexEntry>,
}

/// One entry of the workspace index.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(super) struct IndexEntry {
    pub(super) id: String,
    pub(super) name: String,
    #[serde(rename = "type")]
    pub(super) kind: WorkspaceKind,
}

/// `workspaces/<id>/workspace.json`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct WorkspaceConfig {
    #[serde(rename = "type")]
    pub(super) kind: WorkspaceKind,
    pub(super) repo_path: Option<String>,
    #[serde(deserialize_with = "lenient_vec")]
    pub(super) repos: Vec<RepoEntry>,
    pub(super) temporary: bool,
    pub(super) owner: Option<Owner>,
    pub(super) default_plugin_selections: Option<Selections>,
}

/// A repository of a multi-repo workspace.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct RepoEntry {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) repo_path: String,
    pub(super) manifest_url: Option<String>,
}

/// The organization binding of a workspace.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(super) struct Owner {
    #[serde(rename = "type")]
    pub(super) kind: String,
}

/// `workspaces/<id>/worktrees.json`.
#[derive(Debug, Default, Deserialize)]
pub(super) struct WorktreesFile {
    #[serde(default, deserialize_with = "lenient_vec")]
    pub(super) worktrees: Vec<WorktreeRow>,
}

/// One worktree row.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct WorktreeRow {
    pub(super) id: String,
    pub(super) setup_phase: Option<String>,
    pub(super) creation: Option<Creation>,
    /// The name the user gave the worktree (`WorktreeData.label`); Canopy
    /// leaves the key out when there is none. Anything that is not a string
    /// reads as none: a strange value must not cost the row.
    #[serde(deserialize_with = "lenient_string")]
    pub(super) label: Option<String>,
}

/// How a worktree was created (and whether that finished).
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(super) struct Creation {
    pub(super) state: Option<String>,
    /// Where each repository of the worktree was checked out.
    #[serde(deserialize_with = "lenient_vec")]
    pub(super) checkouts: Vec<CheckoutRef>,
}

/// One checkout recorded at creation (`WorktreeCreationIdentity.checkouts`).
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct CheckoutRef {
    pub(super) checkout_path: Option<String>,
}

/// A string, or none for any other kind of value.
fn lenient_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(match serde_json::Value::deserialize(deserializer)? {
        serde_json::Value::String(text) => Some(text),
        _ => None,
    })
}

// ---- selections -------------------------------------------------------------

/// `ChatTabPluginSelections`: what is switched on by default.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Selections {
    #[serde(deserialize_with = "lenient_vec")]
    pub(super) plugin_refs: Vec<PluginRef>,
}

/// A selected plugin.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct PluginRef {
    pub(super) marketplace_id: String,
    pub(super) plugin_name: String,
}

/// `preferences.json`: the envelope, or (older) the preferences themselves.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Preferences {
    pub(super) preferences: Option<PreferenceKeys>,
    pub(super) global_plugin_selections: Option<Selections>,
}

/// The preference keys the importer reads.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct PreferenceKeys {
    pub(super) global_plugin_selections: Option<Selections>,
}

// ---- skills -----------------------------------------------------------------

/// `skills/skills-lock.json`: version 2 is keyed `<sourceId>/<skill>`,
/// version 1 by skill name.
#[derive(Debug, Default, Deserialize)]
pub(super) struct SkillsLock {
    #[serde(default)]
    pub(super) skills: BTreeMap<String, LockEntry>,
}

/// One lock entry.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct LockEntry {
    pub(super) source: String,
    pub(super) source_type: String,
    pub(super) source_url: String,
}

/// `skills/<sourceId>/source.json`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct SourceJson {
    #[serde(rename = "type")]
    pub(super) kind: String,
    pub(super) source_id: String,
    pub(super) url: String,
}

// ---- MCP --------------------------------------------------------------------

/// `mcp-servers/index.json`: only the ids are used.
#[derive(Debug, Default, Deserialize)]
pub(super) struct McpIndex {
    #[serde(default, deserialize_with = "lenient_vec")]
    pub(super) servers: Vec<McpIndexEntry>,
}

/// One index row.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(super) struct McpIndexEntry {
    pub(super) id: String,
}

/// `mcp-servers/server-<id>.json`.
#[derive(Debug, Default, Deserialize)]
pub(super) struct McpServerFile {
    #[serde(default)]
    pub(super) server: McpServer,
}

/// A server: the definition (what) and its configurations (how).
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(super) struct McpServer {
    pub(super) definition: McpDefinition,
    #[serde(deserialize_with = "lenient_vec")]
    pub(super) configs: Vec<McpConfig>,
}

/// The server definition.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct McpDefinition {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) description: Option<String>,
    #[serde(rename = "type")]
    pub(super) kind: String,
    pub(super) command: Option<String>,
    pub(super) args: Vec<String>,
    pub(super) url: Option<String>,
    pub(super) headers: BTreeMap<String, Secret>,
    /// Non-secret OAuth settings only. Unknown fields, including the client
    /// secret and endpoint overrides, are discarded while deserializing.
    pub(super) oauth: Option<McpOAuth>,
}

/// OAuth metadata safe to import. `clientSecret` and endpoint URLs are never
/// retained; endpoint presence is enough to add an omission note.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct McpOAuth {
    #[serde(deserialize_with = "lenient_string")]
    pub(super) client_id: Option<String>,
    #[serde(deserialize_with = "lenient_vec")]
    pub(super) scopes: Vec<String>,
    #[serde(deserialize_with = "lenient_bool")]
    pub(super) vendor_registered_redirect: bool,
    #[serde(deserialize_with = "lenient_u16")]
    pub(super) callback_port: Option<u16>,
    #[serde(rename = "authorizationUrl", deserialize_with = "is_present")]
    pub(super) has_authorization_url: bool,
    #[serde(rename = "tokenUrl", deserialize_with = "is_present")]
    pub(super) has_token_url: bool,
}

/// One launchable configuration of a server.
#[derive(Debug, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct McpConfig {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) description: Option<String>,
    pub(super) enabled: bool,
    pub(super) env_vars: BTreeMap<String, Secret>,
    pub(super) extra_args: Vec<String>,
    pub(super) extra_headers: BTreeMap<String, Secret>,
    pub(super) auth_token: Option<Secret>,
}

fn lenient_bool<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(matches!(
        serde_json::Value::deserialize(deserializer)?,
        serde_json::Value::Bool(true)
    ))
}

fn lenient_u16<'de, D>(deserializer: D) -> Result<Option<u16>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(serde_json::Value::deserialize(deserializer)?
        .as_u64()
        .and_then(|port| u16::try_from(port).ok()))
}

fn is_present<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<serde::de::IgnoredAny>::deserialize(deserializer)?.is_some())
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: String::new(),
            description: None,
            enabled: true,
            env_vars: BTreeMap::new(),
            extra_args: Vec::new(),
            extra_headers: BTreeMap::new(),
            auth_token: None,
        }
    }
}

// ---- plugins ----------------------------------------------------------------

/// `plugins-cache.json` (versions 1 and 2 share the fields read here).
#[derive(Debug, Default, Deserialize)]
pub(super) struct PluginsCache {
    #[serde(default, deserialize_with = "lenient_vec")]
    pub(super) marketplaces: Vec<Marketplace>,
}

/// A marketplace Canopy manages.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Marketplace {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) source_type: String,
    pub(super) source_url: String,
    #[serde(deserialize_with = "lenient_vec")]
    pub(super) plugins: Vec<CachedPlugin>,
}

/// A plugin in a marketplace.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct CachedPlugin {
    pub(super) name: String,
    pub(super) source_path: String,
    pub(super) external_source: Option<ExternalSource>,
}

/// A plugin hosted outside its marketplace's repository.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(super) struct ExternalSource {
    pub(super) url: Option<String>,
    pub(super) path: Option<String>,
    #[serde(rename = "ref")]
    pub(super) git_ref: Option<String>,
}
