//! Canopy's MCP servers as import items, with every credential withheld.
//!
//! Canopy keeps MCP environment values, header values, bearer tokens and
//! OAuth client secrets as **plain text** in `mcp-servers/server-<id>.json`
//! (the "stored secret" references of its IPC layer exist only on replies).
//! Anything read here that could be a credential is dropped inside the parser.
//! Fresh server items carry unset secret slots; a command-line argument that
//! needs a credential is unavailable because arguments have no secret slot.
//! The migration reader accepts only whole-value placeholders from old fleet
//! wrapper plugins and turns them into `env:` references. No source value
//! leaves this module in an item, plan or log.
//!
//! Every configuration of a server is its own managed-server item: it is the
//! unit Canopy launches. The migration reader pairs old wrapper ledgers with
//! the corresponding scanned configuration for its non-secret auth settings.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::Read as _;
use std::path::Path;

use fleet_core::endpoint::SecretRef;
use fleet_core::import::{ImportFact, ImportItemId, ImportItemKind, ImportNote};
use fleet_core::mcp_servers::{CallbackHost, McpAuth, McpCallback, SecretSlot};
use serde::Deserialize;
use serde_json::Value;

use super::credentials::{
    is_env_reference, is_header_flag, is_secret_flag, looks_like_credential, redact_url,
    shell_tokens,
};
use super::files::{Loaded, Notes, is_link_meta, is_safe_segment, read_versioned};
use super::model::{McpConfig, McpDefinition, McpIndex, McpOAuth, McpServerFile, Secret};
use crate::source::{Intent, McpIntent, McpSpec, SourceItem, slugify};

/// Most servers one scan lists.
const MAX_SERVERS: usize = 500;
/// Maximum length of a managed server name.
const MAX_SERVER_NAME: usize = 64;
/// Longest source wrapper name used to distinguish colliding configurations.
const MAX_PLUGIN_NAME: usize = 64;

/// Reads every MCP server under `root`.
pub(super) fn scan(root: &Path, notes: &mut Notes) -> Vec<SourceItem> {
    let dir = root.join("mcp-servers");
    #[cfg(windows)]
    if let Err(err) = super::files::open_dir_no_follow(&dir) {
        if err.kind() != std::io::ErrorKind::NotFound {
            super::files::warn_refused_dir("mcp-servers", &err, notes);
        }
        return Vec::new();
    }
    #[cfg(not(windows))]
    if !dir.is_dir() {
        return Vec::new();
    }
    let mut files = Vec::new();
    for id in server_ids(&dir, notes).into_iter().take(MAX_SERVERS) {
        let rel = format!("mcp-servers/server-{id}.json");
        let file: McpServerFile =
            match read_versioned(&dir.join(format!("server-{id}.json")), &rel, &[1], notes) {
                Loaded::Found(file) => file,
                Loaded::Missing => {
                    notes.warn(&rel, "is listed in the index but missing; skipped");
                    continue;
                }
                Loaded::Unusable => continue,
            };
        if file.server.definition.id != id {
            notes.warn(&rel, "names a different server than its file name; skipped");
            continue;
        }
        files.push(file);
    }
    let colliding = colliding_configs(&files);
    files
        .iter()
        .flat_map(|file| server_items(file, &colliding))
        .collect()
}

/// The `(server id, config id)` of every configuration whose managed name,
/// wrapper name or argument-variable prefix collides with another one. Such
/// configurations are told apart by a hash of their ids; the rest keep
/// readable names.
fn colliding_configs(files: &[McpServerFile]) -> HashSet<(String, String)> {
    let mut plugins: HashMap<String, usize> = HashMap::new();
    let mut scopes: HashMap<String, usize> = HashMap::new();
    let mut server_names: HashMap<String, usize> = HashMap::new();
    let names = |file: &McpServerFile| {
        let many = file.server.configs.len() > 1;
        file.server
            .configs
            .iter()
            .filter(|config| is_safe_segment(&config.id))
            .map(|config| {
                let config_name = many.then_some(config.name.as_str());
                (
                    (file.server.definition.id.clone(), config.id.clone()),
                    plugin_name(&file.server.definition.name, config_name),
                    scope_name(&file.server.definition.name, config_name),
                    server_name(&file.server.definition.name, config_name, None),
                )
            })
            .collect::<Vec<_>>()
    };
    let all: Vec<_> = files.iter().flat_map(names).collect();
    for (_, plugin, scope, name) in &all {
        *plugins.entry(plugin.clone()).or_default() += 1;
        *scopes.entry(scope.clone()).or_default() += 1;
        *server_names.entry(name.clone()).or_default() += 1;
    }
    all.into_iter()
        .filter(|(_, plugin, scope, name)| {
            plugins[plugin] > 1 || scopes[scope] > 1 || server_names[name] > 1
        })
        .map(|(key, _, _, _)| key)
        .collect()
}

/// Server ids: the index when it reads, else the `server-*.json` files.
fn server_ids(dir: &Path, notes: &mut Notes) -> Vec<String> {
    let mut ids: Vec<String> = match read_versioned::<McpIndex>(
        &dir.join("index.json"),
        "mcp-servers/index.json",
        &[1],
        notes,
    ) {
        Loaded::Found(index) => index.servers.into_iter().map(|s| s.id).collect(),
        Loaded::Missing | Loaded::Unusable => fs::read_dir(dir)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .filter_map(|e| e.file_name().into_string().ok())
            .filter_map(|n| {
                n.strip_prefix("server-")
                    .and_then(|n| n.strip_suffix(".json"))
                    .map(str::to_owned)
            })
            .collect(),
    };
    ids.retain(|id| is_safe_segment(id));
    ids.sort();
    ids.dedup();
    ids
}

fn server_items(file: &McpServerFile, colliding: &HashSet<(String, String)>) -> Vec<SourceItem> {
    let definition = &file.server.definition;
    let many = file.server.configs.len() > 1;
    file.server
        .configs
        .iter()
        .filter(|config| is_safe_segment(&config.id))
        .map(|config| {
            let key = (definition.id.clone(), config.id.clone());
            let tag = colliding
                .contains(&key)
                .then(|| super::short_hash(&format!("{}/{}", key.0, key.1)));
            config_item(definition, config, many, tag.as_deref())
        })
        .collect()
}

/// What building one spec withheld and noticed.
#[derive(Debug, Default)]
struct Build {
    /// Secret slot labels whose values the user has to supply.
    withheld: Vec<String>,
    notes: Vec<ImportNote>,
    /// A command-line value had to be replaced, and arguments have no slot.
    credential_in_args: bool,
}

impl Build {
    /// Adds a warning unless the same one is already there.
    fn note_once(&mut self, text: &str) {
        if !self.notes.iter().any(|n| n.text == text) {
            self.notes.push(ImportNote::warning(text));
        }
    }

    fn withhold(&mut self, slot: String) -> SecretSlot {
        self.withheld.push(slot);
        SecretSlot::Unset
    }

    fn withhold_arg(&mut self, variable: &str) -> String {
        self.credential_in_args = true;
        format!("${{{variable}}}")
    }
}

/// `tag` tells a configuration apart from others whose names slug the same.
fn config_item(
    definition: &McpDefinition,
    config: &McpConfig,
    many: bool,
    tag: Option<&str>,
) -> SourceItem {
    let name = if many && !config.name.is_empty() {
        format!("{} ({})", definition.name, config.name)
    } else {
        definition.name.clone()
    };
    let config_name = many.then_some(config.name.as_str());
    let mut scope = scope_name(&definition.name, config_name);
    if let Some(tag) = tag {
        scope = format!("{scope}_{}", tag.to_ascii_uppercase());
    }
    let mut build = Build::default();
    let (spec, auth, mut unavailable) = match definition.kind.as_str() {
        "command" => stdio_spec(definition, config, &scope, &mut build),
        "http" => http_spec(definition, config, &mut build),
        other => (
            None,
            McpAuth::None,
            Some(format!("Unsupported MCP server type `{other}`")),
        ),
    };
    if build.credential_in_args {
        unavailable.get_or_insert_with(|| {
            "passes a credential on the command line; add it in fleet with the secret as an env value"
                .to_owned()
        });
    }
    let mut facts = Vec::new();
    if many && !config.name.is_empty() {
        facts.push(ImportFact::new("Configuration", config.name.clone()));
    }
    facts.push(ImportFact::new(
        "Transport",
        match definition.kind.as_str() {
            "command" => "stdio (local command)",
            "http" => "HTTP",
            _ => "unknown",
        },
    ));
    if let Some(spec) = &spec {
        facts.push(ImportFact::new("Target", describe(spec)));
    }
    let mut notes = std::mem::take(&mut build.notes);
    if !build.withheld.is_empty() {
        notes.push(ImportNote::info(format!(
            "Secret slots need values in fleet: {}",
            build.withheld.join(", ")
        )));
    }
    if let Some(oauth) = &definition.oauth {
        notes.push(ImportNote::info(
            "OAuth sign-in is required; Canopy's sign-in is not imported",
        ));
        if oauth.has_authorization_url || oauth.has_token_url {
            notes.push(ImportNote::warning(
                "Canopy's authorization and token endpoint overrides are not carried; fleet uses OAuth discovery",
            ));
        }
    }
    if !config.enabled {
        notes.push(ImportNote::info("Turned off in Canopy"));
    }
    let server = server_name(&definition.name, config_name, tag);
    let description = config
        .description
        .as_deref()
        .filter(|text| !text.trim().is_empty())
        .or_else(|| {
            definition
                .description
                .as_deref()
                .filter(|text| !text.trim().is_empty())
        })
        .unwrap_or_default()
        .to_owned();
    SourceItem {
        id: ImportItemId::new(format!("mcp:{}/{}", definition.id, config.id)),
        kind: ImportItemKind::McpServer,
        name,
        group: None,
        facts,
        notes,
        selected: config.enabled,
        unavailable: unavailable.clone(),
        intent: Intent::McpServer(McpIntent {
            name: server,
            description,
            spec: spec.unwrap_or(McpSpec::Stdio {
                command: String::new(),
                args: Vec::new(),
                env: BTreeMap::new(),
            }),
            auth,
        }),
    }
}

fn server_name(name: &str, config: Option<&str>, tag: Option<&str>) -> String {
    let mut base = slugify(name, 39);
    if base.is_empty() {
        base.push_str("server");
    }
    if let Some(config) = config {
        let suffix = slugify(config, 24);
        if !suffix.is_empty() {
            base.push('-');
            base.push_str(&suffix);
        }
    }
    if base == "fleet" {
        base.clear();
        base.push_str("canopy-fleet");
    } else if base.starts_with("plugin-") {
        base.insert_str(0, "canopy-");
    }
    if let Some(tag) = tag {
        base.truncate(MAX_SERVER_NAME.saturating_sub(tag.len() + 1));
        base = format!("{}-{tag}", base.trim_end_matches('-'));
    }
    base.truncate(MAX_SERVER_NAME);
    base.trim_end_matches('-').to_owned()
}

fn describe(spec: &McpSpec) -> String {
    match spec {
        McpSpec::Stdio { command, args, .. } => std::iter::once(command.as_str())
            .chain(args.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(" "),
        McpSpec::Http { url, .. } => url.clone(),
    }
}

fn plugin_name(server: &str, config: Option<&str>) -> String {
    let mut name = format!("canopy-mcp-{}", slugify(server, 40));
    if let Some(config) = config {
        let config = slugify(config, 24);
        if !config.is_empty() {
            name.push('-');
            name.push_str(&config);
        }
    }
    if name == "canopy-mcp-" {
        name = format!("canopy-mcp-{}", super::short_hash(server));
    }
    name.truncate(MAX_PLUGIN_NAME);
    name.trim_end_matches('-').to_owned()
}

/// `FLEET_MCP_<SERVER>[_<CONFIG>]`: the prefix of this item's variables.
fn scope_name(server: &str, config: Option<&str>) -> String {
    let mut scope = format!("FLEET_MCP_{}", variable_part(server));
    if let Some(config) = config {
        let part = variable_part(config);
        if !part.is_empty() {
            scope.push('_');
            scope.push_str(&part);
        }
    }
    scope
}

/// Upper-case ASCII letters and digits, other runs becoming one `_`.
fn variable_part(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_uppercase());
        } else if !out.is_empty() && !out.ends_with('_') {
            out.push('_');
        }
    }
    out.trim_end_matches('_').to_owned()
}

fn valid_env_key(key: &str) -> bool {
    let mut chars = key.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

type Built = (Option<McpSpec>, McpAuth, Option<String>);

fn stdio_spec(
    definition: &McpDefinition,
    config: &McpConfig,
    scope: &str,
    build: &mut Build,
) -> Built {
    let command = definition.command.clone().unwrap_or_default();
    if command.trim().is_empty() {
        return (
            None,
            McpAuth::None,
            Some("The server has no command".to_owned()),
        );
    }
    let raw_args: Vec<&String> = definition.args.iter().chain(&config.extra_args).collect();
    let args = sanitize_args(&raw_args, scope, build);
    let mut env = BTreeMap::new();
    for key in config.env_vars.keys() {
        if !valid_env_key(key) {
            build.notes.push(ImportNote::warning(format!(
                "Environment variable `{}` has an unusable name and was left out",
                key.chars().take(40).collect::<String>()
            )));
            continue;
        }
        env.insert(key.clone(), build.withhold(key.clone()));
    }
    (
        Some(McpSpec::Stdio { command, args, env }),
        McpAuth::None,
        None,
    )
}

/// What the previous flag says about the word that follows it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Next {
    #[default]
    Ordinary,
    /// `--password`, `--key`: the next word is the credential.
    Secret,
    /// `-H`, `--header`: the next word is `Name: value`.
    Header,
}

/// Replaces everything in the arguments that may carry a credential.
///
/// Stdio servers are launched from free-form argument lists, so a secret can
/// hide in many shapes, all of which are covered: the word after a secret
/// flag (`--key X`), `--flag=X`, `NAME=X` with a secret-looking name, a header
/// (`--header "Authorization: Bearer X"`), a URL with userinfo or a query
/// string, a token-shaped word, and any of these inside one shell string
/// (`-c "API_KEY=X node server.js"`). It replaces too much by design.
fn sanitize_args(args: &[&String], scope: &str, build: &mut Build) -> Vec<String> {
    let mut next = Next::default();
    args.iter()
        .enumerate()
        .map(|(index, arg)| {
            let n = index + 1;
            sanitize_arg(arg, &format!("{scope}_ARG{n}"), &mut next, build)
        })
        .collect()
}

fn sanitize_arg(arg: &str, variable: &str, next: &mut Next, build: &mut Build) -> String {
    // A whole argument that is the value of the flag before it.
    match *next {
        Next::Secret if !arg.starts_with('-') && !arg.is_empty() => {
            *next = Next::Ordinary;
            return withhold_unless_reference(arg, variable, build);
        }
        Next::Header if !arg.starts_with('-') && !arg.is_empty() => {
            *next = Next::Ordinary;
            return header_argument(arg, variable, build);
        }
        _ => {}
    }
    // `Authorization: Bearer X` given without its `-H`.
    if let Some((name, _)) = arg.split_once(':')
        && valid_header_name(name)
        && is_secret_flag(name)
        && !arg.contains("://")
    {
        *next = Next::Ordinary;
        return header_argument(arg, variable, build);
    }
    // `--flag=value` is one word whatever the value holds.
    let words = if arg.starts_with('-') && arg.contains('=') {
        std::iter::once(0..arg.len()).collect()
    } else {
        shell_tokens(arg)
    };
    let many = words.len() > 1;
    let mut out = String::with_capacity(arg.len());
    let mut copied = 0;
    for (position, word) in words.into_iter().enumerate() {
        out.push_str(&arg[copied..word.start]);
        copied = word.end;
        let variable = if many {
            format!("{variable}_{}", position + 1)
        } else {
            variable.to_owned()
        };
        out.push_str(&sanitize_word(&arg[word], &variable, next, build));
    }
    out.push_str(&arg[copied..]);
    // A flag at the end of a string applies to the next argument; anything
    // else ends the pending state, which `sanitize_word` already handled.
    out
}

/// One whitespace-free word (or quoted run) of an argument.
fn sanitize_word(word: &str, variable: &str, next: &mut Next, build: &mut Build) -> String {
    let bare = word.trim_matches(['"', '\'']);
    match std::mem::take(next) {
        Next::Secret if !bare.starts_with('-') && !bare.is_empty() => {
            return withhold_unless_reference(bare, variable, build);
        }
        Next::Header if !bare.starts_with('-') && !bare.is_empty() => {
            return header_argument(bare, variable, build);
        }
        _ => {}
    }
    if bare.starts_with('-') {
        let Some((flag, value)) = bare.split_once('=') else {
            *next = if is_header_flag(bare) {
                Next::Header
            } else if is_secret_flag(bare) {
                Next::Secret
            } else {
                Next::Ordinary
            };
            return word.to_owned();
        };
        if value.is_empty() || is_env_reference(value) {
            return word.to_owned();
        }
        if is_header_flag(flag) {
            return format!("{flag}={}", header_argument(value, variable, build));
        }
        if is_secret_flag(flag) || (looks_like_credential(value) && redact_url(value).is_none()) {
            let placeholder = build.withhold_arg(variable);
            return format!("{flag}={placeholder}");
        }
    } else if let Some((name, value)) = bare.split_once('=')
        && valid_env_key(name)
        && is_secret_flag(name)
        && !value.is_empty()
        && !is_env_reference(value.trim_matches(['"', '\'']))
    {
        let placeholder = build.withhold_arg(variable);
        return format!("{name}={placeholder}");
    }
    if let Some(clean) = redact_url(bare) {
        build.note_once(URL_DROPPED);
        build.credential_in_args = true;
        return clean;
    }
    if !bare.starts_with('-') && looks_like_credential(bare) {
        return build.withhold_arg(variable);
    }
    word.to_owned()
}

const URL_DROPPED: &str = "A URL in the command's arguments had its credentials or query string \
     dropped (they can hold a secret); add back any part the server needs";

fn withhold_unless_reference(value: &str, variable: &str, build: &mut Build) -> String {
    if is_env_reference(value.trim_matches(['"', '\''])) {
        value.to_owned()
    } else {
        build.withhold_arg(variable)
    }
}

/// A `Name: value` header argument with the value withheld, keeping the name
/// and an authentication scheme (`Bearer`) so the placeholder is only the
/// secret. Without a header shape the whole argument is withheld.
fn header_argument(header: &str, variable: &str, build: &mut Build) -> String {
    let header = header.trim_matches(['"', '\'']);
    let Some((name, value)) = header.split_once(':') else {
        return build.withhold_arg(variable);
    };
    let (name, value) = (name.trim(), value.trim());
    if !valid_header_name(name) {
        return build.withhold_arg(variable);
    }
    if value.is_empty() || is_env_reference(value) {
        return header.to_owned();
    }
    let scheme = value
        .split_once(' ')
        .map(|(scheme, _)| scheme)
        .filter(|scheme| {
            ["bearer", "basic", "token", "digest"]
                .iter()
                .any(|s| scheme.eq_ignore_ascii_case(s))
        });
    let placeholder = build.withhold_arg(variable);
    match scheme {
        Some(scheme) => format!("{name}: {scheme} {placeholder}"),
        None => format!("{name}: {placeholder}"),
    }
}

fn http_spec(definition: &McpDefinition, config: &McpConfig, build: &mut Build) -> Built {
    let url = definition.url.clone().unwrap_or_default();
    let Some(url) = clean_url(&url, build) else {
        return (
            None,
            McpAuth::None,
            Some("The server has no usable URL".to_owned()),
        );
    };
    let merged: BTreeMap<&String, &Secret> = definition
        .headers
        .iter()
        .chain(&config.extra_headers)
        .collect();
    let has_authorization_header = merged
        .keys()
        .any(|name| name.eq_ignore_ascii_case("authorization"));
    let bearer_header = merged.iter().find(|(name, value)| {
        name.eq_ignore_ascii_case("authorization")
            && value
                .auth_scheme()
                .is_some_and(|scheme| scheme.eq_ignore_ascii_case("bearer"))
    });
    let auth = if let Some(oauth) = &definition.oauth {
        oauth_auth(oauth)
    } else if bearer_header.is_some()
        || (!has_authorization_header && config.auth_token.as_ref().is_some_and(|v| !v.is_empty()))
    {
        McpAuth::Bearer {
            secret: SecretSlot::Unset,
        }
    } else {
        McpAuth::None
    };

    let mut headers = BTreeMap::new();
    for (name, value) in merged {
        if !valid_header_name(name) {
            continue;
        }
        let is_authorization = name.eq_ignore_ascii_case("authorization");
        let is_bearer_authorization = name.eq_ignore_ascii_case("authorization")
            && value
                .auth_scheme()
                .is_some_and(|scheme| scheme.eq_ignore_ascii_case("bearer"));
        if is_authorization && (definition.oauth.is_some() || is_bearer_authorization) {
            // OAuth owns Authorization when present; otherwise the bearer slot
            // is represented in `auth`, not duplicated in static headers.
            if definition.oauth.is_some() && !is_bearer_authorization {
                build.note_once(
                    "The Authorization header is omitted because OAuth owns authorization",
                );
            }
            continue;
        }
        headers.insert(name.clone(), build.withhold(name.clone()));
    }
    if matches!(&auth, McpAuth::Bearer { .. }) {
        build.withheld.push("Authorization bearer".to_owned());
    }
    (Some(McpSpec::Http { url, headers }), auth, None)
}

fn oauth_auth(oauth: &McpOAuth) -> McpAuth {
    let callback = oauth
        .vendor_registered_redirect
        .then_some(oauth.callback_port)
        .flatten()
        .filter(|port| *port != 0)
        .map(|port| McpCallback {
            host: CallbackHost::Localhost,
            port,
            path: "/callback".to_owned(),
        });
    McpAuth::OAuth {
        scopes: oauth
            .scopes
            .iter()
            .filter(|scope| !scope.trim().is_empty())
            .cloned()
            .collect(),
        client_id: oauth
            .client_id
            .as_deref()
            .filter(|client_id| !client_id.trim().is_empty())
            .map(str::to_owned),
        client_secret: SecretSlot::Unset,
        callback,
    }
}

fn valid_header_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

/// The URL without userinfo, query string and fragment; `None` unless it is
/// an `http(s)` URL with a host.
fn clean_url(url: &str, build: &mut Build) -> Option<String> {
    let url = url.trim();
    let (scheme, rest) = url.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let (location, query) = match rest.find(['?', '#']) {
        Some(at) => (&rest[..at], true),
        None => (rest, false),
    };
    let (authority, path) = location
        .split_once('/')
        .map_or((location, ""), |(a, p)| (a, p));
    let (userinfo, host) = authority
        .rsplit_once('@')
        .map_or((false, authority), |(_, h)| (true, h));
    if host.is_empty() {
        return None;
    }
    if query || userinfo {
        build.notes.push(ImportNote::warning(
            "The URL's credentials or query string were dropped (they can hold a secret); \
             add back any part the server needs",
        ));
    }
    Some(if path.is_empty() {
        format!("{scheme}://{host}")
    } else {
        format!("{scheme}://{host}/{path}")
    })
}

const MIGRATION_SOURCE_GONE: &str =
    "Canopy configuration is no longer available; authentication is unknown";
const MIGRATION_WRAPPER_UNAVAILABLE: &str = "The wrapper MCP configuration is missing or malformed";
const MIGRATION_UNSUPPORTED_VALUE: &str =
    "The wrapper contains a value that is not a supported whole-value secret reference";
const MIGRATION_EMBEDDED_PLACEHOLDER: &str =
    "A secret placeholder is embedded in a larger value and has no managed secret slot";
const MIGRATION_ARGUMENT_UNAVAILABLE: &str = "The wrapper passes a credential or placeholder in a command argument; configure it in fleet as an environment value";

/// Upper byte limit for reading a wrapper plugin's `import.json` staging
/// ledger (`1 MiB`), shared across migration discovery and import planning.
pub const MAX_WRAPPER_LEDGER_BYTES: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct WrapperLedger {
    version: u32,
    source: String,
    items: Vec<String>,
}

/// The wrappers whose provenance appears in a valid fleet-owned ledger.
#[cfg(all(test, windows))]
pub(super) fn migrations(
    scan: &super::super::source::SourceScan,
    staging: &Path,
) -> Vec<SourceItem> {
    let mut notes = Notes::default();
    migrations_with_notes(scan, staging, &mut notes)
}

/// The wrappers whose provenance appears in a valid fleet-owned ledger.
pub(super) fn migrations_with_notes(
    scan: &super::super::source::SourceScan,
    staging: &Path,
    notes: &mut Notes,
) -> Vec<SourceItem> {
    if scan.install.source != fleet_core::import::ImportSourceKind::Canopy {
        return Vec::new();
    }
    #[cfg(windows)]
    let staging_buf = match std::path::absolute(staging) {
        Ok(abs) => match super::files::open_dir_no_follow(&abs) {
            Ok(_) => abs,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(err) => {
                super::files::warn_refused_dir("mcp-migrations", &err, notes);
                return Vec::new();
            }
        },
        Err(err) => {
            notes.warn(
                "mcp-migrations",
                format!("could not be read ({}); skipped", err.kind()),
            );
            return Vec::new();
        }
    };
    #[cfg(windows)]
    let staging = staging_buf.as_path();
    #[cfg(not(windows))]
    match check_staging_path(staging) {
        StagingPathCheck::Ready => {}
        StagingPathCheck::Missing => return Vec::new(),
        StagingPathCheck::Symlink => {
            notes.warn(
                "mcp-migrations",
                "is a symbolic link, which fleet does not follow; skipped",
            );
            return Vec::new();
        }
        StagingPathCheck::Unreadable(kind) => {
            notes.warn(
                "mcp-migrations",
                format!("could not be read ({kind}); skipped"),
            );
            return Vec::new();
        }
    }
    let scanned: HashMap<&str, &SourceItem> = scan
        .items
        .iter()
        .filter(|item| item.kind == ImportItemKind::McpServer)
        .map(|item| (item.id.as_str(), item))
        .collect();
    let entries = match fs::read_dir(staging) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(err) => {
            notes.warn(
                "mcp-migrations",
                format!("could not be read ({}); skipped", err.kind()),
            );
            return Vec::new();
        }
    };
    let mut entries: Vec<_> = entries.filter_map(Result::ok).collect();
    entries.sort_by_key(fs::DirEntry::file_name);
    let mut items = Vec::new();
    let (mut warned, mut suppressed) = (0usize, 0usize);
    let mut warn_wrapper = |what: &str, problem: String, notes: &mut Notes| {
        if warned < MAX_WRAPPER_WARNINGS {
            warned += 1;
            notes.warn(what, problem);
        } else {
            suppressed += 1;
        }
    };
    for entry in entries {
        let Ok(plugin) = entry.file_name().into_string() else {
            continue;
        };
        if !plugin.starts_with("canopy-mcp-") || !is_safe_segment(&plugin) {
            continue;
        }
        let wrapper = entry.path();
        match fs::symlink_metadata(&wrapper) {
            Ok(metadata) if metadata.is_dir() && !is_link_meta(&metadata) => {}
            Ok(metadata) if is_link_meta(&metadata) => {
                warn_wrapper(
                    &format!("mcp-migrations/{plugin}"),
                    "is a symbolic link, which fleet does not follow; skipped".to_owned(),
                    notes,
                );
                continue;
            }
            Ok(_) => continue,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                warn_wrapper(
                    &format!("mcp-migrations/{plugin}"),
                    format!("could not be read ({}); skipped", err.kind()),
                    notes,
                );
                continue;
            }
        }
        let source_item = match read_wrapper_ledger(&wrapper) {
            LedgerRead::Found(item) => item,
            LedgerRead::MissingOrInvalid => continue,
            LedgerRead::Symlink => {
                warn_wrapper(
                    &format!("mcp-migrations/{plugin}"),
                    "is a symbolic link, which fleet does not follow; skipped".to_owned(),
                    notes,
                );
                continue;
            }
            LedgerRead::Unreadable(kind) => {
                warn_wrapper(
                    &format!("mcp-migrations/{plugin}"),
                    format!("could not be read ({kind}); skipped"),
                    notes,
                );
                continue;
            }
        };
        items.push(migration_item(
            &plugin,
            &source_item,
            &wrapper,
            scanned.get(source_item.as_str()).copied(),
        ));
    }
    if suppressed > 0 {
        notes.warn(
            "mcp-migrations",
            format!("... and {suppressed} more skipped wrapper(s)"),
        );
    }
    items
}

/// Most individual wrapper warnings emitted per MCP migration scan.
const MAX_WRAPPER_WARNINGS: usize = 32;

#[cfg(any(not(windows), test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StagingPathCheck {
    Ready,
    Missing,
    Symlink,
    Unreadable(std::io::ErrorKind),
}

#[cfg(any(not(windows), test))]
fn classify_staging_ancestors(
    staging: &Path,
    mut inspect: impl FnMut(&Path) -> StagingPathCheck,
) -> StagingPathCheck {
    let (mut missing, mut unreadable) = (false, None);
    for path in staging.ancestors().take(3) {
        match inspect(path) {
            StagingPathCheck::Symlink => return StagingPathCheck::Symlink,
            StagingPathCheck::Ready => {}
            StagingPathCheck::Missing => missing = true,
            StagingPathCheck::Unreadable(kind) => {
                unreadable.get_or_insert(kind);
            }
        }
    }
    unreadable.map_or(
        if missing {
            StagingPathCheck::Missing
        } else {
            StagingPathCheck::Ready
        },
        StagingPathCheck::Unreadable,
    )
}

#[cfg(not(windows))]
fn check_staging_path(staging: &Path) -> StagingPathCheck {
    classify_staging_ancestors(staging, |path| match fs::symlink_metadata(path) {
        Ok(m) if is_link_meta(&m) => StagingPathCheck::Symlink,
        Ok(m) if m.is_dir() => StagingPathCheck::Ready,
        Ok(_) => StagingPathCheck::Unreadable(std::io::ErrorKind::NotADirectory),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => StagingPathCheck::Missing,
        Err(e) => StagingPathCheck::Unreadable(e.kind()),
    })
}

fn is_real_directory(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir() && !is_link_meta(&metadata))
}

enum JsonFileRead {
    Found(Value),
    MissingOrInvalid,
    Symlink,
    Unreadable(std::io::ErrorKind),
}

enum LedgerRead {
    Found(String),
    MissingOrInvalid,
    Symlink,
    Unreadable(std::io::ErrorKind),
}

fn read_json_file_checked(path: &Path, limit: u64) -> JsonFileRead {
    #[cfg(windows)]
    let mut file = match super::files::open_regular_no_follow(path) {
        Ok(file) => file,
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::IsADirectory
            ) =>
        {
            return JsonFileRead::MissingOrInvalid;
        }
        Err(err)
            if err.kind() == std::io::ErrorKind::PermissionDenied
                && err
                    .get_ref()
                    .is_some_and(|src| src.to_string() == "reparse point") =>
        {
            return JsonFileRead::Symlink;
        }
        Err(err) => return JsonFileRead::Unreadable(err.kind()),
    };
    #[cfg(not(windows))]
    let mut file = {
        match fs::symlink_metadata(path) {
            Ok(metadata) if is_link_meta(&metadata) => return JsonFileRead::Symlink,
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return JsonFileRead::MissingOrInvalid,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return JsonFileRead::MissingOrInvalid;
            }
            Err(err) => return JsonFileRead::Unreadable(err.kind()),
        }
        match fs::File::open(path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return JsonFileRead::MissingOrInvalid;
            }
            Err(err) => return JsonFileRead::Unreadable(err.kind()),
        }
    };
    let metadata = match file.metadata() {
        Ok(metadata) => metadata,
        Err(err) => return JsonFileRead::Unreadable(err.kind()),
    };
    if !metadata.is_file() || metadata.len() > limit {
        return JsonFileRead::MissingOrInvalid;
    }
    let Ok(capacity) = usize::try_from(metadata.len()) else {
        return JsonFileRead::MissingOrInvalid;
    };
    let mut bytes = Vec::with_capacity(capacity);
    if let Err(err) = file
        .by_ref()
        .take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
    {
        return JsonFileRead::Unreadable(err.kind());
    }
    if !u64::try_from(bytes.len()).is_ok_and(|n| n <= limit) {
        return JsonFileRead::MissingOrInvalid;
    }
    serde_json::from_slice(&bytes).map_or(JsonFileRead::MissingOrInvalid, JsonFileRead::Found)
}

fn read_json_file(path: &Path) -> Option<Value> {
    match read_json_file_checked(path, super::files::MAX_JSON_BYTES) {
        JsonFileRead::Found(value) => Some(value),
        JsonFileRead::MissingOrInvalid | JsonFileRead::Symlink | JsonFileRead::Unreadable(_) => {
            None
        }
    }
}

fn read_wrapper_ledger(wrapper: &Path) -> LedgerRead {
    let value = match read_json_file_checked(&wrapper.join("import.json"), MAX_WRAPPER_LEDGER_BYTES)
    {
        JsonFileRead::Found(value) => value,
        JsonFileRead::MissingOrInvalid => return LedgerRead::MissingOrInvalid,
        JsonFileRead::Symlink => return LedgerRead::Symlink,
        JsonFileRead::Unreadable(kind) => return LedgerRead::Unreadable(kind),
    };
    let Ok(ledger) = serde_json::from_value::<WrapperLedger>(value) else {
        return LedgerRead::MissingOrInvalid;
    };
    if ledger.version != 1 || ledger.source != "canopy" {
        return LedgerRead::MissingOrInvalid;
    }
    let mut item_ids: Vec<String> = ledger
        .items
        .into_iter()
        .filter(|item| valid_mcp_item_id(item))
        .collect();
    item_ids.sort();
    item_ids.dedup();
    if item_ids.len() == 1 {
        LedgerRead::Found(item_ids.remove(0))
    } else {
        LedgerRead::MissingOrInvalid
    }
}

fn valid_mcp_item_id(item: &str) -> bool {
    item.strip_prefix("mcp:")
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(server, config)| is_safe_segment(server) && is_safe_segment(config))
}

fn migration_item(
    plugin: &str,
    source_item_id: &str,
    wrapper: &Path,
    scanned_item: Option<&SourceItem>,
) -> SourceItem {
    let mut notes = vec![ImportNote::info(
        "Replaces this importer-owned wrapper with a managed MCP server",
    )];
    if let Some(scanned_item) = scanned_item {
        notes.extend(scanned_item.notes.clone());
    }
    let server = match scanned_item {
        None => Err(MIGRATION_SOURCE_GONE.to_owned()),
        Some(item) if item.unavailable.is_some() => {
            Err(item.unavailable.clone().unwrap_or_default())
        }
        Some(item) => match &item.intent {
            Intent::McpServer(scanned) => {
                let oauth = matches!(&scanned.auth, McpAuth::OAuth { .. });
                let path = wrapper.join("plugin").join(".mcp.json");
                if is_real_directory(&wrapper.join("plugin")) {
                    match read_json_file(&path)
                        .ok_or(MIGRATION_WRAPPER_UNAVAILABLE)
                        .and_then(|value| parse_wrapper_mcp(&value, oauth))
                    {
                        Err(reason) => Err(reason.to_owned()),
                        Ok(parsed) => {
                            let mut auth = scanned.auth.clone();
                            if let Some(secret) = parsed.bearer {
                                match &mut auth {
                                    McpAuth::OAuth { .. } => {}
                                    McpAuth::Bearer { secret: slot } => *slot = secret,
                                    McpAuth::None => auth = McpAuth::Bearer { secret },
                                }
                            }
                            notes.extend(parsed.notes);
                            Ok(McpIntent {
                                name: scanned.name.clone(),
                                description: scanned.description.clone(),
                                spec: parsed.spec,
                                auth,
                            })
                        }
                    }
                } else {
                    Err(MIGRATION_WRAPPER_UNAVAILABLE.to_owned())
                }
            }
            _ => Err(MIGRATION_SOURCE_GONE.to_owned()),
        },
    };
    let unavailable = server.as_ref().err().cloned();
    let mut facts = vec![
        ImportFact::new("Plugin", plugin),
        ImportFact::new("Source item", source_item_id),
    ];
    if let Ok(server) = &server {
        facts.push(ImportFact::new("Server", server.name.clone()));
        facts.push(ImportFact::new("Transport", server.spec.transport()));
        facts.push(ImportFact::new("Target", describe(&server.spec)));
    }
    SourceItem {
        id: ImportItemId::new(format!("mcp_migration:{plugin}")),
        kind: ImportItemKind::McpMigration,
        name: plugin.to_owned(),
        group: None,
        facts,
        notes,
        selected: false,
        unavailable,
        intent: Intent::McpMigration {
            plugin: plugin.to_owned(),
            server,
        },
    }
}

struct ParsedWrapper {
    spec: McpSpec,
    bearer: Option<SecretSlot>,
    notes: Vec<ImportNote>,
}

fn parse_wrapper_mcp(value: &Value, oauth_from_scan: bool) -> Result<ParsedWrapper, &'static str> {
    let servers = value
        .get("mcpServers")
        .and_then(Value::as_object)
        .filter(|servers| servers.len() == 1)
        .ok_or(MIGRATION_WRAPPER_UNAVAILABLE)?;
    let (_, entry) = servers.iter().next().ok_or(MIGRATION_WRAPPER_UNAVAILABLE)?;
    let object = entry.as_object().ok_or(MIGRATION_WRAPPER_UNAVAILABLE)?;
    match object.get("type").and_then(Value::as_str) {
        Some("http") => parse_wrapper_http(object, oauth_from_scan),
        None | Some("stdio") => parse_wrapper_stdio(object),
        Some(_) => Err(MIGRATION_WRAPPER_UNAVAILABLE),
    }
}

fn parse_wrapper_stdio(
    object: &serde_json::Map<String, Value>,
) -> Result<ParsedWrapper, &'static str> {
    let command = object
        .get("command")
        .and_then(Value::as_str)
        .filter(|command| !command.trim().is_empty())
        .ok_or(MIGRATION_WRAPPER_UNAVAILABLE)?;
    if contains_placeholder(command) || looks_like_credential(command) {
        return Err(MIGRATION_ARGUMENT_UNAVAILABLE);
    }
    let raw_args = match object.get("args") {
        None => Vec::new(),
        Some(Value::Array(args)) => args
            .iter()
            .map(|arg| {
                arg.as_str()
                    .map(str::to_owned)
                    .ok_or(MIGRATION_WRAPPER_UNAVAILABLE)
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err(MIGRATION_WRAPPER_UNAVAILABLE),
    };
    if raw_args.iter().any(|arg| contains_placeholder(arg)) {
        return Err(MIGRATION_ARGUMENT_UNAVAILABLE);
    }
    let mut build = Build::default();
    let arg_refs: Vec<&String> = raw_args.iter().collect();
    let args = sanitize_args(&arg_refs, "FLEET_MCP_MIGRATION", &mut build);
    if build.credential_in_args {
        return Err(MIGRATION_ARGUMENT_UNAVAILABLE);
    }
    let mut env = BTreeMap::new();
    if let Some(raw_env) = object.get("env") {
        let values = raw_env.as_object().ok_or(MIGRATION_WRAPPER_UNAVAILABLE)?;
        for (key, raw_value) in values {
            if !valid_env_key(key) {
                return Err(MIGRATION_WRAPPER_UNAVAILABLE);
            }
            let value = raw_value.as_str().ok_or(MIGRATION_UNSUPPORTED_VALUE)?;
            env.insert(
                key.clone(),
                secret_ref(value).ok_or(MIGRATION_UNSUPPORTED_VALUE)?,
            );
        }
    }
    Ok(ParsedWrapper {
        spec: McpSpec::Stdio {
            command: command.to_owned(),
            args,
            env,
        },
        bearer: None,
        notes: build.notes,
    })
}

fn parse_wrapper_http(
    object: &serde_json::Map<String, Value>,
    oauth_from_scan: bool,
) -> Result<ParsedWrapper, &'static str> {
    let url = object
        .get("url")
        .and_then(Value::as_str)
        .ok_or(MIGRATION_WRAPPER_UNAVAILABLE)?;
    if contains_placeholder(url) {
        return Err(MIGRATION_EMBEDDED_PLACEHOLDER);
    }
    let mut build = Build::default();
    let url = clean_url(url, &mut build).ok_or(MIGRATION_WRAPPER_UNAVAILABLE)?;
    let mut headers = BTreeMap::new();
    let mut names = HashSet::new();
    let mut bearer = None;
    if let Some(raw_headers) = object.get("headers") {
        let values = raw_headers
            .as_object()
            .ok_or(MIGRATION_WRAPPER_UNAVAILABLE)?;
        for (name, raw_value) in values {
            if !valid_header_name(name) || !names.insert(name.to_ascii_lowercase()) {
                return Err(MIGRATION_WRAPPER_UNAVAILABLE);
            }
            let value = raw_value.as_str().ok_or(MIGRATION_UNSUPPORTED_VALUE)?;
            if name.eq_ignore_ascii_case("authorization")
                && let Some((scheme, token)) = value.split_once(' ')
                && scheme.eq_ignore_ascii_case("bearer")
            {
                let reference = secret_ref(token.trim()).ok_or_else(|| {
                    if contains_placeholder(value) {
                        MIGRATION_EMBEDDED_PLACEHOLDER
                    } else {
                        MIGRATION_UNSUPPORTED_VALUE
                    }
                })?;
                if !oauth_from_scan {
                    bearer = Some(reference);
                }
                continue;
            }
            let reference = secret_ref(value).ok_or_else(|| {
                if contains_placeholder(value) {
                    MIGRATION_EMBEDDED_PLACEHOLDER
                } else {
                    MIGRATION_UNSUPPORTED_VALUE
                }
            })?;
            headers.insert(name.clone(), reference);
        }
    }
    Ok(ParsedWrapper {
        spec: McpSpec::Http { url, headers },
        bearer,
        notes: build.notes,
    })
}

fn contains_placeholder(value: &str) -> bool {
    value.contains("${")
}

fn secret_ref(value: &str) -> Option<SecretSlot> {
    let name = value.strip_prefix("${")?.strip_suffix('}')?;
    let suffix = name.strip_prefix("FLEET_MCP_")?;
    (!suffix.is_empty() && valid_env_key(name))
        .then(|| SecretSlot::Ref(SecretRef(format!("env:{name}").into())))
}

#[cfg(test)]
#[path = "mcp_tests.rs"]
mod tests;
