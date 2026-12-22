use std::fs;
use std::path::{Path, PathBuf};

use fleet_core::endpoint::SecretRef;
use fleet_core::import::{ImportCounts, ImportInstall, ImportSourceKind, ImportState};
use fleet_core::mcp_servers::{CallbackHost, McpAuth, McpCallback, SecretSlot};
use serde_json::{Value, json};
use tempfile::TempDir;

use super::*;

fn test_item(definition: Value, config: Value) -> SourceItem {
    let definition: McpDefinition = serde_json::from_value(definition).unwrap();
    let config: McpConfig = serde_json::from_value(config).unwrap();
    config_item(&definition, &config, false, None)
}

fn test_scan(items: Vec<SourceItem>) -> crate::source::SourceScan {
    crate::source::SourceScan {
        install: ImportInstall {
            source: ImportSourceKind::Canopy,
            root: PathBuf::from("/fixture/canopy"),
            label: "Canopy fixture".to_owned(),
            counts: ImportCounts::default(),
            notes: Vec::new(),
        },
        items,
        notes: Vec::new(),
    }
}

fn fixture_bytes(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = fs::read_dir(root.join("mcp-servers"))
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let bytes = fs::read(&path).unwrap();
            (path, bytes)
        })
        .collect::<Vec<_>>();
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

fn fixture_root() -> (TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("canopy");
    let mcp_dir = root.join("mcp-servers");
    fs::create_dir_all(&mcp_dir).unwrap();

    let definitions = [
        (
            "stdio",
            json!({
                "id": "stdio", "name": "Files", "description": "Local file server",
                "type": "command", "command": "npx", "args": ["-y", "files"],
            }),
            json!({"id":"default", "name":"default", "envVars":{"API_KEY":"fixture-only-env-secret"}}),
        ),
        (
            "bearer",
            json!({
                "id": "bearer", "name": "Remote", "type": "http",
                "url": "https://mcp.example.test/v1",
                "headers": {
                    "Authorization": "Bearer fixture-only-bearer-secret",
                    "X-API-Key": "fixture-only-header-secret"
                }
            }),
            json!({"id":"default", "name":"default"}),
        ),
        (
            "oauth",
            json!({
                "id": "oauth", "name": "OAuth Server", "type": "http",
                "url": "https://oauth.example.test/mcp",
                "oauth": {
                    "clientId": "public-client-id", "clientSecret": "fixture-only-client-secret",
                    "scopes": ["tools.read", "tools.write"],
                    "vendorRegisteredRedirect": true, "callbackPort": 3118,
                    "authorizationUrl": "https://auth.example.test/authorize",
                    "tokenUrl": "https://auth.example.test/token"
                }
            }),
            json!({"id":"default", "name":"default", "extraHeaders":{"X-Trace":"fixture-only-oauth-header"}}),
        ),
        (
            "arg-secret",
            json!({
                "id": "arg-secret", "name": "Unsafe Args", "type": "command",
                "command": "npx", "args": ["--password", "fixture-only-argument-secret"]
            }),
            json!({"id":"default", "name":"default"}),
        ),
        (
            "arg-url",
            json!({
                "id": "arg-url", "name": "Unsafe URL Args", "type": "command",
                "command": "npx", "args": ["https://example.test/mcp?token=fixture-only-query-secret"]
            }),
            json!({"id":"default", "name":"default"}),
        ),
    ];
    let index = json!({
        "version": 1,
        "servers": definitions.iter().map(|(id, _, _)| json!({"id":id})).collect::<Vec<_>>(),
    });
    fs::write(
        mcp_dir.join("index.json"),
        serde_json::to_vec_pretty(&index).unwrap(),
    )
    .unwrap();
    for (id, definition, config) in definitions {
        let file = json!({
            "version": 1,
            "server": {"definition": definition, "configs": [config]},
        });
        fs::write(
            mcp_dir.join(format!("server-{id}.json")),
            serde_json::to_vec_pretty(&file).unwrap(),
        )
        .unwrap();
    }
    (temp, root)
}

fn stage_wrapper(staging: &Path, plugin: &str, source_item_id: &str, mcp: &Value) -> PathBuf {
    let wrapper = staging.join(plugin);
    let tree = wrapper.join("plugin");
    fs::create_dir_all(&tree).unwrap();
    fs::write(
        wrapper.join("import.json"),
        serde_json::to_vec_pretty(&json!({
            "version": 1, "source": "canopy", "items": [source_item_id]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        tree.join(".mcp.json"),
        serde_json::to_vec_pretty(mcp).unwrap(),
    )
    .unwrap();
    wrapper
}

fn migration_server(item: &SourceItem) -> Result<&McpIntent, &String> {
    match &item.intent {
        Intent::McpMigration { server, .. } => server.as_ref(),
        _ => panic!("expected migration intent"),
    }
}

#[test]
fn canopy_fixture_scans_managed_slots_auth_metadata_and_redacted_arguments() {
    let (_temp, root) = fixture_root();
    let before = fixture_bytes(&root);
    let scan = crate::source::ImportSource::scan(&super::super::CanopySource, &root).unwrap();
    let after = fixture_bytes(&root);
    assert_eq!(
        before, after,
        "scanning leaves the fixture byte-for-byte unchanged"
    );

    let item = |id: &str| {
        scan.items
            .iter()
            .find(|item| item.id.as_str() == id)
            .unwrap_or_else(|| panic!("missing fixture item {id}"))
    };
    let stdio = item("mcp:stdio/default");
    let Intent::McpServer(stdio_intent) = &stdio.intent else {
        panic!("expected managed MCP intent")
    };
    assert_eq!(stdio_intent.name, "files");
    assert_eq!(stdio_intent.description, "Local file server");
    assert_eq!(stdio_intent.auth, McpAuth::None);
    let McpSpec::Stdio { env, .. } = &stdio_intent.spec else {
        panic!("expected stdio transport")
    };
    assert_eq!(env["API_KEY"], SecretSlot::Unset);

    let bearer = item("mcp:bearer/default");
    let Intent::McpServer(bearer_intent) = &bearer.intent else {
        panic!("expected managed MCP intent")
    };
    assert_eq!(
        bearer_intent.auth,
        McpAuth::Bearer {
            secret: SecretSlot::Unset
        }
    );
    let McpSpec::Http { headers, .. } = &bearer_intent.spec else {
        panic!("expected HTTP transport")
    };
    assert_eq!(headers["X-API-Key"], SecretSlot::Unset);
    assert!(!headers.contains_key("Authorization"));

    let oauth = item("mcp:oauth/default");
    let Intent::McpServer(oauth_intent) = &oauth.intent else {
        panic!("expected managed MCP intent")
    };
    assert_eq!(
        oauth_intent.auth,
        McpAuth::OAuth {
            scopes: vec!["tools.read".to_owned(), "tools.write".to_owned()],
            client_id: Some("public-client-id".to_owned()),
            client_secret: SecretSlot::Unset,
            callback: Some(McpCallback {
                host: CallbackHost::Localhost,
                port: 3118,
                path: "/callback".to_owned(),
            }),
        }
    );
    let McpSpec::Http { headers, .. } = &oauth_intent.spec else {
        panic!("expected HTTP transport")
    };
    assert_eq!(headers["X-Trace"], SecretSlot::Unset);
    assert!(oauth.notes.iter().any(|note| {
        note.text
            .contains("authorization and token endpoint overrides are not carried")
    }));

    for id in ["mcp:arg-secret/default", "mcp:arg-url/default"] {
        let unsafe_item = item(id);
        assert_eq!(
            unsafe_item.unavailable.as_deref(),
            Some(
                "passes a credential on the command line; add it in fleet with the secret as an env value"
            )
        );
    }
    for item in [
        &stdio,
        &bearer,
        &oauth,
        &item("mcp:arg-secret/default"),
        &item("mcp:arg-url/default"),
    ] {
        let plan = item.to_item(ImportState::New, None, None, 0);
        let visible = format!("{item:?}{plan:?}");
        for secret in [
            "fixture-only-env-secret",
            "fixture-only-bearer-secret",
            "fixture-only-header-secret",
            "fixture-only-client-secret",
            "fixture-only-oauth-header",
            "fixture-only-argument-secret",
            "fixture-only-query-secret",
        ] {
            assert!(!visible.contains(secret), "{secret} leaked: {visible}");
        }
    }
    assert!(oauth.notes.iter().any(|note| note.text.contains("X-Trace")));
    assert!(
        !stdio
            .notes
            .iter()
            .any(|note| note.text.contains("FLEET_MCP_"))
    );
    assert!(stdio.notes.iter().any(|note| note.text.contains("API_KEY")));
}

#[test]
fn oauth_callback_port_requires_vendor_registered_redirect() {
    let item = test_item(
        json!({
            "id":"oauth", "name":"OAuth", "type":"http", "url":"https://oauth.example.test",
            "oauth":{"clientId":"public-id", "callbackPort":3118, "scopes":["read"]}
        }),
        json!({"id":"default", "name":"default"}),
    );
    let Intent::McpServer(intent) = item.intent else {
        panic!("expected MCP intent")
    };
    assert_eq!(
        intent.auth,
        McpAuth::OAuth {
            scopes: vec!["read".to_owned()],
            client_id: Some("public-id".to_owned()),
            client_secret: SecretSlot::Unset,
            callback: None,
        }
    );
}

#[test]
fn blank_oauth_identity_uses_discovery_and_drops_empty_scopes() {
    let item = test_item(
        json!({
            "id":"oauth", "name":"OAuth", "type":"http", "url":"https://oauth.example.test",
            "oauth":{"clientId":"  ", "scopes":["", "tools.read"]}
        }),
        json!({"id":"default", "name":"default"}),
    );
    let Intent::McpServer(intent) = item.intent else {
        panic!("expected MCP intent")
    };
    assert_eq!(
        intent.auth,
        McpAuth::OAuth {
            scopes: vec!["tools.read".to_owned()],
            client_id: None,
            client_secret: SecretSlot::Unset,
            callback: None,
        }
    );
}

#[test]
fn credential_arguments_are_redacted_and_unavailable() {
    let item = test_item(
        json!({
            "id":"s", "name":"db", "type":"command", "command":"db-mcp",
            "args":["--password", "fixture-only-password", "--port", "5432"]
        }),
        json!({"id":"default", "name":"default"}),
    );
    assert_eq!(
        item.unavailable.as_deref(),
        Some(
            "passes a credential on the command line; add it in fleet with the secret as an env value"
        )
    );
    let Intent::McpServer(intent) = &item.intent else {
        panic!("expected MCP intent")
    };
    let McpSpec::Stdio { args, .. } = &intent.spec else {
        panic!("expected stdio transport")
    };
    assert_eq!(args[1], "${FLEET_MCP_DB_ARG2}");
    assert!(!format!("{item:?}").contains("fixture-only-password"));
}

#[test]
fn stdio_argument_headers_shell_values_and_urls_are_redacted() {
    let item = test_item(
        json!({
            "id":"s", "name":"db", "type":"command", "command":"db-mcp",
            "args":[
                "--header", "Authorization: Bearer fixture-only-header-value",
                "-c", "API_KEY=fixture-only-shell-value node server.js",
                "https://example.test/mcp?token=fixture-only-query-value"
            ]
        }),
        json!({"id":"default", "name":"default"}),
    );
    assert!(item.unavailable.is_some());
    let Intent::McpServer(intent) = &item.intent else {
        panic!("expected MCP intent")
    };
    let McpSpec::Stdio { args, .. } = &intent.spec else {
        panic!("expected stdio transport")
    };
    assert_eq!(
        args,
        &[
            "--header",
            "Authorization: Bearer ${FLEET_MCP_DB_ARG2}",
            "-c",
            "API_KEY=${FLEET_MCP_DB_ARG4_1} node server.js",
            "https://example.test/mcp",
        ]
    );
    let visible = format!("{item:?}");
    for value in [
        "fixture-only-header-value",
        "fixture-only-shell-value",
        "fixture-only-query-value",
    ] {
        assert!(!visible.contains(value), "{value} leaked: {visible}");
    }
}

#[test]
fn oauth_authorization_header_is_not_duplicated_as_a_static_slot() {
    let item = test_item(
        json!({
            "id":"oauth", "name":"OAuth", "type":"http", "url":"https://oauth.example.test",
            "oauth":{"clientId":"public-id", "scopes":["read"]},
            "headers":{"Authorization":"Basic fixture-only-basic-value", "X-Key":"fixture-only-key"}
        }),
        json!({"id":"default", "name":"default"}),
    );
    let Intent::McpServer(intent) = &item.intent else {
        panic!("expected MCP intent")
    };
    assert!(matches!(intent.auth, McpAuth::OAuth { .. }));
    let McpSpec::Http { headers, .. } = &intent.spec else {
        panic!("expected HTTP transport")
    };
    assert_eq!(headers.len(), 1);
    assert_eq!(headers["X-Key"], SecretSlot::Unset);
    assert!(item.notes.iter().any(|note| {
        note.text
            .contains("Authorization header is omitted because OAuth owns authorization")
    }));
    assert!(!format!("{item:?}").contains("fixture-only-basic-value"));
}

#[test]
fn migration_reader_converts_whole_placeholder_slots_and_records_provenance() {
    let stdio = test_item(
        json!({"id":"s", "name":"Files", "type":"command", "command":"npx", "args":["files"]}),
        json!({"id":"default", "name":"default", "envVars":{"API_KEY":"fixture-only-source-value"}}),
    );
    let bearer = test_item(
        json!({"id":"h", "name":"Remote", "type":"http", "url":"https://mcp.example.test"}),
        json!({"id":"default", "name":"default", "authToken":"fixture-only-token"}),
    );
    let scan = test_scan(vec![stdio.clone(), bearer.clone()]);
    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports/canopy");
    stage_wrapper(
        &staging,
        "canopy-mcp-files",
        stdio.id.as_str(),
        &json!({"mcpServers":{"files":{
            "command":"npx", "args":["files"],
            "env":{"API_KEY":"${FLEET_MCP_FILES_API_KEY}"}
        }}}),
    );
    stage_wrapper(
        &staging,
        "canopy-mcp-remote",
        bearer.id.as_str(),
        &json!({"mcpServers":{"remote":{
            "type":"http", "url":"https://mcp.example.test",
            "headers":{
                "Authorization":"Bearer ${FLEET_MCP_REMOTE_TOKEN}",
                "X-API-Key":"${FLEET_MCP_REMOTE_X_API_KEY}"
            }
        }}}),
    );

    let migrations = super::super::mcp_migrations(&scan, &staging);
    assert_eq!(migrations.len(), 2);
    let files = migrations
        .iter()
        .find(|item| item.name == "canopy-mcp-files")
        .unwrap();
    assert_eq!(files.id.as_str(), "mcp_migration:canopy-mcp-files");
    assert!(!files.selected);
    assert_eq!(
        files
            .facts
            .iter()
            .find(|fact| fact.label == "Source item")
            .unwrap()
            .value,
        "mcp:s/default"
    );
    assert!(files.facts.iter().any(|fact| fact.label == "Target"));
    let files_server = migration_server(files).unwrap();
    let McpSpec::Stdio { env, .. } = &files_server.spec else {
        panic!("expected stdio transport")
    };
    assert_eq!(
        env["API_KEY"],
        SecretSlot::Ref(SecretRef("env:FLEET_MCP_FILES_API_KEY".into()))
    );

    let remote = migrations
        .iter()
        .find(|item| item.name == "canopy-mcp-remote")
        .unwrap();
    let remote_server = migration_server(remote).unwrap();
    assert_eq!(
        remote_server.auth,
        McpAuth::Bearer {
            secret: SecretSlot::Ref(SecretRef("env:FLEET_MCP_REMOTE_TOKEN".into()))
        }
    );
    let McpSpec::Http { headers, .. } = &remote_server.spec else {
        panic!("expected HTTP transport")
    };
    assert!(!headers.contains_key("Authorization"));
    assert_eq!(
        headers["X-API-Key"],
        SecretSlot::Ref(SecretRef("env:FLEET_MCP_REMOTE_X_API_KEY".into()))
    );
    assert!(!format!("{migrations:?}").contains("fixture-only-token"));
}

#[test]
fn migration_oauth_uses_scanned_settings_and_omits_wrapper_authorization() {
    let oauth = test_item(
        json!({
            "id":"oauth", "name":"OAuth", "type":"http", "url":"https://oauth.example.test",
            "oauth":{"clientId":"public-id", "scopes":["tools.read"], "vendorRegisteredRedirect":true, "callbackPort":3118}
        }),
        json!({"id":"default", "name":"default"}),
    );
    let scan = test_scan(vec![oauth.clone()]);
    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports/canopy");
    stage_wrapper(
        &staging,
        "canopy-mcp-oauth",
        oauth.id.as_str(),
        &json!({"mcpServers":{"oauth":{
            "type":"http", "url":"https://oauth.example.test/mcp",
            "headers":{
                "Authorization":"Bearer ${FLEET_MCP_OAUTH_TOKEN}",
                "X-API-Key":"${FLEET_MCP_OAUTH_X_API_KEY}"
            }
        }}}),
    );
    let migrations = super::super::mcp_migrations(&scan, &staging);
    let item = &migrations[0];
    let server = migration_server(item).unwrap();
    assert_eq!(
        server.auth,
        McpAuth::OAuth {
            scopes: vec!["tools.read".to_owned()],
            client_id: Some("public-id".to_owned()),
            client_secret: SecretSlot::Unset,
            callback: Some(McpCallback {
                host: CallbackHost::Localhost,
                port: 3118,
                path: "/callback".to_owned(),
            }),
        }
    );
    let McpSpec::Http { headers, .. } = &server.spec else {
        panic!("expected HTTP transport")
    };
    assert!(!headers.contains_key("Authorization"));
    assert_eq!(
        headers["X-API-Key"],
        SecretSlot::Ref(SecretRef("env:FLEET_MCP_OAUTH_X_API_KEY".into()))
    );
}

#[test]
fn migration_is_unavailable_when_canopy_config_is_gone_or_values_are_embedded() {
    let scanned = test_item(
        json!({"id":"s", "name":"Remote", "type":"http", "url":"https://mcp.example.test"}),
        json!({"id":"default", "name":"default"}),
    );
    let absent_scan = test_scan(Vec::new());
    let temp = tempfile::tempdir().unwrap();
    let absent_staging = temp.path().join("imports/canopy");
    stage_wrapper(
        &absent_staging,
        "canopy-mcp-gone",
        scanned.id.as_str(),
        &json!({"mcpServers":{"remote":{"type":"http", "url":"https://mcp.example.test"}}}),
    );
    let absent = super::super::mcp_migrations(&absent_scan, &absent_staging);
    assert_eq!(
        migration_server(&absent[0]).unwrap_err(),
        MIGRATION_SOURCE_GONE
    );

    let scan = test_scan(vec![scanned.clone()]);
    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports/canopy");
    stage_wrapper(
        &staging,
        "canopy-mcp-basic",
        scanned.id.as_str(),
        &json!({"mcpServers":{"remote":{
            "type":"http", "url":"https://mcp.example.test",
            "headers":{"Authorization":"Basic ${FLEET_MCP_REMOTE_AUTH}"}
        }}}),
    );
    let basic = super::super::mcp_migrations(&scan, &staging);
    assert_eq!(
        migration_server(&basic[0]).unwrap_err(),
        MIGRATION_EMBEDDED_PLACEHOLDER
    );

    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports/canopy");
    stage_wrapper(
        &staging,
        "canopy-mcp-argument",
        scanned.id.as_str(),
        &json!({"mcpServers":{"remote":{
            "command":"npx", "args":["--token", "${FLEET_MCP_TOKEN}"]
        }}}),
    );
    let argument = super::super::mcp_migrations(&scan, &staging);
    assert_eq!(
        migration_server(&argument[0]).unwrap_err(),
        MIGRATION_ARGUMENT_UNAVAILABLE
    );
}

#[test]
fn migration_rejects_raw_header_and_environment_values() {
    let http = test_item(
        json!({"id":"h", "name":"Remote", "type":"http", "url":"https://mcp.example.test"}),
        json!({"id":"default", "name":"default"}),
    );
    let stdio = test_item(
        json!({"id":"s", "name":"Files", "type":"command", "command":"npx"}),
        json!({"id":"default", "name":"default"}),
    );
    let scan = test_scan(vec![http.clone(), stdio.clone()]);
    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports/canopy");
    stage_wrapper(
        &staging,
        "canopy-mcp-raw-header",
        http.id.as_str(),
        &json!({"mcpServers":{"remote":{
            "type":"http", "url":"https://mcp.example.test",
            "headers":{"X-Key":"fixture-only-raw-header-value"}
        }}}),
    );
    stage_wrapper(
        &staging,
        "canopy-mcp-raw-env",
        stdio.id.as_str(),
        &json!({"mcpServers":{"files":{
            "command":"npx", "env":{"API_KEY":"fixture-only-raw-env-value"}
        }}}),
    );
    let migrations = super::super::mcp_migrations(&scan, &staging);
    assert_eq!(migrations.len(), 2);
    for item in &migrations {
        assert_eq!(
            migration_server(item).unwrap_err(),
            MIGRATION_UNSUPPORTED_VALUE
        );
    }
    let visible = format!("{migrations:?}");
    assert!(!visible.contains("fixture-only-raw-header-value"));
    assert!(!visible.contains("fixture-only-raw-env-value"));
}

#[test]
fn migration_ledger_must_prove_canopy_ownership_and_source_item() {
    let scanned = test_item(
        json!({"id":"s", "name":"Files", "type":"command", "command":"npx"}),
        json!({"id":"default", "name":"default"}),
    );
    let scan = test_scan(vec![scanned.clone()]);
    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports/canopy");
    let wrapper = stage_wrapper(
        &staging,
        "canopy-mcp-invalid",
        scanned.id.as_str(),
        &json!({"mcpServers":{"files":{"command":"npx"}}}),
    );
    fs::write(
        wrapper.join("import.json"),
        json!({"version":2,"source":"canopy","items":[scanned.id.as_str()]}).to_string(),
    )
    .unwrap();
    stage_wrapper(
        &staging,
        "canopy-mcp-not-canopy",
        scanned.id.as_str(),
        &json!({"mcpServers":{"files":{"command":"npx"}}}),
    );
    fs::write(
        staging.join("canopy-mcp-not-canopy/import.json"),
        json!({"version":1,"source":"other","items":[scanned.id.as_str()]}).to_string(),
    )
    .unwrap();
    stage_wrapper(
        &staging,
        "canopy-mcp-not-mcp",
        "skill:custom:app",
        &json!({"mcpServers":{"files":{"command":"npx"}}}),
    );
    let migrations = super::super::mcp_migrations(&scan, &staging);
    assert!(migrations.is_empty());
}

#[cfg(unix)]
#[test]
fn migration_reader_refuses_symlinked_wrapper_config() {
    use std::os::unix::fs::symlink;

    let scanned = test_item(
        json!({"id":"s", "name":"Files", "type":"command", "command":"npx"}),
        json!({"id":"default", "name":"default"}),
    );
    let scan = test_scan(vec![scanned.clone()]);
    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports/canopy");
    let wrapper = stage_wrapper(
        &staging,
        "canopy-mcp-symlink",
        scanned.id.as_str(),
        &json!({"mcpServers":{"files":{"command":"npx"}}}),
    );
    let tree = wrapper.join("plugin");
    let outside = temp.path().join("outside.json");
    fs::write(&outside, r#"{"mcpServers":{"files":{"command":"npx"}}}"#).unwrap();
    fs::remove_file(tree.join(".mcp.json")).unwrap();
    symlink(outside, tree.join(".mcp.json")).unwrap();

    let migrations = super::super::mcp_migrations(&scan, &staging);
    assert_eq!(migrations.len(), 1);
    assert_eq!(
        migration_server(&migrations[0]).unwrap_err(),
        MIGRATION_WRAPPER_UNAVAILABLE
    );
}

#[cfg(unix)]
#[test]
fn migration_reader_refuses_symlinked_staging_root() {
    use std::os::unix::fs::symlink;

    let scanned = test_item(
        json!({"id":"s", "name":"Files", "type":"command", "command":"npx"}),
        json!({"id":"default", "name":"default"}),
    );
    let scan = test_scan(vec![scanned.clone()]);
    let temp = tempfile::tempdir().unwrap();
    let outside = temp.path().join("outside-staging");
    stage_wrapper(
        &outside,
        "canopy-mcp-symlink-root",
        scanned.id.as_str(),
        &json!({"mcpServers":{"files":{"command":"npx"}}}),
    );
    let imports = temp.path().join("imports");
    fs::create_dir_all(&imports).unwrap();
    let staging = imports.join("canopy");
    symlink(outside, &staging).unwrap();

    let migrations = super::super::mcp_migrations(&scan, &staging);
    assert!(migrations.is_empty());
}

#[test]
fn managed_name_deduplication_includes_reserved_namespace_rewrites() {
    let files: Vec<McpServerFile> = [
        "fleet", "canopy-fleet", "plugin-search", "canopy-plugin-search",
    ].into_iter().enumerate().map(|(index, name)| {
        serde_json::from_value(json!({"server": {
            "definition": {"id": format!("server-{index}"), "name": name, "type": "command", "command": "mcp"},
            "configs": [{"id": "default"}]
        }})).unwrap()
    }).collect();
    let colliding = colliding_configs(&files);
    let names: Vec<String> = files
        .iter()
        .flat_map(|file| server_items(file, &colliding))
        .map(|item| match item.intent {
            Intent::McpServer(server) => server.name,
            _ => panic!("expected a managed server"),
        })
        .collect();
    let distinct: HashSet<&String> = names.iter().collect();
    assert_eq!(
        distinct.len(),
        4,
        "reserved namespace rewrites must retain distinct server identities: {names:?}"
    );
    for name in names {
        assert!(fleet_core::mcp_servers::McpServerName::new(name).is_ok());
    }
}

#[cfg(unix)]
#[test]
fn unix_symlinked_mcp_servers_dir_is_scanned() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let real_mcp = temp.path().join("real-mcp-servers");
    fs::create_dir_all(&real_mcp).unwrap();
    fs::write(
        real_mcp.join("index.json"),
        serde_json::to_vec(&json!({"version": 1, "servers": [{"id": "s1"}]})).unwrap(),
    )
    .unwrap();
    fs::write(
        real_mcp.join("server-s1.json"),
        serde_json::to_vec(&json!({
            "version": 1,
            "server": {
                "definition": {
                    "id": "s1",
                    "name": "Linked",
                    "type": "command",
                    "command": "npx",
                    "args": ["-y", "linked"]
                },
                "configs": [{"id": "default", "name": "default"}]
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let root = temp.path().join("canopy");
    fs::create_dir_all(&root).unwrap();
    symlink(&real_mcp, root.join("mcp-servers")).unwrap();

    let mut notes = Notes::default();
    let items = scan(&root, &mut notes);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].name, "Linked");
}

#[cfg(windows)]
#[test]
fn windows_migrations_accepts_relative_staging_path() {
    let stdio = test_item(
        json!({"id":"s", "name":"Files", "type":"command", "command":"npx", "args":["files"]}),
        json!({"id":"default", "name":"default"}),
    );
    let scan = test_scan(vec![stdio.clone()]);
    let cwd = std::env::current_dir().unwrap();
    let temp = tempfile::tempdir_in(&cwd).unwrap();
    let staging = temp.path().join("imports").join("canopy");
    stage_wrapper(
        &staging,
        "canopy-mcp-files",
        stdio.id.as_str(),
        &json!({"mcpServers":{"files":{"command":"npx", "args":["files"]}}}),
    );

    let rel = staging.strip_prefix(&cwd).unwrap();
    assert!(
        !rel.is_absolute(),
        "expected relative path: {}",
        rel.display()
    );

    let found = migrations(&scan, rel);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id.as_str(), "mcp_migration:canopy-mcp-files");
}

#[cfg(windows)]
#[test]
fn windows_staging_refusal_classifies_ancestor_junction_and_unc_without_reopen() {
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    let make_junction = |link: &Path, target: &Path| {
        let status = Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:FLEET_TEST_LINK -Target $env:FLEET_TEST_TARGET | Out-Null",
            ])
            .env("FLEET_TEST_LINK", link)
            .env("FLEET_TEST_TARGET", target)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000)
            .status()
            .unwrap();
        assert!(
            status.success(),
            "New-Item -ItemType Junction failed: {status}"
        );
    };

    let stdio = test_item(
        json!({"id":"s", "name":"Files", "type":"command", "command":"npx"}),
        json!({"id":"default", "name":"default"}),
    );
    let scan = test_scan(vec![stdio]);
    let temp = tempfile::tempdir().unwrap();

    // Ancestor junction whose target contains a real non-link `canopy` child:
    // classification must still report a symbolic link solely from the walk error.
    let target_parent = temp.path().join("target-parent");
    fs::create_dir_all(target_parent.join("canopy")).unwrap();
    let anc_junc = temp.path().join("anc-junc");
    make_junction(&anc_junc, &target_parent);
    let through_anc = anc_junc.join("canopy");

    let (items, notes) = super::super::mcp_migrations_with_notes(&scan, &through_anc);
    assert!(items.is_empty());
    assert!(
        notes.iter().any(|n| {
            n.text == "mcp-migrations: is a symbolic link, which fleet does not follow; skipped"
        }),
        "{notes:?}"
    );

    // UNC staging path is refused before open and classified without touching the network.
    let (unc_items, unc_notes) =
        super::super::mcp_migrations_with_notes(&scan, Path::new(r"\\192.0.2.1\share\canopy"));
    assert!(unc_items.is_empty());
    let expected_unc = format!(
        "mcp-migrations: could not be read ({}); skipped",
        std::io::ErrorKind::InvalidInput
    );
    assert!(
        unc_notes.iter().any(|n| n.text == expected_unc),
        "{unc_notes:?}"
    );
}

#[cfg(windows)]
#[test]
fn windows_unreadable_wrapper_ledger_emits_warning_while_missing_stays_silent() {
    use std::os::windows::fs::OpenOptionsExt as _;

    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports").join("canopy");
    let ledger_json = r#"{"version":1,"source":"canopy","items":["mcp:s/c"]}"#;
    let lock_ledger = |dir: &Path| {
        fs::create_dir_all(dir).unwrap();
        let ledger = dir.join("import.json");
        fs::write(&ledger, ledger_json).unwrap();
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&ledger)
            .unwrap()
    };

    let _hold = lock_ledger(&staging.join("canopy-mcp-locked"));
    fs::create_dir_all(staging.join("canopy-mcp-missing")).unwrap();
    let invalid_dir = staging.join("canopy-mcp-invalid");
    fs::create_dir_all(&invalid_dir).unwrap();
    fs::write(invalid_dir.join("import.json"), "{not json").unwrap();

    let (items, notes) = super::super::mcp_migrations_with_notes(&test_scan(Vec::new()), &staging);
    assert!(items.is_empty());
    let warnings: Vec<String> = notes.into_iter().map(|n| n.text).collect();
    assert!(
        warnings
            .iter()
            .any(|w| w.starts_with("mcp-migrations/canopy-mcp-locked: could not be read")),
        "{warnings:?}"
    );
    assert!(
        warnings
            .iter()
            .all(|w| !w.contains("canopy-mcp-missing") && !w.contains("canopy-mcp-invalid")),
        "{warnings:?}"
    );

    let capped_staging = temp.path().join("capped").join("canopy");
    let locks: Vec<_> = (0..40)
        .map(|i| lock_ledger(&capped_staging.join(format!("canopy-mcp-locked-{i:02}"))))
        .collect();
    let (capped_items, capped_notes) =
        super::super::mcp_migrations_with_notes(&test_scan(Vec::new()), &capped_staging);
    assert!(capped_items.is_empty());
    let capped: Vec<String> = capped_notes.into_iter().map(|n| n.text).collect();
    assert_eq!(capped.len(), 33, "{capped:?}");
    assert_eq!(
        capped.last().map(String::as_str),
        Some("mcp-migrations: ... and 8 more skipped wrapper(s)")
    );
    drop(locks);
}

#[test]
fn staging_path_classifier_reports_permission_errors_and_ignores_missing() {
    use StagingPathCheck as S;
    use std::io::ErrorKind as K;
    let s = Path::new("/home/fleet/imports/canopy");
    let p_imp = Path::new("/home/fleet/imports");
    assert_eq!(classify_staging_ancestors(s, |_| S::Ready), S::Ready);
    assert_eq!(
        classify_staging_ancestors(s, |p| if p == s { S::Missing } else { S::Ready }),
        S::Missing
    );
    assert_eq!(
        classify_staging_ancestors(s, |p| if p == s {
            S::Unreadable(K::PermissionDenied)
        } else {
            S::Ready
        }),
        S::Unreadable(K::PermissionDenied)
    );
    assert_eq!(
        classify_staging_ancestors(s, |p| if p == p_imp { S::Symlink } else { S::Missing }),
        S::Symlink
    );
}

#[test]
fn migration_ledger_accepts_cap_and_rejects_oversized() {
    let scanned = test_item(
        json!({"id":"s", "name":"Files", "type":"command", "command":"npx"}),
        json!({"id":"default", "name":"default"}),
    );
    let scan = test_scan(vec![scanned.clone()]);
    let temp = tempfile::tempdir().unwrap();
    let staging = temp.path().join("imports/canopy");
    let cap = usize::try_from(MAX_WRAPPER_LEDGER_BYTES).unwrap();

    let exact_wrapper = stage_wrapper(
        &staging,
        "canopy-mcp-exact",
        scanned.id.as_str(),
        &json!({"mcpServers":{"files":{"command":"npx"}}}),
    );
    let mut exact_bytes = serde_json::to_vec(&json!({
        "version": 1,
        "source": "canopy",
        "items": [scanned.id.as_str()],
    }))
    .unwrap();
    exact_bytes.resize(cap, b' ');
    fs::write(exact_wrapper.join("import.json"), &exact_bytes).unwrap();

    let over_wrapper = stage_wrapper(
        &staging,
        "canopy-mcp-over",
        scanned.id.as_str(),
        &json!({"mcpServers":{"files":{"command":"npx"}}}),
    );
    let mut over_bytes = exact_bytes;
    over_bytes.push(b' ');
    fs::write(over_wrapper.join("import.json"), &over_bytes).unwrap();

    let found = super::super::mcp_migrations(&scan, &staging);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id.as_str(), "mcp_migration:canopy-mcp-exact");
}
