//! Effective roots (6.3): every authoring layout ingests, projects to what a
//! harness reads, honours switched-off members, strips MCP, and is collected
//! by pins/GC like any other root.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use fleet_plugins::{
    FileMap, FileMapExt, Layout, McpTransport, Plugin, PluginRef, PluginStore, build_effective,
    declared_mcp_servers, parse_frontmatter,
};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn codeword(layout: &str) -> PathBuf {
    fixtures().join("codeword").join(layout)
}

fn store() -> (tempfile::TempDir, PluginStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = PluginStore::open(dir.path().join("plugins")).unwrap();
    (dir, store)
}

fn ingest(store: &PluginStore, dir: &Path) -> PluginRef {
    store.ingest_dir(dir).unwrap()
}

fn off(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|s| (*s).to_owned()).collect()
}

fn paths(files: &FileMap) -> Vec<String> {
    files.keys().map(|p| p.as_str().to_owned()).collect()
}

#[test]
fn each_authoring_layout_ingests_with_its_inventory() {
    let (_g, store) = store();
    for (dir, layout) in [
        ("claude", Layout::Claude),
        ("codex", Layout::Codex),
        ("source", Layout::Source),
    ] {
        let plugin = ingest(&store, &codeword(dir));
        assert!(
            plugin.layouts().contains(layout),
            "{dir}: {}",
            plugin.layouts()
        );
        let files = store.read_root(&plugin).unwrap();
        let parsed = Plugin::parse(&files, layout).unwrap();
        assert_eq!(parsed.manifest.name, "fleet-codeword", "{dir}");
        let skills: Vec<_> = parsed.skills.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(
            skills,
            ["codeword-alpha", "codeword-beta", "codeword-gamma"],
            "{dir}"
        );
        assert!(parsed.skills[0].description.contains("alpha"), "{dir}");
        let servers = declared_mcp_servers(&files, layout).unwrap();
        assert_eq!(
            servers.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            ["codeword-mcp"],
            "{dir}"
        );
        assert_eq!(
            parsed.commands.len(),
            usize::from(layout != Layout::Codex),
            "{dir}"
        );
    }
}

#[test]
fn the_agent_plugins_source_layout_ingests_and_projects_to_both_harnesses() {
    let (_g, store) = store();
    let source = ingest(&store, &fixtures().join("agent-plugins/plugins/ud-perf"));
    assert!(source.layouts().contains(Layout::Source));
    for target in [Layout::Claude, Layout::Codex] {
        let built = build_effective(&store, &source, target, &off(&[])).unwrap();
        assert!(built.plugin.layouts().contains(target), "{target}");
        let files = store.read_root(&built.plugin).unwrap();
        assert!(files.contains_key(target.marker_path()), "{target}");
        assert!(
            files.keys().any(|p| p.as_str().ends_with("/SKILL.md")),
            "{target}: {:?}",
            paths(&files)
        );
    }
}

#[test]
fn switched_off_skills_leave_every_target_layout() {
    let (_g, store) = store();
    for dir in ["claude", "codex", "source"] {
        let source = ingest(&store, &codeword(dir));
        for target in [Layout::Claude, Layout::Codex] {
            let all = build_effective(&store, &source, target, &off(&[])).unwrap();
            let some = build_effective(&store, &source, target, &off(&["codeword-beta"])).unwrap();
            assert_ne!(all.plugin.id(), some.plugin.id(), "{dir} -> {target}");
            assert_eq!(some.removed, ["codeword-beta"], "{dir} -> {target}");
            let files = store.read_root(&some.plugin).unwrap();
            assert!(
                files.contains_key("skills/codeword-alpha/SKILL.md"),
                "{dir} -> {target}: {:?}",
                paths(&files)
            );
            assert!(
                !files.keys().any(|p| p.as_str().contains("codeword-beta")),
                "{dir} -> {target}: {:?}",
                paths(&files)
            );
            // The same choice shares one root.
            let again = build_effective(&store, &source, target, &off(&["codeword-beta"])).unwrap();
            assert_eq!(some.plugin.id(), again.plugin.id());
        }
    }
}

#[test]
fn codex_sessions_discover_command_skills_until_switched_off() {
    let (_g, store) = store();
    for layout in ["source", "claude"] {
        let source = ingest(&store, &codeword(layout));
        let with = build_effective(&store, &source, Layout::Codex, &off(&[])).unwrap();
        let files = store.read_root(&with.plugin).unwrap();
        let skill = files.text("skills/codeword-cmd/SKILL.md").unwrap();
        let (meta, body) = parse_frontmatter(skill);
        assert_eq!(meta.str("name"), Some("codeword-cmd"));
        assert_eq!(meta.str("description"), Some("Prints the delta codeword."));
        assert!(body.contains("DELTA-5150"));
        assert!(!body.contains("only through explicit"));
        assert!(
            files
                .text("skills/codeword-cmd/agents/openai.yaml")
                .unwrap()
                .contains("allow_implicit_invocation: true")
        );
        let without =
            build_effective(&store, &source, Layout::Codex, &off(&["codeword-cmd"])).unwrap();
        let files = store.read_root(&without.plugin).unwrap();
        assert!(
            !files
                .keys()
                .any(|path| path.as_str().contains("codeword-cmd"))
        );
    }
}

#[test]
fn codex_commands_and_agents_cannot_overwrite_each_others_folders() {
    let (_guard, store) = store();
    for (marker, manifest) in [
        ("plugin.yaml", "name: demo\nversion: 1.0.0\n"),
        (".claude-plugin/plugin.json", r#"{"name":"demo"}"#),
    ] {
        let mut files = FileMap::new();
        for (path, text) in [
            (marker, manifest),
            (
                "skills/ship/SKILL.md",
                "---\nname: publish\ndescription: Publish\n---\nAuthored skill.\n",
            ),
            ("commands/ship.md", "Command body.\n"),
            ("agents/ship-2.md", "Agent body.\n"),
        ] {
            files.insert_text(path, text).unwrap();
        }
        let source = store.ingest_map(&files).unwrap();
        let built = build_effective(&store, &source, Layout::Codex, &off(&[])).unwrap();
        let projected = store.read_root(&built.plugin).unwrap();
        let parsed = Plugin::parse(&projected, Layout::Codex).unwrap();
        for (name, text) in [
            ("publish", "Authored skill."),
            ("ship", "Command body."),
            ("ship-2", "Agent body."),
        ] {
            let skill = parsed
                .skills
                .iter()
                .find(|skill| skill.name == name)
                .unwrap();
            let body = projected.text(&format!("{}/SKILL.md", skill.dir)).unwrap();
            assert!(body.contains(text), "{marker}: {name}");
        }
    }
}

#[test]
fn native_codex_commands_are_listed_without_widening_skill_allowlists() {
    let (_guard, store) = store();
    for (manifest, expected) in [
        (r#"{"name":"demo"}"#, vec!["open-pr"]),
        (
            r#"{"name":"demo","skills":["./tools/only"]}"#,
            vec!["only", "open-pr"],
        ),
    ] {
        let mut files = FileMap::new();
        files
            .insert_text(".codex-plugin/plugin.json", manifest)
            .unwrap();
        files
            .insert_text("commands/open-pr.md", "Open the pull request.\n")
            .unwrap();
        if expected.contains(&"only") {
            files
                .insert_text("tools/only/SKILL.md", "---\nname: only\n---\n")
                .unwrap();
            files
                .insert_text("skills/hidden/SKILL.md", "---\nname: hidden\n---\n")
                .unwrap();
        }
        let source = store.ingest_map(&files).unwrap();
        let built = build_effective(&store, &source, Layout::Codex, &off(&[])).unwrap();
        let projected = store.read_root(&built.plugin).unwrap();
        let parsed = Plugin::parse(&projected, Layout::Codex).unwrap();
        let names: Vec<_> = parsed
            .skills
            .iter()
            .map(|skill| skill.name.as_str())
            .collect();
        assert_eq!(names, expected);
        assert_ne!(parsed.skills.last().unwrap().description, "");
    }
}

#[test]
fn native_codex_commands_respect_authored_skills_and_selection() {
    let (_guard, store) = store();
    let mut files = FileMap::new();
    files
        .insert_text(
            ".codex-plugin/plugin.json",
            r#"{"name":"demo","skills":"./tools/","version":"1.0.0"}"#,
        )
        .unwrap();
    let original = "---\nname: ship\ndescription: Existing skill\n---\nOriginal.\n";
    files.insert_text("tools/ship/SKILL.md", original).unwrap();
    files
        .insert_text(
            "commands/ship.md",
            "---\ndescription: Ship it\n---\nRead [guide](../guide.md).\n",
        )
        .unwrap();
    files
        .insert_text(
            "commands/manual.md",
            "---\ndisable-model-invocation: true\n---\nManual.\n",
        )
        .unwrap();
    let source = store.ingest_map(&files).unwrap();
    let with = build_effective(&store, &source, Layout::Codex, &off(&[])).unwrap();
    let projected = store.read_root(&with.plugin).unwrap();
    assert_eq!(projected.text("tools/ship/SKILL.md"), Some(original));
    let parsed = Plugin::parse(&projected, Layout::Codex).unwrap();
    let names: Vec<_> = parsed
        .skills
        .iter()
        .map(|skill| skill.name.as_str())
        .collect();
    assert_eq!(names, ["manual", "ship", "ship-2"]);
    let (meta, body) = parse_frontmatter(projected.text("tools/ship-2/SKILL.md").unwrap());
    assert_eq!(meta.str("name"), Some("ship-2"));
    assert_eq!(meta.str("description"), Some("Ship it"));
    assert!(body.contains("[guide](../../guide.md)"));
    assert!(
        projected
            .text("tools/manual/agents/openai.yaml")
            .unwrap()
            .contains("allow_implicit_invocation: false")
    );
    let without = build_effective(&store, &source, Layout::Codex, &off(&["ship"])).unwrap();
    assert_eq!(without.removed, ["ship"]);
    let remaining = store.read_root(&without.plugin).unwrap();
    assert!(!remaining.keys().any(|path| path.as_str().contains("ship")));
    assert_eq!(store.read_root(&source).unwrap(), files);
}

#[test]
fn mcp_servers_leave_the_root_and_come_back_with_their_secrets_in_memory_only() {
    let (_g, store) = store();
    for dir in ["claude", "codex", "source"] {
        let source = ingest(&store, &codeword(dir));
        for target in [Layout::Claude, Layout::Codex] {
            let built = build_effective(&store, &source, target, &off(&[])).unwrap();
            let files = store.read_root(&built.plugin).unwrap();
            assert!(!files.contains_key(".mcp.json"), "{dir} -> {target}");
            for (path, bytes) in &files {
                let text = String::from_utf8_lossy(bytes);
                assert!(
                    !text.contains("s3cr3t-token-do-not-leak"),
                    "{dir} -> {target}: secret in {path}"
                );
                assert!(
                    !text.contains("mcpServers") || path.extension().is_some_and(|e| e == "md"),
                    "{dir} -> {target}: MCP declaration left in {path}"
                );
            }
            assert_eq!(built.mcp_servers.len(), 1, "{dir} -> {target}");
            let server = &built.mcp_servers[0];
            let McpTransport::Stdio { command, env, .. } = &server.transport else {
                panic!("stdio expected");
            };
            assert!(
                command.contains("${CLAUDE_PLUGIN_ROOT}"),
                "substituted by the daemon"
            );
            assert_eq!(env["CODEWORD_TOKEN"], "s3cr3t-token-do-not-leak");
            // Debug never prints the secret.
            assert!(!format!("{server:?}").contains("s3cr3t"));
        }
    }
}

#[test]
fn cross_format_projection_produces_the_markers_each_harness_reads() {
    let (_g, store) = store();
    let claude = ingest(&store, &codeword("claude"));
    let codex = ingest(&store, &codeword("codex"));
    let source = ingest(&store, &codeword("source"));

    let to_codex = build_effective(&store, &claude, Layout::Codex, &off(&[])).unwrap();
    assert!(to_codex.plugin.layouts().contains(Layout::Codex));
    let files = store.read_root(&to_codex.plugin).unwrap();
    assert!(files.contains_key(".codex-plugin/plugin.json"));
    assert!(files.contains_key("skills/codeword-alpha/SKILL.md"));

    let to_claude = build_effective(&store, &codex, Layout::Claude, &off(&[])).unwrap();
    assert!(to_claude.plugin.layouts().contains(Layout::Claude));
    let files = store.read_root(&to_claude.plugin).unwrap();
    assert!(files.contains_key(".claude-plugin/plugin.json"));
    assert!(files.contains_key("skills/codeword-beta/SKILL.md"));

    // A dual-layout plugin is read in the target's own layout (no projection).
    let native = build_effective(&store, &claude, Layout::Claude, &off(&[])).unwrap();
    assert!(native.plugin.layouts().contains(Layout::Claude));
    assert!(build_effective(&store, &source, Layout::Source, &off(&[])).is_err());
}

#[test]
fn effective_roots_are_pinned_and_collected_like_any_root() {
    let (_g, store) = store();
    let source = ingest(&store, &codeword("claude"));
    let a = build_effective(&store, &source, Layout::Claude, &off(&["codeword-beta"])).unwrap();
    let b = build_effective(&store, &source, Layout::Claude, &off(&["codeword-alpha"])).unwrap();
    store.pin(&source, "catalog:fleet-codeword").unwrap();
    store.pin(&a.plugin, "session:one").unwrap();

    let report = store.gc(Duration::ZERO).unwrap();
    assert!(
        report.removed.contains(&b.plugin.id()),
        "unpinned effective root is collected"
    );
    assert!(!report.removed.contains(&a.plugin.id()));
    assert!(store.contains(&a.plugin) && store.contains(&source));
    assert!(!store.contains(&b.plugin));

    // Changing the selection: the old root loses its pin, a later pass takes it.
    store.unpin(&a.plugin, "session:one").unwrap();
    let report = store.gc(Duration::ZERO).unwrap();
    assert!(report.removed.contains(&a.plugin.id()));
    assert!(
        store.contains(&source),
        "the catalog pin keeps the stored root"
    );
}

// Uses Unix symlink link farms.
#[cfg(unix)]
#[test]
fn a_stub_replaces_a_switched_off_plugin_in_the_link_farm() {
    use fleet_plugins::{LinkFarm, stub_root};
    let (_g, store) = store();
    let source = ingest(&store, &codeword("claude"));
    let live = build_effective(&store, &source, Layout::Claude, &off(&[])).unwrap();
    let stub = stub_root(&store, Layout::Claude, "fleet-codeword").unwrap();

    let farm = LinkFarm::create(store.base(), "session:t").unwrap();
    let link = farm
        .point("fleet-codeword", &store.root_path(&live.plugin))
        .unwrap();
    assert!(link.join("skills/codeword-alpha/SKILL.md").is_file());

    farm.point("fleet-codeword", &store.root_path(&stub))
        .unwrap();
    assert!(!link.join("skills").exists(), "the stub has no skills");
    assert!(link.join(".claude-plugin/plugin.json").is_file());
    let stub_manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(link.join(".claude-plugin/plugin.json")).unwrap())
            .unwrap();
    assert_eq!(stub_manifest["name"], "fleet-codeword");
}
