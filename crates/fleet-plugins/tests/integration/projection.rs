//! Projection behaviour on small synthetic plugins (the golden tests cover
//! real ones): every rule in the crate docs has a case here.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test helpers outside #[test] functions may unwrap"
)]

use fleet_plugins::{
    FileMap, FileMapExt, Layout, McpPolicy, Plugin, ProjectOptions, ProjectionError,
    SourceDefaults, project, projection_key, root_id,
};
use serde_json::{Value, json};

fn files(entries: &[(&str, &str)]) -> FileMap {
    let mut m = FileMap::new();
    for (p, c) in entries {
        m.insert_text(p, *c).unwrap();
    }
    m
}

fn source() -> FileMap {
    files(&[
        (
            "plugin.yaml",
            "name: demo\nversion: 2.1.0\ndescription: Demo plugin\ncategory: development\nkeywords:\n  - one\ntargets:\n  codex:\n    description: Codex flavoured\n    compatibilityNotes:\n      - Custom note.\n",
        ),
        (
            "index.md",
            "# Demo\n\n| [ship](commands/ship.md) | ship it |\n\n{% if claude %}\nUse `/demo:ship`.\n{% else %}\nUse `/demo:ship` in Codex.\n{% endif %}\n",
        ),
        (
            "skills/careful/SKILL.md",
            "---\nname: careful\ndescription: Be careful\ndisable-model-invocation: true\n---\nSee /demo:ship and demo:helper. Use the Bash tool.\n{% if codex %}\nCodex only.\n{% endif %}\n",
        ),
        (
            "skills/open/SKILL.md",
            "---\nname: open\ndescription: Open stuff\nuser-invocable: false\n---\nBody\n",
        ),
        (
            "skills/open/references/deep.md",
            "Back to [index](../../../index.md)\n",
        ),
        ("skills/open/scripts/run.sh", "#!/bin/sh\necho hi\n"),
        (
            "commands/ship.md",
            "---\ndescription: Ship it\nargument-hint: <x>\n---\n# Ship\nRead [ref](../references/r.md) then run /demo:careful.\n",
        ),
        (
            "commands/open.md",
            "---\ndescription: Collides with a skill name\n---\nbody",
        ),
        (
            "agents/helper.md",
            "---\nname: helper\ndescription: Helps\n---\nHelp. Use Task tool with `subagent_type: \"demo:helper\"`, `description: \"Do\"`.\n",
        ),
        (
            "references/r.md",
            "ref {% if claude %}claude{% else %}codex{% endif %}\n",
        ),
        ("assets/logo.bin", "\u{0}\u{1}raw"),
        ("hooks/pre.sh", "#!/bin/sh\n{% if claude %}\n"),
        (".mcp.json", r#"{"mcpServers":{"s":{"command":"x"}}}"#),
        ("__pycache__/x.pyc", "junk"),
        ("skills/open/.DS_Store", "junk"),
    ])
}

fn opts() -> ProjectOptions {
    ProjectOptions::default()
}

#[test]
fn source_to_claude_renders_claude_branches_and_writes_manifest() {
    let out = project(&source(), Layout::Source, Layout::Claude, &opts()).unwrap();
    assert!(
        !out.contains_key("plugin.yaml")
            && !out.contains_key("__pycache__/x.pyc")
            && !out.contains_key("skills/open/.DS_Store")
    );
    assert_eq!(out.text("references/r.md"), Some("ref claude\n"));
    assert!(
        out.text("index.md")
            .unwrap()
            .contains("Use `/demo:ship`.\n")
    );
    assert!(!out.text("index.md").unwrap().contains("in Codex"));
    // Non-markdown files are never templated.
    assert_eq!(
        out.text("hooks/pre.sh"),
        Some("#!/bin/sh\n{% if claude %}\n")
    );
    assert_eq!(out.text("assets/logo.bin"), Some("\u{0}\u{1}raw"));
    let manifest: Value = serde_json::from_slice(&out[".claude-plugin/plugin.json"]).unwrap();
    assert_eq!(
        manifest,
        json!({"name": "demo", "version": "2.1.0", "description": "Demo plugin", "keywords": ["one"]})
    );
    assert!(
        out.text(".claude-plugin/plugin.json")
            .unwrap()
            .ends_with("}\n")
    );
    // The result is a valid Claude plugin.
    let parsed = Plugin::parse(&out, Layout::Claude).unwrap();
    assert_eq!(parsed.skills.len(), 2);
    assert_eq!(parsed.commands.len(), 2);
}

#[test]
fn source_defaults_fill_manifest_fields() {
    let defaults = SourceDefaults {
        author: Some(fleet_plugins::Author {
            name: "Acme".into(),
            email: Some("a@acme.io".into()),
            url: None,
        }),
        license: Some("MIT".into()),
        ..SourceDefaults::default()
    };
    let out = project(
        &source(),
        Layout::Source,
        Layout::Claude,
        &ProjectOptions {
            source_defaults: defaults,
            ..opts()
        },
    )
    .unwrap();
    let manifest: Value = serde_json::from_slice(&out[".claude-plugin/plugin.json"]).unwrap();
    assert_eq!(
        manifest["author"],
        json!({"name": "Acme", "email": "a@acme.io"})
    );
    assert_eq!(manifest["license"], "MIT");
}

#[test]
fn source_to_codex_maps_skills_commands_and_agents() {
    let out = project(&source(), Layout::Source, Layout::Codex, &opts()).unwrap();
    let text = |p: &str| {
        out.text(p)
            .unwrap_or_else(|| panic!("missing {p}"))
            .to_owned()
    };

    // Skills keep their directory; markdown is rewritten for Codex.
    let careful = text("skills/careful/SKILL.md");
    assert!(
        careful.contains("See $demo:ship and $demo:helper. Use the terminal.\n\nCodex only.\n"),
        "{careful}"
    );
    assert_eq!(
        text("skills/careful/agents/openai.yaml"),
        "policy:\n  allow_implicit_invocation: false\n"
    );
    assert!(
        !out.contains_key("skills/open/agents/openai.yaml"),
        "user-invocable:false has no Codex equivalent"
    );
    assert_eq!(
        text("skills/open/references/deep.md"),
        "Back to [index](../../../index.md)\n"
    );
    assert_eq!(text("skills/open/scripts/run.sh"), "#!/bin/sh\necho hi\n");

    // Commands become explicit-only skills; a name clash gets a numeric suffix.
    let ship = text("skills/ship/SKILL.md");
    assert!(ship.starts_with("---\nname: ship\ndescription: '$demo:ship only. Ship it'\n---\n# Ship Command\n\nUse it only through explicit `$demo:ship` invocation."), "{ship}");
    assert!(
        ship.contains("Read [ref](../../references/r.md) then run $careful."),
        "{ship}"
    );
    assert_eq!(
        text("skills/ship/agents/openai.yaml"),
        "interface:\n  display_name: Ship\n  short_description: Ship it\npolicy:\n  allow_implicit_invocation: false\n"
    );
    assert!(text("skills/open-2/SKILL.md").contains("name: open-2\n"));
    assert!(text("skills/open-2/SKILL.md").contains("$demo:open-2 only."));

    // Agents too, with Task-tool references pointing at the new skill.
    let helper = text("skills/helper/SKILL.md");
    assert!(
        helper.contains(
            "# Helper Agent\n\nCurrent Codex plugin packaging does not distribute custom subagents"
        ),
        "{helper}"
    );
    assert!(
        helper.contains("Invoke explicit skill `$demo:helper` with description `Do`"),
        "{helper}"
    );

    // Index: `else` branch for Codex, command links re-pointed at skills.
    let index = text("index.md");
    assert!(
        index.contains("[ship](skills/ship/SKILL.md)")
            && index.contains("Use `$demo:ship` in Codex."),
        "{index}"
    );

    // Directories that are copied without or with partial rewriting.
    assert_eq!(text("references/r.md"), "ref codex\n");
    assert_eq!(text("hooks/pre.sh"), "#!/bin/sh\n{% if claude %}\n");
    assert_eq!(text("assets/logo.bin"), "\u{0}\u{1}raw");
    assert_eq!(text(".mcp.json"), r#"{"mcpServers":{"s":{"command":"x"}}}"#);
    assert!(
        !out.keys()
            .any(|k| k.as_str().contains("__pycache__") || k.as_str().ends_with(".DS_Store"))
    );
    assert!(
        !out.contains_key("commands/ship.md")
            && !out.contains_key("agents/helper.md")
            && !out.contains_key("plugin.yaml")
    );

    // Manifest and README.
    let manifest: Value = serde_json::from_slice(&out[".codex-plugin/plugin.json"]).unwrap();
    assert_eq!(
        manifest,
        json!({"name": "demo", "version": "2.1.0", "description": "Codex flavoured", "keywords": ["one"],
               "skills": "./skills/", "mcpServers": "./.mcp.json", "interface": {"displayName": "Demo"}})
    );
    let readme = text("README.md");
    for expected in [
        "- `careful` from skill `careful`\n- `open` from skill `open`\n- `open-2` from command `open`\n- `ship` from command `ship`\n- `helper` from agent `helper`\n",
        "- Custom note.\n",
        "- Skill `open` uses `user-invocable: false` in source.",
        "- Source agent `helper` is emitted as explicit skill `helper`",
        "- Hooks are bundled under `hooks/` for compatibility only.",
        "- Standalone custom agents are not formally supported",
    ] {
        assert!(
            readme.contains(expected),
            "README lacks {expected:?}:\n{readme}"
        );
    }
    // A command with the same key as a skill takes over the reference (Map.set semantics).
    assert!(
        !text("skills/careful/SKILL.md").contains("$open "),
        "no stale `$open` form"
    );
    let parsed = Plugin::parse(&out, Layout::Codex).unwrap();
    assert_eq!(parsed.skills.len(), 5);
    assert_eq!(
        parsed
            .skills
            .iter()
            .find(|s| s.name == "open-2")
            .map(|s| s.description.as_str()),
        Some("$demo:open-2 only. Collides with a skill name")
    );
}

#[test]
fn long_descriptions_fold_like_gray_matter() {
    let long = "word ".repeat(30);
    let src = files(&[
        ("plugin.yaml", "name: p\n"),
        (
            "commands/go.md",
            &format!("---\ndescription: {}\n---\nbody\n", long.trim()),
        ),
    ]);
    let out = project(&src, Layout::Source, Layout::Codex, &opts()).unwrap();
    let skill = out.text("skills/go/SKILL.md").unwrap();
    assert!(
        skill.starts_with("---\nname: go\ndescription: >-\n  $p:go only. word word"),
        "{skill}"
    );
    // Every folded line fits in 80 columns including the indent.
    assert!(
        skill
            .lines()
            .take_while(|l| *l != "---" || skill.starts_with(l))
            .skip(1)
            .take(6)
            .all(|l| l.len() <= 80),
        "{skill}"
    );
    // And the metadata round-trips through the frontmatter parser.
    let (meta, _) = fleet_plugins::parse_frontmatter(skill);
    assert_eq!(
        meta.str("description"),
        Some(format!("$p:go only. {}", long.trim()).as_str())
    );
}

#[test]
fn cross_plugin_references_need_extra_references() {
    let src = files(&[
        ("plugin.yaml", "name: a\n"),
        ("references/r.md", "see /b:thing\n"),
    ]);
    let alone = project(&src, Layout::Source, Layout::Codex, &opts()).unwrap();
    assert_eq!(alone.text("references/r.md"), Some("see /b:thing\n"));
    let with = ProjectOptions {
        extra_references: vec![("b:thing".into(), "$thing".into())],
        ..opts()
    };
    assert_eq!(
        project(&src, Layout::Source, Layout::Codex, &with)
            .unwrap()
            .text("references/r.md"),
        Some("see $thing\n")
    );
}

#[test]
fn template_errors_name_the_file() {
    let src = files(&[
        ("plugin.yaml", "name: p\n"),
        ("index.md", "{% if claude %}unclosed"),
    ]);
    for to in [Layout::Claude, Layout::Codex] {
        match project(&src, Layout::Source, to, &opts()) {
            Err(ProjectionError::Template { path, .. }) => assert_eq!(path, "index.md"),
            other => panic!("expected template error, got {other:?}"),
        }
    }
}

#[test]
fn invalid_sources_are_rejected() {
    let no_yaml = files(&[("README.md", "x")]);
    assert!(project(&no_yaml, Layout::Source, Layout::Claude, &opts()).is_err());
    let broken = files(&[("plugin.yaml", "name: [")]);
    assert!(project(&broken, Layout::Source, Layout::Codex, &opts()).is_err());
    let missing_skill = files(&[("plugin.yaml", "name: p\n"), ("skills/x/notes.md", "n")]);
    assert!(project(&missing_skill, Layout::Source, Layout::Claude, &opts()).is_err());
}

#[test]
fn unsupported_directions_are_typed_errors() {
    let claude = files(&[(".claude-plugin/plugin.json", r#"{"name":"p"}"#)]);
    for from in [Layout::Claude, Layout::Codex] {
        assert!(matches!(
            project(&claude, from, Layout::Source, &opts()),
            Err(ProjectionError::Unsupported {
                to: Layout::Source,
                ..
            })
        ));
    }
}

#[test]
fn identity_projection_copies_and_can_strip_mcp() {
    let claude = files(&[
        (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
        (".mcp.json", r#"{"s":{"command":"x"}}"#),
    ]);
    assert_eq!(
        project(&claude, Layout::Claude, Layout::Claude, &opts()).unwrap(),
        claude
    );
    let stripped = project(
        &claude,
        Layout::Claude,
        Layout::Claude,
        &ProjectOptions {
            mcp: McpPolicy::Strip,
            ..opts()
        },
    )
    .unwrap();
    assert!(!stripped.contains_key(".mcp.json"));
}

#[test]
fn harness_projection_excludes_root_extension_entries() {
    let authored = files(&[
        (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
        ("fleet-extension.toml", "api = '0.1'"),
        ("extension.wasm", "component fixture"),
        ("assets/extension.wasm", "ordinary asset"),
    ]);
    let projected = project(&authored, Layout::Claude, Layout::Claude, &opts()).unwrap();
    assert!(!projected.contains_key("fleet-extension.toml"));
    assert!(!projected.contains_key("extension.wasm"));
    assert_eq!(
        projected["assets/extension.wasm"],
        authored["assets/extension.wasm"]
    );
    let source = project(&authored, Layout::Source, Layout::Source, &opts()).unwrap();
    assert_eq!(source, authored);
}

#[test]
fn codex_root_skill_projection_omits_extension_files() {
    let authored = files(&[
        (".claude-plugin/plugin.json", r#"{"name":"p","skills":"."}"#),
        ("SKILL.md", "---\nname: p\ndescription: Sample skill\n---\n"),
        ("fleet-extension.toml", "api = '0.1'"),
        ("extension.wasm", "component fixture"),
        ("assets/extension.wasm", "ordinary asset"),
    ]);
    let codex = project(&authored, Layout::Claude, Layout::Codex, &opts()).unwrap();
    assert!(codex.contains_key("skills/p/SKILL.md"));
    let source = project(&authored, Layout::Source, Layout::Source, &opts()).unwrap();
    for name in ["fleet-extension.toml", "extension.wasm"] {
        assert_eq!(source[name], authored[name]);
        assert!(!codex.contains_key(name), "{name}");
        assert!(
            !codex.contains_key(format!("skills/p/{name}").as_str()),
            "{name}"
        );
    }
    assert_eq!(
        codex["skills/p/assets/extension.wasm"],
        authored["assets/extension.wasm"]
    );
}

#[test]
fn codex_root_skill_projection_keeps_assets_without_exact_manifest() {
    let authored = files(&[
        (".claude-plugin/plugin.json", r#"{"name":"p","skills":"."}"#),
        ("SKILL.md", "---\nname: p\ndescription: Sample skill\n---\n"),
        ("Fleet-Extension.toml", "metadata"),
        ("extension.wasm", "ordinary asset"),
    ]);
    let codex = project(&authored, Layout::Claude, Layout::Codex, &opts()).unwrap();
    assert!(codex.contains_key("skills/p/SKILL.md"));
    for name in ["Fleet-Extension.toml", "extension.wasm"] {
        assert_eq!(
            codex.get(format!("skills/p/{name}").as_str()),
            authored.get(name),
            "{name}"
        );
    }
}

#[test]
fn codex_to_claude_round_trips_policy() {
    let codex = project(&source(), Layout::Source, Layout::Codex, &opts()).unwrap();
    let claude = project(&codex, Layout::Codex, Layout::Claude, &opts()).unwrap();
    let parsed = Plugin::parse(&claude, Layout::Claude).unwrap();
    let careful = parsed.skills.iter().find(|s| s.name == "careful").unwrap();
    assert_eq!(careful.disable_model_invocation, Some(true));
    assert!(
        !claude
            .keys()
            .any(|k| k.as_str().ends_with("agents/openai.yaml"))
    );
    let stripped = project(
        &codex,
        Layout::Codex,
        Layout::Claude,
        &ProjectOptions {
            mcp: McpPolicy::Strip,
            ..opts()
        },
    )
    .unwrap();
    assert!(!stripped.contains_key(".mcp.json"));
}

#[test]
fn projection_key_changes_with_every_input() {
    let id = root_id(&source());
    let base = projection_key(id, Layout::Source, Layout::Codex, &opts());
    assert_eq!(
        base,
        projection_key(id, Layout::Source, Layout::Codex, &opts())
    );
    assert_ne!(
        base,
        projection_key(id, Layout::Source, Layout::Claude, &opts())
    );
    assert_ne!(
        base,
        projection_key(
            root_id(&FileMap::new()),
            Layout::Source,
            Layout::Codex,
            &opts()
        )
    );
    assert_ne!(
        base,
        projection_key(
            id,
            Layout::Source,
            Layout::Codex,
            &ProjectOptions {
                mcp: McpPolicy::Strip,
                ..opts()
            }
        )
    );
    assert_ne!(
        base,
        projection_key(
            id,
            Layout::Source,
            Layout::Codex,
            &ProjectOptions {
                plugin_root: "/x".into(),
                ..opts()
            }
        )
    );
    let extra = ProjectOptions {
        extra_references: vec![("a:b".into(), "$b".into())],
        ..opts()
    };
    assert_ne!(
        base,
        projection_key(id, Layout::Source, Layout::Codex, &extra)
    );
}
