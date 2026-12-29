//! The Canopy reader against synthetic data roots.
//!
//! `tests/fixtures/canopy/<name>` holds one root per format situation (the
//! current layout, version-1 skills and plugin cache, formats from a future
//! version, the pre-unified layout). Every value in them is invented; `@HOME@`
//! stands for the temporary home the tests copy a root into. Directories git
//! cannot hold (`.git`, empty folders) are created by the tests.
//! Windows cannot create names with colons, so it uses the tracked skill
//! directory names. Other platforms restore Canopy's colon names for app skills.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration tests: a failed step should panic with its message"
)]

use std::fs;
use std::path::{Path, PathBuf};

#[cfg(unix)]
use fleet_core::WorktreeLabel;
use fleet_core::import::{ImportItemKind, ImportNote, NoteLevel};
use fleet_core::mcp_servers::{McpAuth, SecretSlot};
#[cfg(unix)]
use fleet_import::WorktreeIntent;
use fleet_import::{
    CanopySource, DetectEnv, GitOrigin, ImportSource, Intent, McpSpec, ScanError, SourceItem,
    SourceScan,
};
use tempfile::TempDir;

const CUSTOM_APP_DIR: &str = if cfg!(windows) {
    "custom%3Aapp"
} else {
    "custom:app"
};

/// A temporary home with a fixture copied to `<home>/.canopy`.
struct Home {
    dir: TempDir,
}

impl Home {
    fn with(fixture: &str) -> Self {
        let home = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        home.install(fixture, ".canopy");
        home
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn root(&self) -> PathBuf {
        self.path().join(".canopy")
    }

    /// Copies a fixture to `<home>/<name>`, substituting `@HOME@`.
    fn install(&self, fixture: &str, name: &str) {
        let from = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/canopy")
            .join(fixture);
        copy_tree(
            &from,
            &self.path().join(name),
            &self.path().to_string_lossy(),
        );
    }

    fn mkdir(&self, rel: &str) {
        fs::create_dir_all(self.path().join(rel)).unwrap();
    }

    /// A linked-worktree style `.git` file.
    fn git_file(&self, rel: &str) {
        self.mkdir(rel);
        fs::write(self.path().join(rel).join(".git"), "gitdir: /elsewhere\n").unwrap();
    }

    /// The repositories and worktrees the `current` fixture points at.
    fn create_current_checkouts(&self) {
        self.mkdir("code/alpha/.git");
        self.mkdir("code/svc-a/.git");
        self.mkdir(".canopy/repos/beta-service/.git");
        self.git_file(".canopy/workspaces/alpha/worktrees/hare");
        self.git_file(".canopy/workspaces/alpha/worktrees/owl");
        self.git_file(".canopy/workspaces/gamma/worktrees/wt1/repos/svc-a");
    }

    fn scan(&self) -> SourceScan {
        CanopySource.scan(&self.root()).unwrap()
    }
}

fn copy_tree(from: &Path, to: &Path, home: &str) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let target = match name.to_str() {
            Some("builtin") if !cfg!(windows) => to.join("builtin:app"),
            Some("custom%3Aapp") => to.join(CUSTOM_APP_DIR),
            _ => to.join(name),
        };
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target, home);
        } else if entry.path().extension().is_some_and(|e| e == "json") {
            let text = fs::read_to_string(entry.path()).unwrap();
            fs::write(&target, text.replace("@HOME@", &home.replace('\\', "/"))).unwrap();
        } else {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
}

fn item<'a>(scan: &'a SourceScan, id: &str) -> &'a SourceItem {
    scan.items
        .iter()
        .find(|i| i.id.as_str() == id)
        .unwrap_or_else(|| {
            let ids: Vec<&str> = scan.items.iter().map(|i| i.id.as_str()).collect();
            panic!("no item {id}; have {ids:#?}")
        })
}

fn has_note(notes: &[ImportNote], needle: &str) -> bool {
    notes.iter().any(|n| n.text.contains(needle))
}

fn fact<'a>(item: &'a SourceItem, label: &str) -> Option<&'a str> {
    item.facts
        .iter()
        .find(|f| f.label == label)
        .map(|f| f.value.as_str())
}

// ---- projects -----------------------------------------------------------------

#[test]
fn single_repo_workspaces_become_projects() {
    let home = Home::with("current");
    home.create_current_checkouts();
    let scan = home.scan();

    let alpha = item(&scan, "project:alpha");
    assert_eq!(
        (alpha.kind, alpha.name.as_str()),
        (ImportItemKind::Project, "Alpha App")
    );
    assert!(alpha.selected && alpha.unavailable.is_none());
    let Intent::Project(intent) = &alpha.intent else {
        panic!()
    };
    assert_eq!(
        intent.repo.as_deref(),
        Some(home.path().join("code/alpha").as_path())
    );
    assert!(!intent.managed_by_source, "a checkout the user made");
    assert_eq!(fact(alpha, "Storage"), Some("Your own checkout"));
    // `hare` and `owl` exist (`fox` is still being created, `gone` has no
    // directory and `../bad` is not a directory name at all), but they live
    // in Canopy's data directory: they are not offered for attaching, and the
    // item says why.
    assert!(intent.worktrees.is_empty(), "{:?}", intent.worktrees);
    assert!(
        alpha
            .notes
            .iter()
            .any(|n| n.text.contains("2 worktree(s)") && n.text.contains("without them")),
        "{:?}",
        alpha.notes
    );

    let beta = item(&scan, "project:beta");
    let Intent::Project(intent) = &beta.intent else {
        panic!()
    };
    assert!(
        intent.managed_by_source,
        "a clone inside Canopy's data directory"
    );
    assert_eq!(fact(beta, "Origin"), Some("Organization project"));
    assert_eq!(intent.worktrees.len(), 0);
}

#[test]
fn multi_repo_workspaces_yield_one_item_per_repository() {
    let home = Home::with("current");
    home.create_current_checkouts();
    let scan = home.scan();

    let a = item(&scan, "project:gamma/svc-a");
    assert_eq!(
        (a.name.as_str(), a.group.as_deref()),
        ("Service A", Some("Gamma Platform"))
    );
    let Intent::Project(intent) = &a.intent else {
        panic!()
    };
    assert_eq!(intent.worktrees.len(), 0);
    assert!(a.notes.iter().any(|n| n.text.contains("1 worktree(s)")));

    // The checkout is gone but the manifest knows the URL, credentials removed.
    let b = item(&scan, "project:gamma/svc-b");
    assert!(b.unavailable.is_none());
    let Intent::Project(intent) = &b.intent else {
        panic!()
    };
    assert_eq!(intent.repo, None);
    assert_eq!(
        intent.remote_hint.as_deref(),
        Some("https://example.test/org/svc-b.git")
    );
    assert!(!format!("{b:?}").contains("not-a-real-token"));

    assert!(
        !scan
            .items
            .iter()
            .any(|i| i.id.as_str().contains("__workspace_root__")),
        "the synthetic root repository is not a project"
    );
}

#[test]
fn workspaces_that_are_not_projects_are_skipped_with_a_reason() {
    let home = Home::with("current");
    home.create_current_checkouts();
    let scan = home.scan();

    for skipped in [
        "project:combo",
        "project:combo/alpha",
        "project:notes",
        "project:odd",
        "project:future",
    ] {
        assert!(
            !scan.items.iter().any(|i| i.id.as_str() == skipped),
            "{skipped}"
        );
    }
    assert!(has_note(&scan.notes, "temporary multi-repo"));
    assert!(has_note(&scan.notes, "cowork workspace"));
    assert!(has_note(
        &scan.notes,
        "workspaces/future/workspace.json: uses format version 2"
    ));
    assert!(
        has_note(&scan.notes, "not a valid directory name"),
        "{:#?}",
        scan.notes
    );

    let vanished = item(&scan, "project:vanished");
    assert!(
        vanished
            .unavailable
            .as_deref()
            .unwrap()
            .contains("no longer exists")
    );
    // Never a project id taken from a path-like name.
    assert!(!scan.items.iter().any(|i| i.id.as_str().contains("..")));
}

// ---- worktree labels ----------------------------------------------------------

/// What Canopy calls a worktree (`WorktreeData.label`) is read by checkout
/// directory, fitted to fleet's rules, and a row that has none, or one that is
/// not text, contributes nothing.
#[test]
fn worktree_labels_are_read_by_checkout_directory() {
    let home = Home::with("current");
    home.create_current_checkouts();
    let canonical = |rel: &str| fs::canonicalize(home.path().join(rel)).unwrap();

    let labels = CanopySource.worktree_labels(&home.root());
    let label = |rel: &str| {
        labels
            .get(&canonical(rel))
            .map(|l| l.as_str().to_owned())
            .unwrap_or_default()
    };
    assert_eq!(
        label(".canopy/workspaces/alpha/worktrees/hare"),
        "Redesign onboarding"
    );
    // Control and bidirectional characters are fitted away, not refused.
    assert_eq!(
        label(".canopy/workspaces/alpha/worktrees/owl"),
        "Ship it now"
    );
    // A multi-repo worktree names its root and each repository inside it.
    assert_eq!(
        label(".canopy/workspaces/gamma/worktrees/wt1"),
        "Gateway upgrade"
    );
    assert_eq!(
        label(".canopy/workspaces/gamma/worktrees/wt1/repos/svc-a"),
        "Gateway upgrade"
    );
    // `gone` has a label that is not text, `fox` has none, `../bad` is not a
    // directory name: those three rows contribute nothing. What is left is
    // `hare` and `owl`, and `wt1` under its root and each of the workspace's
    // three repositories.
    assert_eq!(labels.len(), 6, "{labels:?}");

    // A tool with no worktrees, or no install, has no labels.
    assert!(
        CanopySource
            .worktree_labels(&home.path().join("nowhere"))
            .is_empty()
    );
}

/// The fingerprint moves when a worktree list changes and not otherwise, so a
/// caller can keep what it read.
#[test]
fn the_labels_fingerprint_moves_with_the_worktree_lists() {
    let home = Home::with("current");
    let before = CanopySource.labels_stamp(&home.root()).unwrap();
    assert_eq!(CanopySource.labels_stamp(&home.root()), Some(before));
    let list = home.root().join("workspaces/alpha/worktrees.json");
    let text = fs::read_to_string(&list).unwrap();
    fs::write(
        &list,
        text.replace("Redesign onboarding", "Redesign the onboarding"),
    )
    .unwrap();
    assert_ne!(CanopySource.labels_stamp(&home.root()), Some(before));
    assert_eq!(
        CanopySource.labels_stamp(&home.path().join("nowhere")),
        None
    );
}

/// A Canopy worktree that is **not** inside Canopy's data directory (here, a
/// symbolic link out of it) is offered for attaching, with its label.
#[cfg(unix)]
#[test]
fn a_worktree_outside_canopys_directory_carries_its_label_into_the_intent() {
    let home = Home::with("current");
    home.mkdir("code/alpha/.git");
    home.mkdir(".canopy/workspaces/alpha/worktrees");
    home.git_file("elsewhere/hare");
    let link = home.root().join("workspaces/alpha/worktrees/hare");
    std::os::unix::fs::symlink(home.path().join("elsewhere/hare"), &link).unwrap();
    // `owl` stays an ordinary directory inside Canopy's root.
    home.git_file(".canopy/workspaces/alpha/worktrees/owl");

    let scan = home.scan();
    let Intent::Project(intent) = &item(&scan, "project:alpha").intent else {
        panic!()
    };
    assert_eq!(
        intent.worktrees,
        [WorktreeIntent {
            path: link,
            label: WorktreeLabel::parse("Redesign onboarding").unwrap(),
        }],
        "only the checkout outside the root is offered, with its name"
    );
    // The lookup by canonical path (what attach asks) finds the same name.
    let labels = CanopySource.worktree_labels(&home.root());
    let target = fs::canonicalize(home.path().join("elsewhere/hare")).unwrap();
    assert_eq!(
        labels.get(&target).map(WorktreeLabel::as_str),
        Some("Redesign onboarding")
    );
}

/// Installs are found without reading what is in them.
#[test]
fn install_roots_are_the_directories_that_hold_canopy_data() {
    let home = Home::with("current");
    home.install("current", ".canopy-dev");
    home.mkdir(".canopy-rc");
    home.mkdir(".canopy-secure");
    let env = DetectEnv {
        home: Some(home.path().to_path_buf()),
        ..DetectEnv::default()
    };
    assert_eq!(
        CanopySource.roots(&env),
        [home.path().join(".canopy"), home.path().join(".canopy-dev")],
        "an empty directory and a secure one are not installs"
    );
}

// ---- skills ---------------------------------------------------------------

#[test]
fn skills_are_listed_by_source_and_wrapped_per_source() {
    let home = Home::with("current");
    let scan = home.scan();

    let notes = item(&scan, "skill:custom:app/notes-helper");
    assert_eq!(notes.group.as_deref(), Some("Your own skills"));
    assert_eq!(fact(notes, "Files"), Some("2"));
    assert_eq!(fact(notes, "Format"), Some("SKILL.md"));
    assert!(
        fact(notes, "Description")
            .unwrap()
            .starts_with("Keeps tidy notes")
    );
    let Intent::Skill(intent) = &notes.intent else {
        panic!()
    };
    assert_eq!(intent.plugin, "canopy-custom-skills");
    assert!(
        intent
            .dir
            .ends_with(Path::new(CUSTOM_APP_DIR).join("notes-helper"))
    );

    // Folded YAML description; the folder name wins over the name in the file.
    let quick = item(&scan, "skill:custom:app/quick-fix");
    assert_eq!(
        fact(quick, "Description"),
        Some("Fixes small things quickly.")
    );
    assert!(has_note(
        &quick.notes,
        "SKILL.md names it `renamed-in-file`"
    ));
    let Intent::Skill(intent) = &quick.intent else {
        panic!()
    };
    assert_eq!(
        (intent.skill.as_str(), intent.member.as_str()),
        ("quick-fix", "renamed-in-file")
    );

    // The escaped (Windows-style) directory carries its logical id.
    let lint = item(&scan, "skill:github:example:skills-repo/lint-rules");
    assert_eq!(lint.group.as_deref(), Some("GitHub example/skills-repo"));
    assert_eq!(
        fact(lint, "Origin"),
        Some("https://example.test/example/skills-repo")
    );
    let Intent::Skill(intent) = &lint.intent else {
        panic!()
    };
    assert_eq!(intent.plugin, "canopy-skills-example-skills-repo");

    let skills: Vec<_> = scan
        .items
        .iter()
        .filter(|i| i.kind == ImportItemKind::Skill)
        .collect();
    assert_eq!(
        skills.len(),
        3,
        "built-in, non-skill and badly named folders are left out"
    );
}

#[test]
fn version_1_flat_skill_layout_is_listed() {
    let home = Home::with("flat-skills");
    let scan = home.scan();
    let old = item(&scan, "skill:github:example:old-skills/old-skill");
    assert_eq!(old.group.as_deref(), Some("GitHub example/old-skills"));
    assert_eq!(
        fact(old, "Origin"),
        Some("https://example.test/example/old-skills?***")
    );
    // No lock entry: a source of its own, still importable.
    let orphan = item(&scan, "skill:legacy/orphan-skill");
    let Intent::Skill(intent) = &orphan.intent else {
        panic!()
    };
    // Not a hosted `owner:repo` id, so the name carries a hash of the id.
    assert!(
        intent.plugin.starts_with("canopy-skills-legacy-"),
        "{}",
        intent.plugin
    );
}

// ---- MCP ------------------------------------------------------------------

#[test]
fn mcp_servers_never_carry_a_secret_value() {
    let home = Home::with("current");
    let scan = home.scan();

    let search = item(&scan, "mcp:search-tool/default");
    let Intent::McpServer(intent) = &search.intent else {
        panic!()
    };
    assert_eq!(intent.name, "search-tool");
    assert_eq!(
        search.unavailable.as_deref(),
        Some(
            "passes a credential on the command line; add it in fleet with the secret as an env value"
        )
    );
    let McpSpec::Stdio { command, args, env } = &intent.spec else {
        panic!()
    };
    assert_eq!(command, "npx");
    assert_eq!(
        args,
        &[
            "-y",
            "search-mcp",
            "--port",
            "8080",
            "--token",
            "${FLEET_MCP_SEARCH_TOOL_ARG6}"
        ]
    );
    assert_eq!(env["API_KEY"], SecretSlot::Unset);
    assert_eq!(
        env["REGION"],
        SecretSlot::Unset,
        "every value is withheld, not guessed at"
    );
    assert!(has_note(&search.notes, "API_KEY"));
    assert!(!has_note(&search.notes, "FLEET_MCP_"));

    // Nothing printable anywhere in the scan holds a fixture secret.
    let everything = format!("{scan:#?}");
    for n in 1..=8 {
        let secret = format!("FAKE-SECRET-VALUE-000{n}");
        assert!(!everything.contains(&secret), "{secret} leaked");
    }
    assert!(!everything.contains("eu-west-1"));
}

#[test]
fn http_servers_are_cleaned_and_oauth_is_flagged() {
    let home = Home::with("current");
    let scan = home.scan();

    let docs = item(&scan, "mcp:remote-oauth/default");
    let Intent::McpServer(intent) = &docs.intent else {
        panic!()
    };
    assert!(matches!(&intent.auth, McpAuth::OAuth { .. }));
    assert!(
        matches!(&intent.spec, McpSpec::Http { url, headers } if url == "https://mcp.example.test/docs" && headers.is_empty())
    );
    assert!(docs.notes.iter().any(|n| n.text.contains("OAuth")));
    assert!(docs.selected);

    let work = item(&scan, "mcp:headers-demo/work");
    assert_eq!(work.name, "Headers Demo (Work)");
    let Intent::McpServer(intent) = &work.intent else {
        panic!()
    };
    let McpSpec::Http { url, headers } = &intent.spec else {
        panic!()
    };
    assert_eq!(url, "https://mcp.example.test/v2");
    assert_eq!(
        intent.auth,
        McpAuth::Bearer {
            secret: SecretSlot::Unset
        }
    );
    assert_eq!(headers["X-Team"], SecretSlot::Unset);
    assert!(!headers.contains_key("Authorization"));
    assert!(has_note(&work.notes, "query string"));

    let off = item(&scan, "mcp:headers-demo/off");
    assert!(
        !off.selected,
        "a configuration turned off in Canopy is not pre-selected"
    );
}

#[test]
fn broken_and_missing_server_files_become_notes() {
    let home = Home::with("current");
    let scan = home.scan();
    assert!(has_note(
        &scan.notes,
        "mcp-servers/server-broken.json: is not valid JSON"
    ));
    assert!(has_note(
        &scan.notes,
        "mcp-servers/server-ghost.json: is listed in the index but missing"
    ));
    assert!(
        !scan
            .items
            .iter()
            .any(|i| i.id.as_str().starts_with("mcp:broken"))
    );
    assert!(!scan.items.iter().any(|i| i.id.as_str().contains("..")));
}

// ---- plugins ----------------------------------------------------------------

#[test]
fn github_marketplaces_and_selected_plugins_are_listed() {
    let home = Home::with("current");
    let scan = home.scan();

    let market = item(&scan, "marketplace:example-market");
    assert!(!market.selected, "ingesting a marketplace is always opt-in");
    let Intent::Marketplace(intent) = &market.intent else {
        panic!()
    };
    assert_eq!(
        (intent.url.as_str(), intent.plugins),
        ("https://example.test/org/example-market", 3)
    );
    item(&scan, "marketplace:second-market");
    assert!(!scan.items.iter().any(|i| i.id.as_str().contains("codex-local") && i.kind == ImportItemKind::Marketplace));
    assert!(has_note(&scan.notes, "2 marketplace(s) were not listed"));

    let helper = item(&scan, "plugin:example-market/helper");
    assert!(helper.selected && helper.unavailable.is_none());
    assert_eq!(fact(helper, "Selected"), Some("by default in Alpha App"));
    let Intent::Plugin(intent) = &helper.intent else {
        panic!()
    };
    assert_eq!(
        intent.origin,
        GitOrigin {
            url: "https://example.test/org/example-market".into(),
            rev: None,
            subdir: Some("plugins/helper".into())
        }
    );

    let remote = item(&scan, "plugin:example-market/remote-tool");
    assert_eq!(fact(remote, "Selected"), Some("for every chat"));
    let Intent::Plugin(intent) = &remote.intent else {
        panic!()
    };
    assert_eq!(
        intent.origin,
        GitOrigin {
            url: "https://example.test/org/remote-tool.git".into(),
            rev: Some("v1.2.0".into()),
            subdir: Some("plugins/tool".into())
        }
    );
}

#[test]
fn plugins_without_a_fetchable_source_are_listed_as_unavailable() {
    let home = Home::with("current");
    let scan = home.scan();
    for (id, why) in [
        ("plugin:codex-local/codex-only", "no source fleet can fetch"),
        ("plugin:gone-market/orphan", "not in Canopy's plugin cache"),
        ("plugin:example-market/escapes", "no usable location"),
    ] {
        let plugin = item(&scan, id);
        assert!(
            plugin.unavailable.as_deref().unwrap().contains(why),
            "{id}: {:?}",
            plugin.unavailable
        );
    }
}

#[test]
fn version_1_plugin_cache_is_read() {
    let home = Home::with("cache-v1");
    let scan = home.scan();
    let market = item(&scan, "marketplace:old-market");
    let Intent::Marketplace(intent) = &market.intent else {
        panic!()
    };
    assert_eq!(intent.plugins, 1);
    assert!(
        scan.notes.iter().all(|n| n.level != NoteLevel::Warning),
        "{:#?}",
        scan.notes
    );
}

// ---- versions and layouts -----------------------------------------------------

#[test]
fn formats_from_a_future_version_are_reported_and_skipped() {
    let home = Home::with("future");
    let scan = home.scan();
    for file in [
        "workspaces/index.json",
        "mcp-servers/index.json",
        "plugins-cache.json",
        "skills/skills-lock.json",
    ] {
        assert!(
            has_note(&scan.notes, &format!("{file}: uses format version 9")),
            "{file}: {:#?}",
            scan.notes
        );
    }
    // The skill tree is the truth, so the unreadable lock costs only provenance.
    item(&scan, "skill:custom:app/ok-skill");
    assert_eq!(scan.items.len(), 1);
}

#[test]
fn the_pre_unified_layout_is_recognised_but_not_parsed() {
    let home = Home::with("legacy-layout");
    let installs = CanopySource.detect(&DetectEnv {
        home: Some(home.path().to_path_buf()),
        ..DetectEnv::default()
    });
    assert_eq!(installs.len(), 1);
    assert!(has_note(&installs[0].notes, "older Canopy layout"));
    let scan = home.scan();
    assert!(scan.items.is_empty());
    assert!(has_note(&scan.notes, "Open Canopy once"));
}

#[test]
fn a_directory_that_is_not_canopy_is_an_error() {
    let home = Home::with("not-canopy");
    assert!(matches!(
        CanopySource.scan(&home.root()),
        Err(ScanError::NotAnInstall { .. })
    ));
    assert!(matches!(
        CanopySource.scan(&home.path().join("missing")),
        Err(ScanError::NotADirectory(_))
    ));
}

// ---- detection and determinism -----------------------------------------------

#[test]
fn detection_finds_each_channel_once() {
    let home = Home::with("current");
    home.install("flat-skills", ".canopy-dev");
    home.install("not-canopy", ".canopy-e2e-test");
    home.install("cache-v1", "elsewhere");
    let env = DetectEnv {
        home: Some(home.path().to_path_buf()),
        #[cfg(windows)]
        user_profile: None,
        #[cfg(windows)]
        app_data: None,
        #[cfg(windows)]
        local_app_data: None,
        data_dir_override: Some(home.root()),
        extra_roots: vec![home.path().join("elsewhere"), home.root()],
    };
    let installs = CanopySource.detect(&env);
    let labels: Vec<&str> = installs.iter().map(|i| i.label.as_str()).collect();
    assert_eq!(
        labels,
        [
            "Canopy (CANOPY_DATA_DIR)",
            "Canopy (dev)",
            "Canopy (elsewhere)"
        ],
        "the override names the primary root; duplicates and non-installs are dropped"
    );
    let dev = &installs[1];
    assert_eq!(dev.counts.skills, 2);
    let primary = &installs[0];
    assert_eq!(
        primary.counts.projects, 7,
        "code workspaces in the index, before any filtering"
    );
    assert_eq!(primary.counts.mcp_servers, 6);
    assert_eq!(primary.counts.skills, 4);
    assert_eq!(primary.counts.marketplaces, 2, "the github ones only");
}

#[test]
fn scans_are_deterministic() {
    let home = Home::with("current");
    home.create_current_checkouts();
    let ids = |scan: &SourceScan| {
        scan.items
            .iter()
            .map(|i| i.id.to_string())
            .collect::<Vec<_>>()
    };
    let (first, second) = (home.scan(), home.scan());
    assert_eq!(ids(&first), ids(&second));
    // Grouped by kind in a fixed order, projects first.
    assert_eq!(first.items.first().unwrap().kind, ImportItemKind::Project);
    assert_eq!(first.install.counts.projects, 5);
    assert_eq!(first.install.counts.skills, 3);
    assert_eq!(first.install.counts.mcp_servers, 4);
    assert_eq!(first.install.counts.marketplaces, 2);
    assert_eq!(first.install.counts.plugins, 5);
}
