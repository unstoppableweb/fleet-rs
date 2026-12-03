//! A canned "Import from Canopy" for the demo daemon and the headless
//! screenshots: two installs, and a plan that exercises every kind and every
//! state (new, already in fleet, in conflict, unavailable), a multi-repo
//! workspace, skills from two sources, MCP servers that need the user to set a
//! variable or sign in, and a project with existing worktrees. Applying it
//! fails one project the first time and works the second, so Try again has
//! something to show. Deterministic: no clock, no randomness.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fleet_core::import::{
    ImportCounts, ImportFact, ImportInstall, ImportItem, ImportItemKind, ImportItemResult,
    ImportNote, ImportOptions, ImportOutcome, ImportPlan, ImportReport, ImportSourceKind,
    ImportState, ImportWorktrees,
};

use super::{Mailbox, Update};
use crate::model::{ImportApply, ImportUpdate};

/// How long the demo "looks" and "reads", so the spinners are seen.
const LOOK: Duration = Duration::from_millis(500);
/// How long one demo import step takes.
const STEP: Duration = Duration::from_millis(450);

/// The project the first apply fails.
const FAILS_ONCE: &str = "project:billing-service";

fn fact(label: &str, value: &str) -> ImportFact {
    ImportFact::new(label, value)
}

fn base(id: &str, kind: ImportItemKind, name: &str) -> ImportItem {
    ImportItem {
        id: id.into(),
        kind,
        name: name.to_owned(),
        group: None,
        state: ImportState::New,
        reason: None,
        fleet_ref: None,
        selected: false,
        facts: Vec::new(),
        notes: Vec::new(),
        worktrees: 0,
    }
}

fn project(slug: &str, repo: &str, remote: Option<&str>, own_checkout: bool) -> ImportItem {
    let mut item = base(&format!("project:{slug}"), ImportItemKind::Project, slug);
    item.selected = true;
    item.facts.push(fact("Repository", repo));
    item.facts.push(fact(
        "Storage",
        if own_checkout {
            "Your own checkout"
        } else {
            "Clone kept by Canopy in its data directory"
        },
    ));
    if let Some(url) = remote {
        item.facts.push(fact("Remote", url));
        item.facts.push(fact(
            "Imported as",
            &if own_checkout {
                format!("Mirror of {repo}")
            } else {
                format!("Will clone from {url}")
            },
        ));
    } else {
        item.facts
            .push(fact("Imported as", &format!("Mirror of {repo}")));
    }
    item
}

fn plugin(name: &str, subdir: &str, used: &str) -> ImportItem {
    let mut item = base(
        &format!("plugin:acme-plugins/{name}"),
        ImportItemKind::Plugin,
        name,
    );
    item.group = Some("acme-plugins".to_owned());
    item.selected = true;
    item.facts = vec![
        fact("Marketplace", "acme-plugins"),
        fact("Repository", "https://github.com/acme/agent-plugins.git"),
        fact("Directory", subdir),
        fact("Selected", used),
    ];
    item
}

fn skill(source: &str, origin: Option<&str>, name: &str, description: &str) -> ImportItem {
    let mut item = base(
        &format!("skill:{}/{name}", source.to_lowercase().replace(' ', "-")),
        ImportItemKind::Skill,
        name,
    );
    item.group = Some(source.to_owned());
    item.selected = true;
    item.facts.push(fact("Source", source));
    if let Some(origin) = origin {
        item.facts.push(fact("Origin", origin));
    }
    item.facts.push(fact("Format", "SKILL.md"));
    item.facts.push(fact("Files", "4"));
    item.facts.push(fact("Description", description));
    item
}

fn mcp(name: &str, transport: &str, target: &str) -> ImportItem {
    let mut item = base(&format!("mcp:{name}"), ImportItemKind::McpServer, name);
    item.selected = true;
    item.facts = vec![fact("Transport", transport), fact("Target", target)];
    item
}

fn secrets(variables: &str) -> ImportNote {
    ImportNote::warning(format!(
        "Secrets are never copied. Set {variables} in the environment fleetd runs in; \
         Claude Code expands the ${{NAME}} placeholders from it"
    ))
}

const SIGN_IN: &str = "Signs in with OAuth. Canopy's sign-in is not imported and fleet cannot \
                       sign in to MCP servers yet; this server will ask for authorization";

/// The data roots the demo "finds", plus one per directory the user named.
#[must_use]
pub fn demo_import_installs(extra_roots: &[PathBuf]) -> Vec<ImportInstall> {
    let mut installs = vec![
        ImportInstall {
            source: ImportSourceKind::Canopy,
            root: PathBuf::from("/Users/demo/.canopy"),
            label: "Canopy".to_owned(),
            counts: ImportCounts {
                projects: 7,
                marketplaces: 1,
                plugins: 4,
                skills: 6,
                mcp_servers: 5,
            },
            notes: Vec::new(),
        },
        ImportInstall {
            source: ImportSourceKind::Canopy,
            root: PathBuf::from("/Users/demo/.canopy-dev"),
            label: "Canopy (dev)".to_owned(),
            counts: ImportCounts {
                projects: 1,
                skills: 2,
                ..ImportCounts::default()
            },
            notes: vec![ImportNote::warning(
                "workspaces/old/workspace.json uses a layout from an older Canopy; \
                 its projects are not listed",
            )],
        },
    ];
    installs.extend(extra_roots.iter().map(|root| ImportInstall {
        source: ImportSourceKind::Canopy,
        root: root.clone(),
        label: "Canopy".to_owned(),
        counts: ImportCounts {
            projects: 2,
            skills: 1,
            ..ImportCounts::default()
        },
        notes: Vec::new(),
    }));
    installs
}

/// What reading the first demo install yields.
#[must_use]
pub fn demo_import_plan(install: &ImportInstall) -> ImportPlan {
    let mut items = Vec::new();

    // Projects: ones fleet can take, a multi-repo workspace, one fleet already
    // has, one whose checkout is gone, one that has no remote to follow.
    let mut web = project(
        "fleet-web",
        "/Users/demo/dev/fleet-web",
        Some("git@github.com:acme/fleet-web.git"),
        true,
    );
    web.worktrees = 3;
    items.push(web);
    let mut billing = project(
        "billing-service",
        "/Users/demo/.canopy/clones/billing-service",
        Some("https://github.com/acme/billing-service.git"),
        false,
    );
    billing.worktrees = 1;
    billing.notes.push(ImportNote::info(
        "Canopy keeps this clone in its own data directory, so fleet clones the repository \
         from its remote instead of mirroring that folder",
    ));
    items.push(billing);
    let mut infra = project(
        "infra",
        "/Users/demo/dev/infra",
        Some("git@github.com:acme/infra.git"),
        true,
    );
    infra.state = ImportState::AlreadyImported;
    infra.reason = Some("Already a fleet project (infra)".to_owned());
    infra.fleet_ref = Some("infra".to_owned());
    items.push(infra);
    let mut legacy = project(
        "legacy-mirror",
        "/Users/demo/.canopy/clones/legacy-mirror",
        None,
        false,
    );
    legacy.notes.push(ImportNote::warning(
        "Canopy keeps this clone in its own data directory and it has no remote; fleet mirrors \
         it from there, so it will not follow upstream changes",
    ));
    items.push(legacy);
    for name in ["platform-api", "platform-ui"] {
        let mut repo = project(
            name,
            &format!("/Users/demo/dev/platform/{name}"),
            Some(&format!("git@github.com:acme/{name}.git")),
            true,
        );
        repo.group = Some("platform (multi-repo workspace)".to_owned());
        items.push(repo);
    }
    let mut gone = base(
        "project:scratch-notes",
        ImportItemKind::Project,
        "scratch-notes",
    );
    gone.state = ImportState::Unavailable;
    gone.reason = Some("The checkout no longer exists on disk".to_owned());
    gone.facts
        .push(fact("Repository", "/Users/demo/dev/scratch-notes"));
    items.push(gone);

    // Plugins: the marketplace is never pre-selected.
    let mut market = base(
        "marketplace:acme-plugins",
        ImportItemKind::Marketplace,
        "acme-plugins",
    );
    market.facts = vec![
        fact("Repository", "https://github.com/acme/agent-plugins.git"),
        fact("Plugins", "12"),
    ];
    market.notes.push(ImportNote::info(
        "Adds every plugin of the repository to fleet's catalog",
    ));
    items.push(market);
    items.push(plugin(
        "ud-canopy-data",
        "plugins/ud-canopy-data",
        "In 3 projects",
    ));
    items.push(plugin(
        "ud-perf",
        "plugins/ud-perf",
        "By default for new chats",
    ));
    let mut taken = plugin(
        "ud-internal-mcps",
        "plugins/ud-internal-mcps",
        "In 1 project",
    );
    taken.state = ImportState::Conflict;
    taken.selected = false;
    taken.reason = Some("A different plugin named ud-internal-mcps is already in fleet".to_owned());
    items.push(taken);
    let mut local = base(
        "plugin:internal/legacy-tools",
        ImportItemKind::Plugin,
        "legacy-tools",
    );
    local.group = Some("internal".to_owned());
    local.state = ImportState::Unavailable;
    local.reason = Some(
        "Marketplace `internal` has no source fleet can fetch (provider-local, built-in or curated)"
            .to_owned(),
    );
    local.facts = vec![
        fact("Marketplace", "internal"),
        fact("Selected", "In 1 project"),
    ];
    items.push(local);

    // Skills from two sources, one fleet already has.
    let team = Some("https://github.com/acme/team-skills.git");
    items.push(skill(
        "Team skills",
        team,
        "code-review",
        "Review a diff for correctness and style.",
    ));
    items.push(skill(
        "Team skills",
        team,
        "release-notes",
        "Draft release notes from merged pull requests.",
    ));
    let mut sql = skill(
        "Team skills",
        team,
        "sql-style",
        "House style for SQL migrations.",
    );
    sql.state = ImportState::AlreadyImported;
    sql.reason = Some("Already a fleet skill (canopy-skills:sql-style)".to_owned());
    sql.fleet_ref = Some("canopy-skills:sql-style".to_owned());
    items.push(sql);
    items.push(skill(
        "Personal",
        None,
        "commit-helper",
        "Write commit messages that follow the repository's style.",
    ));
    let mut pr = skill(
        "Personal",
        None,
        "pr-description",
        "Summarise a branch for a pull request.",
    );
    pr.notes.push(ImportNote::info(
        "SKILL.md names it `pull-request-description`; that is the name it has in a plugin",
    ));
    items.push(pr);

    // MCP servers: two need variables, one needs a sign-in, one is plain, one
    // clashes.
    let mut linear = mcp(
        "linear",
        "stdio (local command)",
        "npx -y @linear/mcp-server",
    );
    linear
        .notes
        .push(secrets("FLEET_MCP_LINEAR_API_KEY (API key)"));
    items.push(linear);
    let mut github = mcp("github", "HTTP", "https://api.githubcopilot.com/mcp/");
    github.notes.push(ImportNote::warning(SIGN_IN));
    items.push(github);
    let mut postgres = mcp(
        "postgres",
        "stdio (local command)",
        "npx -y @modelcontextprotocol/server-postgres",
    );
    postgres.notes.push(secrets(
        "FLEET_MCP_POSTGRES_URL (connection string), FLEET_MCP_POSTGRES_PASSWORD (password)",
    ));
    postgres
        .notes
        .push(ImportNote::info("Turned off in Canopy"));
    postgres.selected = false;
    items.push(postgres);
    items.push(mcp(
        "filesystem",
        "stdio (local command)",
        "npx -y @modelcontextprotocol/server-filesystem /Users/demo/dev",
    ));
    let mut sentry = mcp("sentry", "HTTP", "https://mcp.sentry.dev/mcp");
    sentry.state = ImportState::Conflict;
    sentry.selected = false;
    sentry.reason = Some("A different MCP server named sentry is already in fleet".to_owned());
    items.push(sentry);

    let mut counts = ImportCounts::default();
    for item in &items {
        counts.add(item.kind);
    }
    ImportPlan {
        source: install.source,
        install: ImportInstall {
            counts,
            ..install.clone()
        },
        items,
        notes: vec![
            ImportNote::warning(
                "workspaces/3f9c/workspace.json could not be read (unexpected end of file); \
                 that workspace is not listed",
            ),
            ImportNote::info(
                "plugins-cache.json was written by a newer Canopy; read as far as it is understood",
            ),
        ],
        truncated: 0,
    }
}

/// The results of applying `items`, one inner list per step, in the order the
/// client walks them: every item that is not a skill on its own, then all
/// skills together. `fail` makes [`FAILS_ONCE`] fail.
#[must_use]
pub fn demo_import_results(
    items: &[ImportItem],
    options: ImportOptions,
    fail: bool,
) -> Vec<Vec<ImportItemResult>> {
    let result = |item: &ImportItem| {
        if fail && item.id.as_str() == FAILS_ONCE {
            let mut failed = ImportItemResult::new(item, ImportOutcome::Failed);
            failed.message = Some(
                "git clone https://github.com/acme/billing-service.git failed: Permission denied \
                 (publickey). Check that your SSH key or credential helper can reach the remote, \
                 then try again"
                    .to_owned(),
            );
            return failed;
        }
        let mut done = ImportItemResult::new(item, ImportOutcome::Imported);
        if item.kind != ImportItemKind::Skill {
            done.fleet_ref = Some(item.name.clone());
        }
        match item.kind {
            ImportItemKind::McpServer => {
                done.notes = item
                    .notes
                    .iter()
                    .filter(|n| n.level == fleet_core::import::NoteLevel::Warning)
                    .cloned()
                    .collect();
            }
            ImportItemKind::Project if options.attach_worktrees && item.worktrees > 0 => {
                done.worktrees = Some(ImportWorktrees {
                    found: item.worktrees,
                    attached: item.worktrees,
                    already: 0,
                    failed: 0,
                });
            }
            _ => {}
        }
        done
    };
    let mut steps: Vec<Vec<ImportItemResult>> = items
        .iter()
        .filter(|i| i.kind != ImportItemKind::Skill)
        .map(|i| vec![result(i)])
        .collect();
    let skills: Vec<ImportItemResult> = items
        .iter()
        .filter(|i| i.kind == ImportItemKind::Skill)
        .map(result)
        .collect();
    if !skills.is_empty() {
        steps.push(skills);
    }
    steps
}

fn push(mailbox: &Mailbox, generation: u64, update: ImportUpdate) {
    mailbox.push(Update::Import { generation, update });
}

/// Answers a lookup after a moment.
pub(super) async fn detect(mailbox: Arc<Mailbox>, generation: u64, extra_roots: Vec<PathBuf>) {
    tokio::time::sleep(LOOK).await;
    let installs = demo_import_installs(&extra_roots);
    push(&mailbox, generation, ImportUpdate::Detected(Ok(installs)));
}

/// Answers a scan after a moment.
pub(super) async fn scan(mailbox: Arc<Mailbox>, generation: u64, install: ImportInstall) {
    tokio::time::sleep(LOOK).await;
    let plan = demo_import_plan(&install);
    push(&mailbox, generation, ImportUpdate::Scanned(Ok(plan)));
}

/// Applies step by step with a pause between. The project that fails does so
/// once (`fail_once` is spent by the first apply that reaches it).
pub(super) async fn apply(
    mailbox: Arc<Mailbox>,
    generation: u64,
    request: ImportApply,
    fail_once: Arc<AtomicBool>,
) {
    let fail = request.items.iter().any(|i| i.id.as_str() == FAILS_ONCE)
        && fail_once.swap(false, Ordering::Relaxed);
    let mut all = Vec::with_capacity(request.items.len());
    for step in demo_import_results(&request.items, request.options, fail) {
        tokio::time::sleep(STEP).await;
        all.extend(step.iter().cloned());
        push(&mailbox, generation, ImportUpdate::Step(step));
    }
    let report = ImportReport {
        source: request.source,
        dry_run: request.options.dry_run,
        results: all,
    };
    push(&mailbox, generation, ImportUpdate::Applied(report));
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    fn plan() -> ImportPlan {
        demo_import_plan(&demo_import_installs(&[])[0])
    }

    #[test]
    fn the_demo_plan_has_every_kind_and_state() {
        let plan = plan();
        let kinds: HashSet<_> = plan.items.iter().map(|i| i.kind).collect();
        for kind in [
            ImportItemKind::Project,
            ImportItemKind::Marketplace,
            ImportItemKind::Plugin,
            ImportItemKind::Skill,
            ImportItemKind::McpServer,
        ] {
            assert!(kinds.contains(&kind), "{kind:?}");
        }
        let states: HashSet<_> = plan.items.iter().map(|i| i.state).collect();
        assert_eq!(states.len(), 4, "new, imported, conflict, unavailable");
        let ids: HashSet<_> = plan.items.iter().map(|i| &i.id).collect();
        assert_eq!(ids.len(), plan.items.len(), "ids are unique");
        assert!(plan.items.iter().any(|i| i.worktrees > 0));
        assert!(plan.items.iter().any(ImportItem::has_warning));
        let groups: HashSet<_> = plan
            .items
            .iter()
            .filter_map(|i| i.group.as_deref())
            .collect();
        assert!(groups.contains("Team skills") && groups.contains("Personal"));
        assert_eq!(
            plan.install.counts.total(),
            u32::try_from(plan.items.len()).unwrap()
        );
    }

    #[test]
    fn applying_fails_one_project_once_then_works() {
        let plan = plan();
        let chosen: Vec<ImportItem> = plan.items.iter().filter(|i| i.selected).cloned().collect();
        let flat = |fail| -> Vec<ImportItemResult> {
            demo_import_results(&chosen, ImportOptions::default(), fail)
                .into_iter()
                .flatten()
                .collect()
        };
        let first = flat(true);
        assert_eq!(first.len(), chosen.len());
        let failed: Vec<_> = first
            .iter()
            .filter(|r| r.outcome == ImportOutcome::Failed)
            .collect();
        assert_eq!(failed.len(), 1);
        assert!(failed[0].message.is_some());
        assert!(
            flat(false)
                .iter()
                .all(|r| r.outcome == ImportOutcome::Imported)
        );
    }

    #[test]
    fn skills_are_the_last_step_and_worktrees_follow_the_option() {
        let plan = plan();
        let chosen: Vec<ImportItem> = plan.items.iter().filter(|i| i.selected).cloned().collect();
        let attach = ImportOptions {
            attach_worktrees: true,
            dry_run: false,
        };
        let steps = demo_import_results(&chosen, attach, false);
        let last = steps.last().unwrap();
        assert!(last.len() > 1 && last.iter().all(|r| r.kind == ImportItemKind::Skill));
        let web = steps
            .iter()
            .flatten()
            .find(|r| r.id.as_str() == "project:fleet-web")
            .unwrap();
        assert_eq!(web.worktrees.map(|w| w.attached), Some(3));
        let mcp: Vec<_> = steps
            .iter()
            .flatten()
            .filter(|r| r.kind == ImportItemKind::McpServer && !r.notes.is_empty())
            .collect();
        assert!(!mcp.is_empty(), "servers that need setup say so");
    }
}
