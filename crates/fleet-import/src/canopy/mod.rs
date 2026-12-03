//! The Canopy reader: `~/.canopy` and its variants as import items.
//!
//! What is read, and from where: code projects from
//! `workspaces/`, standalone skills from `skills/`, MCP servers from
//! `mcp-servers/`, marketplaces and selected plugins from
//! `plugins-cache.json` and the selections in `preferences.json` /
//! `workspace.json`. Nothing outside the data root is opened, the sibling
//! `*-secure` directories (where Canopy keeps encrypted secrets and OAuth
//! tokens) least of all, and nothing is written.

mod credentials;
mod files;
mod labels;
mod mcp;
mod model;
mod plugins;
mod projects;
mod skills;

use std::fs;
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use fleet_core::import::{ImportCounts, ImportInstall, ImportNote, ImportSourceKind};
use sha2::{Digest, Sha256};

use self::files::{Loaded, Notes, read_versioned};
use self::model::{McpIndex, WorkspaceIndex, WorkspaceKind};
use crate::source::{DetectEnv, ImportSource, ScanError, SourceItem, SourceScan, WorktreeLabels};

/// Reads importer-owned `canopy-mcp-*` wrappers from fleet's staging area and
/// pairs each with the authentication metadata from a fresh Canopy scan.
///
/// This is synchronous and read-only. It opens only staging ledgers and their
/// wrapper `.mcp.json` files; symlinked staging paths and files are skipped.
#[must_use]
pub fn mcp_migrations(scan: &SourceScan, staging: &Path) -> Vec<SourceItem> {
    mcp::migrations(scan, staging)
}

/// Data-directory names per release channel, in the order the brands list
/// them (`brands/*/brand.json`, `storage.dataDirNames`), with the label shown.
const CHANNELS: &[(&str, &str)] = &[
    (".canopy", "Canopy"),
    (".canopy-rc", "Canopy (rc)"),
    (".canopy-dev", "Canopy (dev)"),
    (".unstoppable-code", "Unstoppable Code"),
    (".unstoppable-code-rc", "Unstoppable Code (rc)"),
    (".unstoppable-code-dev", "Unstoppable Code (dev)"),
    (".canopy-internal", "Canopy (internal)"),
    (".unstoppable-code-internal", "Unstoppable Code (internal)"),
];

/// Files whose presence marks a directory as holding Canopy data.
const MARKERS: &[&str] = &[
    "workspaces/index.json",
    "skills/skills-lock.json",
    "mcp-servers/index.json",
    "plugins-cache.json",
];

/// The Canopy desktop app and CLI.
#[derive(Debug, Clone, Copy, Default)]
pub struct CanopySource;

impl ImportSource for CanopySource {
    fn kind(&self) -> ImportSourceKind {
        ImportSourceKind::Canopy
    }

    fn detect(&self, env: &DetectEnv) -> Vec<ImportInstall> {
        install_dirs(env)
            .into_iter()
            .map(|(dir, label)| glance(&dir, label))
            .collect()
    }

    fn roots(&self, env: &DetectEnv) -> Vec<PathBuf> {
        install_dirs(env).into_iter().map(|(dir, _)| dir).collect()
    }

    fn worktree_labels(&self, root: &Path) -> WorktreeLabels {
        labels::read(root)
    }

    fn labels_stamp(&self, root: &Path) -> Option<u64> {
        labels::stamp(root)
    }

    fn stamp(&self, root: &Path) -> Option<u64> {
        /// What the structure of a root comes from.
        const WATCHED: &[&str] = &[
            "",
            "workspaces",
            "workspaces/index.json",
            "mcp-servers",
            "mcp-servers/index.json",
            "skills",
            "skills/skills-lock.json",
            "plugins-cache.json",
            "preferences.json",
        ];
        let mut digest = Sha256::new();
        for rel in WATCHED {
            digest.update(rel.as_bytes());
            // A missing entry is part of the stamp too.
            if let Ok(meta) = fs::metadata(root.join(rel)) {
                digest.update(meta.len().to_le_bytes());
                let modified = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map_or(0, |d| d.as_nanos());
                digest.update(modified.to_le_bytes());
            }
        }
        let bytes = digest.finalize();
        Some(u64::from_le_bytes(bytes[..8].try_into().ok()?))
    }

    fn scan(&self, root: &Path) -> Result<SourceScan, ScanError> {
        if !fs::metadata(root).is_ok_and(|m| m.is_dir()) {
            return Err(ScanError::NotADirectory(root.to_path_buf()));
        }
        if !has_install_data(root) {
            return Err(ScanError::NotAnInstall {
                path: root.to_path_buf(),
                source_name: "Canopy",
            });
        }
        let canonical = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
        let mut notes = Notes::default();
        let projects = projects::scan(root, &canonical, &mut notes);
        let mut items: Vec<SourceItem> = projects.items;
        items.extend(plugins::scan(root, projects.selections, &mut notes).items);
        items.extend(skills::scan(root, &mut notes));
        items.extend(mcp::scan(root, &mut notes));
        items.sort_by(|a, b| {
            (
                a.kind,
                lower(a.group.as_deref()),
                a.name.to_lowercase(),
                &a.id,
            )
                .cmp(&(
                    b.kind,
                    lower(b.group.as_deref()),
                    b.name.to_lowercase(),
                    &b.id,
                ))
        });
        let mut counts = ImportCounts::default();
        for item in &items {
            counts.add(item.kind);
        }
        // The scan's problems live in the plan's notes; the install keeps only
        // what detection said, so nothing is reported twice.
        let install = ImportInstall {
            source: ImportSourceKind::Canopy,
            root: root.to_path_buf(),
            label: label_of(root),
            counts,
            notes: Vec::new(),
        };
        let layout = legacy_layout_note(root);
        let notes: Vec<ImportNote> = layout.into_iter().chain(notes.into_vec()).collect();
        Ok(SourceScan {
            install,
            items,
            notes,
        })
    }
}

/// The directories of `env` that hold Canopy data, each with its label, once
/// per real directory.
fn install_dirs(env: &DetectEnv) -> Vec<(PathBuf, String)> {
    let mut candidates: Vec<(PathBuf, String)> = Vec::new();
    if let Some(dir) = &env.data_dir_override {
        candidates.push((dir.clone(), "Canopy (CANOPY_DATA_DIR)".to_owned()));
    }
    if let Some(home) = &env.home {
        candidates.extend(
            CHANNELS
                .iter()
                .map(|(name, label)| (home.join(name), (*label).to_owned())),
        );
    }
    candidates.extend(
        env.extra_roots
            .iter()
            .map(|dir| (dir.clone(), label_of(dir))),
    );
    let mut seen: Vec<PathBuf> = Vec::new();
    let mut installs = Vec::new();
    for (dir, label) in candidates {
        let canonical = fs::canonicalize(&dir).unwrap_or_else(|_| dir.clone());
        if seen.contains(&canonical) || !fs::metadata(&dir).is_ok_and(|m| m.is_dir()) {
            continue;
        }
        seen.push(canonical);
        if has_install_data(&dir) {
            installs.push((dir, label));
        }
    }
    installs
}

fn lower(text: Option<&str>) -> String {
    text.unwrap_or_default().to_lowercase()
}

/// Whether `root` has any of the files Canopy keeps.
fn has_install_data(root: &Path) -> bool {
    MARKERS.iter().any(|marker| root.join(marker).is_file()) || legacy_layout_note(root).is_some()
}

/// Canopy before its unified layout kept `projects.json` + `projects/`; the
/// importer does not parse that and says how to move on.
fn legacy_layout_note(root: &Path) -> Option<ImportNote> {
    (root.join("projects.json").is_file() && !root.join("workspaces/index.json").is_file()).then(
        || {
            ImportNote::warning(
                "This is an older Canopy layout (projects.json). Open Canopy once so it migrates \
                 to the current layout, then import again",
            )
        },
    )
}

/// The label of a data root from its directory name.
fn label_of(root: &Path) -> String {
    let name = root
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    CHANNELS.iter().find(|(dir, _)| *dir == name).map_or_else(
        || {
            format!(
                "Canopy ({})",
                if name.is_empty() {
                    "custom location"
                } else {
                    name
                }
            )
        },
        |(_, label)| (*label).to_owned(),
    )
}

/// A cheap look at a root for detection: counts from index files only.
fn glance(root: &Path, label: String) -> ImportInstall {
    let mut notes = Notes::default();
    let mut counts = ImportCounts::default();
    if let Loaded::Found(index) = read_versioned::<WorkspaceIndex>(
        &root.join("workspaces/index.json"),
        "workspaces/index.json",
        &[1],
        &mut notes,
    ) {
        let code = index
            .workspaces
            .iter()
            .filter(|w| matches!(w.kind, WorkspaceKind::SingleRepo | WorkspaceKind::MultiRepo))
            .count();
        counts.projects = u32::try_from(code).unwrap_or(u32::MAX);
    }
    if let Loaded::Found(index) = read_versioned::<McpIndex>(
        &root.join("mcp-servers/index.json"),
        "mcp-servers/index.json",
        &[1],
        &mut notes,
    ) {
        counts.mcp_servers = u32::try_from(index.servers.len()).unwrap_or(u32::MAX);
    }
    counts.skills = u32::try_from(skills::count(root)).unwrap_or(u32::MAX);
    counts.marketplaces =
        u32::try_from(plugins::count_marketplaces(root, &mut notes)).unwrap_or(u32::MAX);
    let layout = legacy_layout_note(root);
    ImportInstall {
        source: ImportSourceKind::Canopy,
        root: root.to_path_buf(),
        label,
        counts,
        notes: layout.into_iter().chain(notes.into_vec()).collect(),
    }
}

/// First eight hex digits of the SHA-256 of `text`: a short stable suffix for
/// names that would otherwise be empty or collide.
fn short_hash(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    HEXLOWER.encode(&digest[..4])
}
