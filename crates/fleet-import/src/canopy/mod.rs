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

#[cfg(any(not(windows), test))]
use std::fs;
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use fleet_core::import::{ImportCounts, ImportInstall, ImportNote, ImportSourceKind};
use sha2::{Digest, Sha256};

use self::files::{Loaded, Notes, read_versioned};
use self::model::{McpIndex, WorkspaceIndex, WorkspaceKind};
use crate::source::{DetectEnv, ImportSource, ScanError, SourceItem, SourceScan, WorktreeLabels};

pub use mcp::MAX_WRAPPER_LEDGER_BYTES;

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

/// Windows `AppData` directory names checked under `%APPDATA%` and
/// `%LOCALAPPDATA%` after `%USERPROFILE%` channels, with the label shown.
#[cfg(windows)]
const WINDOWS_APP_DATA_DIRS: &[(&str, &str)] = &[
    ("Canopy", "Canopy"),
    ("Canopy (rc)", "Canopy (rc)"),
    ("Canopy (dev)", "Canopy (dev)"),
    ("Canopy (internal)", "Canopy (internal)"),
    ("Canopy RC", "Canopy (rc)"),
    ("Canopy Dev", "Canopy (dev)"),
    ("Canopy Internal", "Canopy (internal)"),
    ("canopy-rc", "Canopy (rc)"),
    ("canopy-dev", "Canopy (dev)"),
    ("canopy-internal", "Canopy (internal)"),
    ("Unstoppable Code", "Unstoppable Code"),
    ("Unstoppable Code (rc)", "Unstoppable Code (rc)"),
    ("Unstoppable Code (dev)", "Unstoppable Code (dev)"),
    ("Unstoppable Code (internal)", "Unstoppable Code (internal)"),
    ("unstoppable-code", "Unstoppable Code"),
    ("unstoppable-code-rc", "Unstoppable Code (rc)"),
    ("unstoppable-code-dev", "Unstoppable Code (dev)"),
    ("unstoppable-code-internal", "Unstoppable Code (internal)"),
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
        const WATCHED: &[(&str, bool)] = &[
            ("", true),
            ("workspaces", true),
            ("workspaces/index.json", false),
            ("mcp-servers", true),
            ("mcp-servers/index.json", false),
            ("skills", true),
            ("skills/skills-lock.json", false),
            ("plugins-cache.json", false),
            ("preferences.json", false),
        ];
        #[cfg(windows)]
        let root_handle = files::open_dir_no_follow(root).ok()?;
        let mut digest = Sha256::new();
        for &(rel, is_dir) in WATCHED {
            digest.update(rel.as_bytes());
            #[cfg(windows)]
            let meta = if rel.is_empty() {
                root_handle.metadata().ok()
            } else {
                let target = root.join(rel);
                let handle = if is_dir {
                    files::open_dir_no_follow(&target)
                } else {
                    files::open_regular_no_follow(&target)
                };
                match handle {
                    Ok(h) => h.metadata().ok(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(_) => return None,
                }
            };
            #[cfg(not(windows))]
            let meta = {
                let _ = is_dir;
                fs::metadata(root.join(rel)).ok()
            };
            // A missing entry is part of the stamp too.
            if let Some(meta) = meta {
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
        #[cfg(windows)]
        let Ok(root_handle) = files::open_dir_no_follow(root) else {
            return Err(ScanError::NotADirectory(root.to_path_buf()));
        };
        #[cfg(not(windows))]
        if !fs::metadata(root).is_ok_and(|m| m.is_dir()) {
            return Err(ScanError::NotADirectory(root.to_path_buf()));
        }
        if !has_install_data(root) {
            return Err(ScanError::NotAnInstall {
                path: root.to_path_buf(),
                source_name: "Canopy",
            });
        }
        #[cfg(windows)]
        let canonical = fleet_core::win_fs::handle_final_path(&root_handle)
            .unwrap_or_else(|_| root.to_path_buf());
        #[cfg(not(windows))]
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
    #[cfg(windows)]
    {
        install_dirs_windows(env, |_| {})
    }
    #[cfg(not(windows))]
    {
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
            if !fs::metadata(&dir).is_ok_and(|m| m.is_dir()) {
                continue;
            }
            let canonical = fs::canonicalize(&dir).unwrap_or_else(|_| dir.clone());
            if already_seen(&seen, &canonical) {
                continue;
            }
            seen.push(canonical);
            if has_install_data(&dir) {
                installs.push((dir, label));
            }
        }
        installs
    }
}

#[cfg(windows)]
fn install_dirs_windows(
    env: &DetectEnv,
    mut on_child_open: impl FnMut(&str),
) -> Vec<(PathBuf, String)> {
    use fleet_core::win_fs::{
        FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, StableFileId, file_identity,
        handle_final_path, visit_dir_entries,
    };
    use std::collections::HashSet;

    let mut seen_ids: HashSet<StableFileId> = HashSet::new();
    let mut seen_paths: Vec<PathBuf> = Vec::new();
    let mut installs: Vec<(PathBuf, String)> = Vec::new();

    let mut record = |dir: PathBuf, label: String, handle: std::fs::File| {
        if let Ok(id) = file_identity(&handle).and_then(|info| info.stable_id()) {
            if !seen_ids.insert(id) {
                return;
            }
        } else {
            let canonical = handle_final_path(&handle).unwrap_or_else(|_| dir.clone());
            if already_seen(&seen_paths, &canonical) {
                return;
            }
            seen_paths.push(canonical);
        }
        if has_install_data_handle(&handle) {
            installs.push((dir, label));
        }
    };

    if let Some(dir) = &env.data_dir_override
        && let Ok(handle) = files::open_dir_no_follow(dir)
    {
        record(dir.clone(), "Canopy (CANOPY_DATA_DIR)".to_owned(), handle);
    }

    let mut seen_home_ids: HashSet<StableFileId> = HashSet::new();
    let mut seen_home_paths: Vec<PathBuf> = Vec::new();
    let mut seen_appdata_ids: HashSet<StableFileId> = HashSet::new();
    let mut seen_appdata_paths: Vec<PathBuf> = Vec::new();
    let mut scan_base = |base: &Path,
                         table: &[(&str, &str)],
                         seen_base_ids: &mut HashSet<StableFileId>,
                         seen_base_paths: &mut Vec<PathBuf>,
                         on_open: &mut dyn FnMut(&str)| {
        let Ok(base_handle) = files::open_dir_no_follow(base) else {
            return;
        };
        if let Ok(id) = file_identity(&base_handle).and_then(|info| info.stable_id()) {
            if !seen_base_ids.insert(id) {
                return;
            }
        } else {
            let canonical = handle_final_path(&base_handle).unwrap_or_else(|_| base.to_path_buf());
            if already_seen(seen_base_paths, &canonical) {
                return;
            }
            seen_base_paths.push(canonical);
        }
        let mut present: HashSet<String> = HashSet::new();
        if visit_dir_entries(&base_handle, |name, attrs| {
            if (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0
                && (attrs & FILE_ATTRIBUTE_REPARSE_POINT) == 0
                && let Some(text) = name.to_str()
            {
                present.insert(text.to_ascii_lowercase());
            }
            true
        })
        .is_err()
        {
            return;
        }
        for &(name, label) in table {
            if !present.contains(&name.to_ascii_lowercase()) {
                continue;
            }
            on_open(name);
            if let Ok(child) = files::open_child_dir_no_follow(&base_handle, name) {
                record(base.join(name), label.to_owned(), child);
            }
        }
    };

    for base in [&env.home, &env.user_profile].into_iter().flatten() {
        scan_base(
            base,
            CHANNELS,
            &mut seen_home_ids,
            &mut seen_home_paths,
            &mut on_child_open,
        );
    }
    for base in [&env.app_data, &env.local_app_data].into_iter().flatten() {
        scan_base(
            base,
            WINDOWS_APP_DATA_DIRS,
            &mut seen_appdata_ids,
            &mut seen_appdata_paths,
            &mut on_child_open,
        );
    }
    for dir in &env.extra_roots {
        if let Ok(handle) = files::open_dir_no_follow(dir) {
            record(dir.clone(), label_of(dir), handle);
        }
    }
    installs
}

#[cfg(windows)]
fn has_relative_marker(dir: &std::fs::File, rel: &str) -> bool {
    if let Some((parent, file)) = rel.split_once('/') {
        files::open_child_dir_no_follow(dir, parent)
            .and_then(|sub| files::open_child_file_no_follow(&sub, file))
            .is_ok()
    } else {
        files::open_child_file_no_follow(dir, rel).is_ok()
    }
}

#[cfg(windows)]
fn has_install_data_handle(dir: &std::fs::File) -> bool {
    MARKERS
        .iter()
        .any(|marker| has_relative_marker(dir, marker))
        || has_relative_marker(dir, "projects.json")
}

fn already_seen(seen: &[PathBuf], candidate: &Path) -> bool {
    #[cfg(windows)]
    {
        seen.iter()
            .any(|prev| fleet_core::win_fs::path_eq_ci(prev, candidate))
    }
    #[cfg(not(windows))]
    {
        seen.iter().any(|prev| prev == candidate)
    }
}

fn is_marker_file(path: &Path) -> bool {
    #[cfg(windows)]
    {
        files::open_regular_no_follow(path).is_ok()
    }
    #[cfg(not(windows))]
    {
        path.is_file()
    }
}

fn lower(text: Option<&str>) -> String {
    text.unwrap_or_default().to_lowercase()
}

/// Whether `root` has any of the files Canopy keeps.
fn has_install_data(root: &Path) -> bool {
    #[cfg(windows)]
    {
        files::open_dir_no_follow(root).is_ok_and(|handle| has_install_data_handle(&handle))
    }
    #[cfg(not(windows))]
    {
        MARKERS
            .iter()
            .any(|marker| is_marker_file(&root.join(marker)))
            || legacy_layout_note(root).is_some()
    }
}

/// Canopy before its unified layout kept `projects.json` + `projects/`; the
/// importer does not parse that and says how to move on.
fn legacy_layout_note(root: &Path) -> Option<ImportNote> {
    (is_marker_file(&root.join("projects.json"))
        && !is_marker_file(&root.join("workspaces/index.json")))
    .then(|| {
        ImportNote::warning(
            "This is an older Canopy layout (projects.json). Open Canopy once so it migrates \
             to the current layout, then import again",
        )
    })
}

/// The label of a data root from its directory name.
fn label_of(root: &Path) -> String {
    let name = root
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    #[cfg(windows)]
    let matched = CHANNELS
        .iter()
        .chain(WINDOWS_APP_DATA_DIRS)
        .find(|(dir, _)| dir.eq_ignore_ascii_case(name));
    #[cfg(not(windows))]
    let matched = CHANNELS.iter().find(|(dir, _)| *dir == name);
    matched.map_or_else(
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

#[cfg(all(test, windows))]
mod win_tests {
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    use super::*;

    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    fn write_marker(root: &Path) -> std::io::Result<()> {
        fs::create_dir_all(root.join("workspaces"))?;
        fs::write(
            root.join("workspaces/index.json"),
            r#"{"version":1,"workspaces":[]}"#,
        )
    }

    fn create_junction(link: &Path, target: &Path) -> std::io::Result<()> {
        let link = link.to_string_lossy().replace('/', r"\");
        let target = target.to_string_lossy().replace('/', r"\");
        let status = Command::new("cmd.exe")
            .args(["/C", "mklink", "/J", &link, &target])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "mklink /J failed");
        Ok(())
    }

    #[test]
    fn windows_detects_appdata_and_local_appdata_with_precedence_and_dedup() {
        let tmp = tempfile::tempdir().unwrap();
        let (home, app_data, local_app_data, override_dir, extra_dir) = (
            tmp.path().join("home"),
            tmp.path().join("Roaming"),
            tmp.path().join("Local"),
            tmp.path().join("override-root"),
            tmp.path().join("custom-extra"),
        );
        for d in [
            override_dir.clone(),
            home.join(".canopy"),
            app_data.join("Canopy"),
            app_data.join("Canopy (dev)"),
            local_app_data.join("Unstoppable Code"),
            local_app_data.join(".canopy-internal"),
            extra_dir.clone(),
        ] {
            write_marker(&d).unwrap();
        }
        fs::create_dir_all(app_data.join("Canopy (rc)")).unwrap();
        let dup_upper = PathBuf::from(
            app_data
                .join("Canopy")
                .to_string_lossy()
                .to_ascii_uppercase()
                .replace('\\', "/"),
        );
        let env = DetectEnv {
            home: Some(home.clone()),
            user_profile: None,
            app_data: Some(app_data.clone()),
            local_app_data: Some(local_app_data.clone()),
            data_dir_override: Some(override_dir.clone()),
            extra_roots: vec![dup_upper, extra_dir.clone()],
        };
        let got: Vec<(PathBuf, String)> = CanopySource
            .detect(&env)
            .into_iter()
            .map(|i| (i.root, i.label))
            .collect();
        assert_eq!(
            got,
            vec![
                (override_dir, "Canopy (CANOPY_DATA_DIR)".into()),
                (home.join(".canopy"), "Canopy".into()),
                (app_data.join("Canopy"), "Canopy".into()),
                (app_data.join("Canopy (dev)"), "Canopy (dev)".into()),
                (
                    local_app_data.join("Unstoppable Code"),
                    "Unstoppable Code".into()
                ),
                (
                    local_app_data.join(".canopy-internal"),
                    "Canopy (internal)".into()
                ),
                (extra_dir, "Canopy (custom-extra)".into()),
            ]
        );
        assert_eq!(
            CanopySource
                .roots(&DetectEnv {
                    app_data: Some(app_data.clone()),
                    local_app_data: Some(app_data),
                    ..DetectEnv::default()
                })
                .len(),
            2
        );
        assert_eq!(
            CanopySource.roots(&DetectEnv {
                local_app_data: Some(local_app_data.clone()),
                ..DetectEnv::default()
            }),
            vec![
                local_app_data.join("Unstoppable Code"),
                local_app_data.join(".canopy-internal"),
            ]
        );
        assert_eq!(
            CanopySource.roots(&DetectEnv::default()),
            Vec::<PathBuf>::new()
        );
        assert_eq!(label_of(Path::new(r"C:\AppData\Roaming\canopy")), "Canopy");
        assert_eq!(
            label_of(Path::new(r"C:\AppData\Local\.CANOPY-INTERNAL")),
            "Canopy (internal)"
        );
        assert_eq!(
            label_of(Path::new(r"C:\Custom\my-root")),
            "Canopy (my-root)"
        );
    }

    #[test]
    fn windows_rejects_ntfs_junctions_in_discovery_skills_and_mcp_staging() {
        let tmp = tempfile::tempdir().unwrap();
        let real_outside = tmp.path().join("outside-root");
        write_marker(&real_outside).unwrap();
        let app_data = tmp.path().join("Roaming");
        fs::create_dir_all(&app_data).unwrap();
        let linked_root = app_data.join("Canopy");
        create_junction(&linked_root, &real_outside).unwrap();
        assert_eq!(
            CanopySource.roots(&DetectEnv {
                app_data: Some(app_data),
                ..DetectEnv::default()
            }),
            Vec::<PathBuf>::new()
        );
        assert!(matches!(
            CanopySource.scan(&linked_root),
            Err(ScanError::NotADirectory(_))
        ));

        let root = tmp.path().join("root");
        write_marker(&root).unwrap();
        let source = root.join("skills/custom%3Aapp");
        let (plain, outside) = (source.join("plain"), tmp.path().join("outside-skill"));
        fs::create_dir_all(&plain).unwrap();
        fs::write(plain.join("SKILL.md"), "body").unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("SKILL.md"), "body").unwrap();
        create_junction(&plain.join("nested-link"), &outside).unwrap();
        create_junction(&source.join("linked"), &outside).unwrap();

        let scan = CanopySource.scan(&root).unwrap();
        let plain_item = scan.items.iter().find(|i| i.name == "plain").unwrap();
        let linked_item = scan.items.iter().find(|i| i.name == "linked").unwrap();
        assert!(plain_item.unavailable.is_none());
        assert_eq!(
            plain_item
                .facts
                .iter()
                .find(|f| f.label == "Files")
                .map(|f| f.value.as_str()),
            Some("1")
        );
        assert!(
            linked_item
                .unavailable
                .as_deref()
                .is_some_and(|why| why.contains("symbolic link"))
        );

        let staging = tmp.path().join("fleet/imports/canopy");
        let (real_w, out_w) = (
            staging.join("canopy-mcp-real"),
            tmp.path().join("outside-wrapper"),
        );
        fs::create_dir_all(&real_w).unwrap();
        fs::create_dir_all(&out_w).unwrap();
        let ledger = r#"{"version":1,"source":"canopy","items":["mcp:s/c"]}"#;
        fs::write(real_w.join("import.json"), ledger).unwrap();
        fs::write(out_w.join("import.json"), ledger).unwrap();
        create_junction(&staging.join("canopy-mcp-linked"), &out_w).unwrap();
        let migrations = mcp_migrations(&scan, &staging);
        assert_eq!(migrations.len(), 1);
        assert_eq!(migrations[0].name, "canopy-mcp-real");

        let linked_staging = tmp.path().join("linked-staging");
        create_junction(&linked_staging, &staging).unwrap();
        assert_eq!(mcp_migrations(&scan, &linked_staging).len(), 0);

        let skills_junc_root = tmp.path().join("skills-junction-root");
        write_marker(&skills_junc_root).unwrap();
        let ext_skills = tmp.path().join("external-skills");
        fs::create_dir_all(ext_skills.join("custom%3Aapp/leak")).unwrap();
        fs::write(ext_skills.join("custom%3Aapp/leak/SKILL.md"), "body").unwrap();
        create_junction(&skills_junc_root.join("skills"), &ext_skills).unwrap();
        assert_eq!(CanopySource.stamp(&skills_junc_root), None);
        assert_eq!(skills::count(&skills_junc_root), 0);
        let skills_junc_scan = CanopySource.scan(&skills_junc_root).unwrap();
        assert!(
            skills_junc_scan
                .items
                .iter()
                .all(|i| i.kind != fleet_core::import::ImportItemKind::Skill)
        );

        let mcp_junc_root = tmp.path().join("mcp-junction-root");
        write_marker(&mcp_junc_root).unwrap();
        let ext_mcp = tmp.path().join("external-mcp");
        fs::create_dir_all(&ext_mcp).unwrap();
        fs::write(ext_mcp.join("server-leak.json"), "{not json").unwrap();
        create_junction(&mcp_junc_root.join("mcp-servers"), &ext_mcp).unwrap();
        assert_eq!(CanopySource.stamp(&mcp_junc_root), None);
        let mcp_junc_scan = CanopySource.scan(&mcp_junc_root).unwrap();
        assert!(
            mcp_junc_scan
                .items
                .iter()
                .all(|i| i.kind != fleet_core::import::ImportItemKind::McpServer)
        );
        assert!(
            mcp_junc_scan
                .notes
                .iter()
                .all(|n| !n.text.contains("server-leak")),
            "{:?}",
            mcp_junc_scan.notes
        );

        let real_root = tmp.path().join("real-canopy-root");
        write_marker(&real_root).unwrap();
        assert!(CanopySource.stamp(&real_root).is_some());
        assert!(CanopySource.labels_stamp(&real_root).is_some());
        let root_junc = tmp.path().join("root-junc");
        create_junction(&root_junc, &real_root).unwrap();
        assert_eq!(CanopySource.stamp(&root_junc), None);
        assert_eq!(CanopySource.labels_stamp(&root_junc), None);
        let ws_junc_root = tmp.path().join("ws-junc-root");
        fs::create_dir_all(&ws_junc_root).unwrap();
        create_junction(
            &ws_junc_root.join("workspaces"),
            &real_root.join("workspaces"),
        )
        .unwrap();
        assert_eq!(CanopySource.stamp(&ws_junc_root), None);
        assert_eq!(CanopySource.labels_stamp(&ws_junc_root), None);

        for rejected in [
            Path::new(r"\\server\share\canopy"),
            Path::new(r"\\.\C:\canopy"),
            Path::new(r"relative\canopy"),
        ] {
            assert!(!crate::is_valid_local_root(rejected));
            assert!(
                matches!(
                    CanopySource.scan(rejected),
                    Err(ScanError::NotADirectory(_))
                ),
                "{}",
                rejected.display()
            );
            assert_eq!(
                files::open_dir_no_follow(rejected).unwrap_err().kind(),
                std::io::ErrorKind::InvalidInput,
                "{}",
                rejected.display()
            );
            assert_eq!(
                files::open_regular_no_follow(rejected).unwrap_err().kind(),
                std::io::ErrorKind::InvalidInput,
                "{}",
                rejected.display()
            );
        }
        if let Some(unused_drive) = (b'A'..=b'Z')
            .rev()
            .find(|&d| fleet_core::win_fs::ensure_local_drive_letter(d).is_err())
        {
            let non_local = PathBuf::from(format!("{}:\\canopy", char::from(unused_drive)));
            assert!(!crate::is_valid_local_root(&non_local));
            assert_eq!(
                files::local_drive_abs(&non_local).unwrap_err().kind(),
                std::io::ErrorKind::PermissionDenied
            );
            assert_eq!(
                files::open_dir_no_follow(&non_local).unwrap_err().kind(),
                std::io::ErrorKind::PermissionDenied
            );
            assert_eq!(
                files::open_regular_no_follow(&non_local.join("preferences.json"))
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::PermissionDenied
            );
        }
        assert_eq!(
            CanopySource.roots(&DetectEnv {
                extra_roots: vec![
                    PathBuf::from(r"\\server\share\canopy"),
                    PathBuf::from(r"\\.\C:\canopy"),
                ],
                ..DetectEnv::default()
            }),
            Vec::<PathBuf>::new()
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_install_dirs_probes_matching_children_and_deduplicates_by_id() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let app_data = tmp.path().join("roaming");
        let external = tmp.path().join("external-canopy");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(app_data.join("UnrelatedDir")).unwrap();
        let canopy = app_data.join("Canopy");
        write_marker(&canopy).unwrap();
        write_marker(&external).unwrap();
        create_junction(&app_data.join("Canopy Dev"), &external).unwrap();

        let alt_case_canopy = PathBuf::from(canopy.to_string_lossy().to_ascii_uppercase());
        let env = DetectEnv {
            home: Some(home),
            user_profile: None,
            app_data: Some(app_data.clone()),
            local_app_data: Some(app_data),
            data_dir_override: None,
            extra_roots: vec![alt_case_canopy],
        };
        let mut opened = Vec::new();
        let found = install_dirs_windows(&env, |name| opened.push(name.to_owned()));
        assert_eq!(opened, vec!["Canopy".to_owned()]);
        assert_eq!(found, vec![(canopy, "Canopy".to_owned())]);
    }

    #[test]
    fn windows_detect_keeps_home_install_when_userprofile_differs_and_dedups_same_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let git_bash_home = tmp.path().join("msys-home");
        let win_profile = tmp.path().join("win-profile");
        fs::create_dir_all(&git_bash_home).unwrap();
        fs::create_dir_all(&win_profile).unwrap();
        let home_install = git_bash_home.join(".canopy");
        write_marker(&home_install).unwrap();

        let env = DetectEnv::from_lookup(Vec::new(), |name| match name {
            "HOME" => Some(git_bash_home.as_os_str().to_owned()),
            "USERPROFILE" => Some(win_profile.as_os_str().to_owned()),
            _ => None,
        });
        assert_eq!(CanopySource.roots(&env), vec![home_install.clone()]);

        // Same directory under HOME and USERPROFILE (different casing) is listed once.
        let upper_home = git_bash_home.to_string_lossy().to_ascii_uppercase();
        let same_env = DetectEnv::from_lookup(Vec::new(), |name| match name {
            "HOME" => Some(git_bash_home.as_os_str().to_owned()),
            "USERPROFILE" => Some(std::ffi::OsString::from(&upper_home)),
            _ => None,
        });
        assert_eq!(CanopySource.roots(&same_env), vec![home_install.clone()]);

        // Invalid/UNC USERPROFILE does not drop valid HOME, and invalid/UNC HOME does not drop valid USERPROFILE.
        let unc_profile_env = DetectEnv::from_lookup(Vec::new(), |name| match name {
            "HOME" => Some(git_bash_home.as_os_str().to_owned()),
            "USERPROFILE" => Some(std::ffi::OsString::from(r"\\server\share\profile")),
            _ => None,
        });
        assert_eq!(
            CanopySource.roots(&unc_profile_env),
            vec![home_install.clone()]
        );

        let profile_install = win_profile.join(".canopy-dev");
        write_marker(&profile_install).unwrap();
        let both_env = DetectEnv::from_lookup(Vec::new(), |name| match name {
            "HOME" => Some(git_bash_home.as_os_str().to_owned()),
            "USERPROFILE" => Some(win_profile.as_os_str().to_owned()),
            _ => None,
        });
        assert_eq!(
            CanopySource.roots(&both_env),
            vec![home_install, profile_install.clone()]
        );

        let unc_home_env = DetectEnv::from_lookup(Vec::new(), |name| match name {
            "HOME" => Some(std::ffi::OsString::from(r"\\server\share\home")),
            "USERPROFILE" => Some(win_profile.as_os_str().to_owned()),
            _ => None,
        });
        assert_eq!(CanopySource.roots(&unc_home_env), vec![profile_install]);
    }
}
