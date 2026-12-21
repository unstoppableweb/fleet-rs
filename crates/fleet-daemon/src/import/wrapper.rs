//! Local plugins that wrap standalone skills, which have no catalog of their own.
//!
//! fleet's catalog holds plugins. A Canopy skill that is not in a plugin has
//! to be put in one to be used: a *wrapper plugin* under
//! `$FLEET_HOME/imports/<source>/<plugin>/`:
//!
//! ```text
//! imports/canopy/<plugin>/plugin/           the plugin, as `fleet plugin add` would read it
//!   .claude-plugin/plugin.json
//!   skills/<name>/SKILL.md ...              copied from the source, byte for byte
//! imports/canopy/<plugin>/import.json       which items it holds (the importer's ledger)
//! ```
//!
//! The directory is ordinary data the user can read, edit and `fleet plugin
//! add` again; the catalog entry's source is the `plugin/` path, so
//! `fleet plugin list` shows where it came from. Nothing here references the
//! other tool's files: skills are copied in.
//!
//! The ledger (`import.json`) is how a re-run knows an item was imported
//! without trusting names: an item is *already imported* when a ledger lists it
//! and the catalog still has the plugin.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use fleet_plugins::{FileMap, ReadDirOptions, read_dir};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// Directory name of staged imports under `$FLEET_HOME`.
const IMPORTS: &str = "imports";
/// File name of the ledger beside a wrapper plugin's tree.
const LEDGER: &str = "import.json";
/// Upper byte limit when reading a staging ledger (`1 MiB`).
const MAX_LEDGER_BYTES: u64 = 1024 * 1024;
/// Directory name of the plugin tree inside its wrapper directory.
const TREE: &str = "plugin";
/// Prefix of scratch directories, removed on the next staging.
const SCRATCH: &str = ".tmp-";

/// What `import.json` holds.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Ledger {
    version: u32,
    source: String,
    items: BTreeSet<String>,
}

/// Where wrapper plugins of one source live (`$FLEET_HOME/imports/<source>`).
#[must_use]
pub(super) fn source_dir(home: &Path, source: &str) -> PathBuf {
    home.join(IMPORTS).join(source)
}

fn read_regular_file_bounded(file: fs::File, max_bytes: u64) -> io::Result<Vec<u8>> {
    use std::io::Read as _;

    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger is not a regular file",
        ));
    }
    if meta.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger exceeds size limit",
        ));
    }
    let mut bytes = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if !u64::try_from(bytes.len()).is_ok_and(|n| n <= max_bytes) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger exceeds size limit",
        ));
    }
    Ok(bytes)
}

#[cfg(unix)]
fn open_dir_no_follow(path: &Path) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, open};

    open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(fs::File::from)
    .map_err(io::Error::from)
}

#[cfg(unix)]
fn open_child_dir_no_follow(dir: &fs::File, name: &str) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, openat};

    openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(fs::File::from)
    .map_err(io::Error::from)
}

#[cfg(unix)]
fn open_child_file_no_follow(dir: &fs::File, name: &str) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, openat};

    openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(fs::File::from)
    .map_err(io::Error::from)
}

#[cfg(unix)]
fn list_child_dir_names(dir: &fs::File) -> io::Result<Vec<String>> {
    use rustix::fs::{Dir, FileType};

    let mut names = Vec::new();
    for entry in Dir::read_from(dir).map_err(io::Error::from)? {
        let entry = entry.map_err(io::Error::from)?;
        if !matches!(entry.file_type(), FileType::Directory | FileType::Unknown) {
            continue;
        }
        if let Ok(name) = entry.file_name().to_str()
            && name != "."
            && name != ".."
        {
            names.push(name.to_owned());
        }
    }
    Ok(names)
}

#[cfg(windows)]
fn open_dir_no_follow(path: &Path) -> io::Result<fs::File> {
    let abs = std::path::absolute(path)?;
    let dir = fleet_core::win_fs::open_dir_walk_no_follow(&abs)?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&dir)?;
    Ok(dir)
}

#[cfg(windows)]
fn open_child_dir_no_follow(dir: &fs::File, name: &str) -> io::Result<fs::File> {
    use std::ffi::OsStr;

    let child = fleet_core::win_fs::open_child_no_follow(
        dir,
        OsStr::new(name),
        fleet_core::win_fs::DIR_READ_ACCESS,
        fleet_core::win_fs::SHARE_ALL,
        fleet_core::win_fs::ChildDisposition::OpenExisting,
        fleet_core::win_fs::ChildKind::Directory,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&child)?;
    Ok(child)
}

#[cfg(windows)]
fn open_child_file_no_follow(dir: &fs::File, name: &str) -> io::Result<fs::File> {
    use std::ffi::OsStr;

    let file = fleet_core::win_fs::open_child_no_follow(
        dir,
        OsStr::new(name),
        fleet_core::win_fs::FILE_GENERIC_READ,
        fleet_core::win_fs::SHARE_ALL,
        fleet_core::win_fs::ChildDisposition::OpenExisting,
        fleet_core::win_fs::ChildKind::File,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&file)?;
    let id = fleet_core::win_fs::file_identity(&file)?;
    if id.is_dir() || id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger is not a regular file",
        ));
    }
    Ok(file)
}

#[cfg(windows)]
fn list_child_dir_names(dir: &fs::File) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    fleet_core::win_fs::visit_dir_entries(dir, |name, _attrs| {
        if let Some(text) = name.to_str()
            && text != "."
            && text != ".."
        {
            names.push(text.to_owned());
        }
        true
    })?;
    Ok(names)
}

#[cfg(any(unix, windows))]
fn read_ledger_in_open_dir(wrapper: &fs::File) -> io::Result<Vec<u8>> {
    let file = open_child_file_no_follow(wrapper, LEDGER)?;
    read_regular_file_bounded(file, MAX_LEDGER_BYTES)
}

fn read_ledger_bytes(wrapper: &Path) -> io::Result<Vec<u8>> {
    #[cfg(any(unix, windows))]
    {
        let dir = open_dir_no_follow(wrapper)?;
        read_ledger_in_open_dir(&dir)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let dir_meta = fs::symlink_metadata(wrapper)?;
        if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "staging wrapper is not a directory",
            ));
        }
        let path = wrapper.join(LEDGER);
        if fs::symlink_metadata(&path)?.file_type().is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "staging ledger is a symbolic link",
            ));
        }
        read_regular_file_bounded(fs::File::open(&path)?, MAX_LEDGER_BYTES)
    }
}

#[cfg(any(unix, windows))]
fn read_ledgers_in_open_dir(source_dir: &fs::File) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let Ok(plugins) = list_child_dir_names(source_dir) else {
        return out;
    };
    for plugin in plugins {
        let Ok(wrapper) = open_child_dir_no_follow(source_dir, &plugin) else {
            continue;
        };
        let Ok(bytes) = read_ledger_in_open_dir(&wrapper) else {
            continue;
        };
        if let Ok(ledger) = serde_json::from_slice::<Ledger>(&bytes) {
            for item in ledger.items {
                out.insert(item, plugin.clone());
            }
        }
    }
    out
}

/// `item id -> wrapper plugin` for every ledger under `<home>/imports/<source>`.
#[must_use]
pub(super) fn read_ledgers_in_home(home: &Path, source: &str) -> HashMap<String, String> {
    #[cfg(any(unix, windows))]
    {
        let Ok(home_dir) = open_dir_no_follow(home) else {
            return HashMap::new();
        };
        let Ok(imports_dir) = open_child_dir_no_follow(&home_dir, IMPORTS) else {
            return HashMap::new();
        };
        let Ok(source_dir) = open_child_dir_no_follow(&imports_dir, source) else {
            return HashMap::new();
        };
        read_ledgers_in_open_dir(&source_dir)
    }
    #[cfg(not(any(unix, windows)))]
    {
        read_ledgers(&source_dir(home, source))
    }
}

/// `item id -> wrapper plugin` for every ledger under `source_dir`.
#[must_use]
#[cfg(any(test, not(any(unix, windows))))]
pub(super) fn read_ledgers(source_dir: &Path) -> HashMap<String, String> {
    #[cfg(any(unix, windows))]
    {
        let Ok(dir) = open_dir_no_follow(source_dir) else {
            return HashMap::new();
        };
        read_ledgers_in_open_dir(&dir)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let mut out = HashMap::new();
        let Ok(meta) = fs::symlink_metadata(source_dir) else {
            return out;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return out;
        }
        let Ok(entries) = fs::read_dir(source_dir) else {
            return out;
        };
        for entry in entries.filter_map(Result::ok) {
            let Some(plugin) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Ok(bytes) = read_ledger_bytes(&entry.path()) else {
                continue;
            };
            if let Ok(ledger) = serde_json::from_slice::<Ledger>(&bytes) {
                for item in ledger.items {
                    out.insert(item, plugin.clone());
                }
            }
        }
        out
    }
}

/// Names of the wrapper plugins that have a directory.
#[must_use]
#[cfg(test)]
pub(super) fn staged_plugins(source_dir: &Path) -> BTreeSet<String> {
    fs::read_dir(source_dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|e| e.path().join(TREE).is_dir())
        .filter_map(|e| e.file_name().into_string().ok())
        .collect()
}

/// One skill to put in a wrapper plugin.
#[derive(Debug, Clone)]
pub(super) struct SkillInput {
    /// Ledger id of the import item.
    pub(super) item: String,
    /// Directory name under `skills/`.
    pub(super) skill: String,
    /// The skill's directory in the other tool.
    pub(super) dir: PathBuf,
}

/// What staging a group of skills did, per input, in input order.
#[derive(Debug)]
pub(super) struct Staged {
    /// The wrapper plugin's tree (ingest this).
    pub(super) tree: PathBuf,
    /// `Ok` when the skill is in the tree.
    pub(super) results: Vec<Result<(), String>>,
}

/// Puts `skills` into the wrapper plugin `plugin`, creating it if need be and
/// keeping the skills that are already there. A skill that cannot be read
/// (a symbolic link, a file over the size cap) fails alone. `seed` is the
/// catalog's copy of the plugin, used only when the tree is gone.
pub(super) fn stage_skills(
    source_dir: &Path,
    plugin: &str,
    description: &str,
    skills: &[SkillInput],
    seed: Option<FileMap>,
) -> Result<Staged, String> {
    let wrapper = source_dir.join(plugin);
    let tree = wrapper.join(TREE);
    fs::create_dir_all(&wrapper).map_err(io_text("creating the wrapper directory"))?;
    sweep_scratch(&wrapper);
    if !tree.is_dir()
        && let Some(files) = seed
    {
        write_tree(&wrapper, &tree, &files).map_err(io_text("restoring the plugin"))?;
    }
    write_manifest(&tree, plugin, description).map_err(io_text("writing the manifest"))?;
    let mut results = Vec::with_capacity(skills.len());
    let mut ledger = read_ledger(&wrapper);
    for skill in skills {
        let outcome = copy_skill(&wrapper, &tree, skill);
        if outcome.is_ok() {
            ledger.items.insert(skill.item.clone());
        }
        results.push(outcome);
    }
    write_ledger(&wrapper, &ledger).map_err(io_text("writing the ledger"))?;
    Ok(Staged { tree, results })
}

fn io_text(what: &'static str) -> impl FnOnce(io::Error) -> String {
    move |e| format!("{what}: {} ({})", e.kind(), e)
}

fn manifest_json(plugin: &str, description: &str) -> String {
    let mut text = serde_json::to_string_pretty(&json!({
        "name": plugin,
        "description": description,
    }))
    .unwrap_or_default();
    text.push('\n');
    text
}

fn write_manifest(tree: &Path, plugin: &str, description: &str) -> io::Result<()> {
    let dir = tree.join(".claude-plugin");
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("plugin.json"), manifest_json(plugin, description))
}

/// Copies one skill directory into `tree/skills/<skill>`, replacing it.
fn copy_skill(wrapper: &Path, tree: &Path, skill: &SkillInput) -> Result<(), String> {
    // The folder itself must not be a link either (links inside it are
    // refused by the reader), or the copy would follow it out of the source.
    if fs::symlink_metadata(&skill.dir).is_ok_and(|m| m.file_type().is_symlink()) {
        return Err("the skill folder is a symbolic link".to_owned());
    }
    let files = read_dir(&skill.dir, &ReadDirOptions::default())
        .map_err(|e| format!("reading the skill: {e}"))?;
    if !files.keys().any(|p| p.as_str() == "SKILL.md") {
        return Err("the folder has no SKILL.md".to_owned());
    }
    let scratch = wrapper.join(format!("{SCRATCH}{}", uuid::Uuid::now_v7()));
    let result = (|| {
        for (rel, bytes) in &files {
            let target = scratch.join(rel.as_str());
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&target, bytes)?;
        }
        let dest = tree.join("skills").join(&skill.skill);
        fs::create_dir_all(tree.join("skills"))?;
        remove_if_present(&dest)?;
        fs::rename(&scratch, &dest)
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&scratch);
    }
    result.map_err(io_text("copying the skill"))
}

/// Writes `files` as the tree at `tree`, replacing what is there, through a
/// scratch directory beside it.
fn write_tree(wrapper: &Path, tree: &Path, files: &FileMap) -> io::Result<()> {
    let scratch = wrapper.join(format!("{SCRATCH}{}", uuid::Uuid::now_v7()));
    let built = (|| {
        fs::create_dir_all(&scratch)?;
        for (rel, bytes) in files {
            let target = scratch.join(rel.as_str());
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&target, bytes)?;
        }
        remove_if_present(tree)?;
        fs::rename(&scratch, tree)
    })();
    if built.is_err() {
        let _ = fs::remove_dir_all(&scratch);
    }
    built
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Removes scratch directories a crashed staging left behind.
fn sweep_scratch(wrapper: &Path) {
    for entry in fs::read_dir(wrapper)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
    {
        if entry.file_name().to_string_lossy().starts_with(SCRATCH) {
            let _ = fs::remove_dir_all(entry.path()).or_else(|_| fs::remove_file(entry.path()));
        }
    }
}

fn read_ledger(wrapper: &Path) -> Ledger {
    let mut ledger: Ledger = read_ledger_bytes(wrapper)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default();
    ledger.version = 1;
    "canopy".clone_into(&mut ledger.source);
    ledger
}

fn write_ledger(wrapper: &Path, ledger: &Ledger) -> io::Result<()> {
    let mut text = serde_json::to_string_pretty(ledger).map_err(io::Error::other)?;
    text.push('\n');
    let scratch = wrapper.join(format!("{SCRATCH}ledger"));
    fs::write(&scratch, text)?;
    fs::rename(&scratch, wrapper.join(LEDGER))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// Skill directory names under a staged tree.
    fn staged_skill_names(tree: &Path) -> BTreeMap<String, usize> {
        fs::read_dir(tree.join("skills"))
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| {
                (
                    e.file_name().into_string().unwrap(),
                    fs::read_dir(e.path()).unwrap().count(),
                )
            })
            .collect()
    }

    fn skill_dir(root: &Path, name: &str, files: &[(&str, &str)]) -> PathBuf {
        let dir = root.join("src").join(name);
        for (rel, text) in files {
            let path = dir.join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, text).unwrap();
        }
        dir
    }

    fn input(dir: PathBuf, name: &str) -> SkillInput {
        SkillInput {
            item: format!("skill:custom:app/{name}"),
            skill: name.to_owned(),
            dir,
        }
    }

    #[test]
    fn skills_accumulate_in_one_tree_and_restaging_is_idempotent() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let a = skill_dir(
            tmp.path(),
            "a",
            &[("SKILL.md", "---\nname: a\n---\n"), ("refs/x.md", "x")],
        );
        let b = skill_dir(tmp.path(), "b", &[("SKILL.md", "---\nname: b\n---\n")]);

        let first = stage_skills(&sources, "wrap", "d", &[input(a.clone(), "a")], None).unwrap();
        assert!(first.results[0].is_ok());
        let second =
            stage_skills(&sources, "wrap", "d", &[input(b, "b"), input(a, "a")], None).unwrap();
        assert!(second.results.iter().all(Result::is_ok));
        assert_eq!(
            staged_skill_names(&second.tree).keys().collect::<Vec<_>>(),
            ["a", "b"],
            "the earlier skill is kept"
        );
        assert!(second.tree.join("skills/a/refs/x.md").is_file());
        let ledgers = read_ledgers(&sources);
        assert_eq!(ledgers["skill:custom:app/a"], "wrap");
        assert_eq!(ledgers["skill:custom:app/b"], "wrap");
        assert_eq!(
            staged_plugins(&sources),
            BTreeSet::from(["wrap".to_owned()])
        );
        // No scratch directories survive.
        let leftovers = fs::read_dir(sources.join("wrap"))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with(SCRATCH))
            .count();
        assert_eq!(leftovers, 0);
    }

    #[test]
    fn a_bad_skill_fails_alone() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let good = skill_dir(tmp.path(), "good", &[("SKILL.md", "ok")]);
        let empty = skill_dir(tmp.path(), "empty", &[("notes.md", "no skill file")]);
        let missing = tmp.path().join("src/missing");
        let staged = stage_skills(
            &sources,
            "wrap",
            "d",
            &[
                input(empty, "empty"),
                input(missing, "missing"),
                input(good, "good"),
            ],
            None,
        )
        .unwrap();
        assert!(
            staged.results[0]
                .as_ref()
                .unwrap_err()
                .contains("no SKILL.md")
        );
        assert!(staged.results[1].is_err());
        assert!(staged.results[2].is_ok());
        let ledgers = read_ledgers(&sources);
        assert!(
            ledgers.contains_key("skill:custom:app/good")
                && !ledgers.contains_key("skill:custom:app/empty")
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symbolic_link_in_a_skill_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = skill_dir(tmp.path(), "linked", &[("SKILL.md", "ok")]);
        std::os::unix::fs::symlink("/etc/hosts", dir.join("hosts")).unwrap();
        let staged = stage_skills(
            &source_dir(tmp.path(), "canopy"),
            "wrap",
            "d",
            &[input(dir, "linked")],
            None,
        )
        .unwrap();
        assert!(staged.results[0].is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_skill_folder_that_is_a_symbolic_link_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let real = skill_dir(tmp.path(), "real", &[("SKILL.md", "ok")]);
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let staged = stage_skills(
            &source_dir(tmp.path(), "canopy"),
            "wrap",
            "d",
            &[input(link, "link")],
            None,
        )
        .unwrap();
        assert!(
            staged.results[0]
                .as_ref()
                .unwrap_err()
                .contains("symbolic link")
        );
    }

    #[test]
    fn a_lost_tree_is_restored_from_the_catalog_copy() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let mut seed = FileMap::new();
        seed.insert(
            fleet_plugins::RelPath::new("skills/kept/SKILL.md").unwrap(),
            "kept".into(),
        );
        let dir = skill_dir(tmp.path(), "new", &[("SKILL.md", "new")]);
        let staged = stage_skills(&sources, "wrap", "d", &[input(dir, "new")], Some(seed)).unwrap();
        assert_eq!(
            staged_skill_names(&staged.tree).keys().collect::<Vec<_>>(),
            ["kept", "new"]
        );
    }

    fn padded_ledger(item: &str, total_bytes: usize) -> Vec<u8> {
        let mut bytes = serde_json::to_vec(&Ledger {
            version: 1,
            source: "canopy".to_owned(),
            items: BTreeSet::from([item.to_owned()]),
        })
        .unwrap();
        assert!(bytes.len() <= total_bytes);
        bytes.resize(total_bytes, b' ');
        bytes
    }

    #[test]
    fn staging_ledger_accepts_up_to_cap_and_rejects_oversized_or_non_regular() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let exact_dir = sources.join("exact");
        fs::create_dir_all(&exact_dir).unwrap();
        fs::write(
            exact_dir.join(LEDGER),
            padded_ledger("skill:custom:app/exact", cap),
        )
        .unwrap();

        let over_dir = sources.join("oversized");
        fs::create_dir_all(&over_dir).unwrap();
        fs::write(
            over_dir.join(LEDGER),
            padded_ledger("skill:custom:app/over", cap + 1),
        )
        .unwrap();

        let missing_dir = sources.join("missing");
        fs::create_dir_all(&missing_dir).unwrap();

        let dir_ledger = sources.join("dir-ledger");
        fs::create_dir_all(dir_ledger.join(LEDGER)).unwrap();

        assert_eq!(read_ledger_bytes(&exact_dir).unwrap().len(), cap);
        assert_eq!(
            read_ledger_bytes(&over_dir).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            read_ledger_bytes(&missing_dir).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(read_ledger_bytes(&dir_ledger).is_err());

        assert!(read_ledger(&over_dir).items.is_empty());
        assert!(read_ledger(&missing_dir).items.is_empty());

        let ledgers = read_ledgers_in_home(tmp.path(), "canopy");
        assert_eq!(ledgers.len(), 1);
        assert_eq!(ledgers["skill:custom:app/exact"], "exact");
        assert!(!ledgers.contains_key("skill:custom:app/over"));
    }

    #[cfg(unix)]
    #[test]
    fn staging_ledger_refuses_symlinks_across_staging_hierarchy() {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        fs::create_dir_all(outside.join("ext-wrap")).unwrap();
        let ext_ledger = outside.join("ext-wrap").join(LEDGER);
        fs::write(&ext_ledger, padded_ledger("skill:custom:app/ext", 128)).unwrap();

        // File symlink at import.json inside a real wrapper directory.
        let home_a = tmp.path().join("home-a");
        let wrap_a = source_dir(&home_a, "canopy").join("wrap-a");
        fs::create_dir_all(&wrap_a).unwrap();
        std::os::unix::fs::symlink(&ext_ledger, wrap_a.join(LEDGER)).unwrap();
        assert!(read_ledger_bytes(&wrap_a).is_err());
        assert!(read_ledger(&wrap_a).items.is_empty());
        assert!(read_ledgers_in_home(&home_a, "canopy").is_empty());

        // Directory symlink at the wrapper plugin directory.
        let home_b = tmp.path().join("home-b");
        let src_b = source_dir(&home_b, "canopy");
        fs::create_dir_all(&src_b).unwrap();
        std::os::unix::fs::symlink(outside.join("ext-wrap"), src_b.join("linked")).unwrap();
        assert!(read_ledger_bytes(&src_b.join("linked")).is_err());
        assert!(read_ledgers_in_home(&home_b, "canopy").is_empty());

        // Directory symlink at <home>/imports/canopy.
        let home_c = tmp.path().join("home-c");
        fs::create_dir_all(home_c.join(IMPORTS)).unwrap();
        std::os::unix::fs::symlink(&outside, source_dir(&home_c, "canopy")).unwrap();
        assert!(read_ledgers_in_home(&home_c, "canopy").is_empty());

        // Directory symlink at <home>/imports.
        let home_d = tmp.path().join("home-d");
        let outside_imports = tmp.path().join("outside-imports");
        fs::create_dir_all(outside_imports.join("canopy").join("ext-wrap")).unwrap();
        fs::write(
            outside_imports.join("canopy").join("ext-wrap").join(LEDGER),
            padded_ledger("skill:custom:app/ext", 128),
        )
        .unwrap();
        fs::create_dir_all(&home_d).unwrap();
        std::os::unix::fs::symlink(&outside_imports, home_d.join(IMPORTS)).unwrap();
        assert!(read_ledgers_in_home(&home_d, "canopy").is_empty());
    }

    #[cfg(windows)]
    #[test]
    fn staging_ledger_refuses_junctions_and_reparse_points() {
        fn create_junction(link: &Path, target: &Path) {
            let status = std::os::windows::process::CommandExt::creation_flags(
                std::process::Command::new("cmd.exe")
                    .args(["/C", "mklink", "/J"])
                    .arg(link)
                    .arg(target)
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null()),
                0x0800_0000,
            )
            .status()
            .unwrap();
            assert!(status.success());
        }

        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        fs::create_dir_all(outside.join("ext-wrap")).unwrap();
        let ext_ledger = outside.join("ext-wrap").join(LEDGER);
        fs::write(&ext_ledger, padded_ledger("skill:custom:app/ext", 128)).unwrap();

        // Junction at the wrapper plugin directory.
        let home_a = tmp.path().join("home-a");
        let src_a = source_dir(&home_a, "canopy");
        fs::create_dir_all(&src_a).unwrap();
        let linked_wrap = src_a.join("linked");
        create_junction(&linked_wrap, &outside.join("ext-wrap"));
        assert!(read_ledger_bytes(&linked_wrap).is_err());
        assert!(read_ledger(&linked_wrap).items.is_empty());
        assert!(read_ledgers_in_home(&home_a, "canopy").is_empty());

        // Junction at <home>/imports/canopy.
        let home_b = tmp.path().join("home-b");
        fs::create_dir_all(home_b.join(IMPORTS)).unwrap();
        create_junction(&source_dir(&home_b, "canopy"), &outside);
        assert!(read_ledgers_in_home(&home_b, "canopy").is_empty());

        // Junction at <home>/imports.
        let home_c = tmp.path().join("home-c");
        let outside_imports = tmp.path().join("outside-imports");
        fs::create_dir_all(outside_imports.join("canopy").join("ext-wrap")).unwrap();
        fs::write(
            outside_imports.join("canopy").join("ext-wrap").join(LEDGER),
            padded_ledger("skill:custom:app/ext", 128),
        )
        .unwrap();
        fs::create_dir_all(&home_c).unwrap();
        create_junction(&home_c.join(IMPORTS), &outside_imports);
        assert!(read_ledgers_in_home(&home_c, "canopy").is_empty());

        // Junction at import.json inside a real wrapper directory.
        let home_d = tmp.path().join("home-d");
        let wrap_d = source_dir(&home_d, "canopy").join("wrap-d");
        fs::create_dir_all(&wrap_d).unwrap();
        create_junction(&wrap_d.join(LEDGER), &outside.join("ext-wrap"));
        assert!(read_ledger_bytes(&wrap_d).is_err());
        assert!(read_ledgers_in_home(&home_d, "canopy").is_empty());

        // File symlink at import.json when symlink creation is permitted.
        let home_e = tmp.path().join("home-e");
        let wrap_e = source_dir(&home_e, "canopy").join("wrap-e");
        fs::create_dir_all(&wrap_e).unwrap();
        if std::os::windows::fs::symlink_file(&ext_ledger, wrap_e.join(LEDGER)).is_ok() {
            assert!(read_ledger_bytes(&wrap_e).is_err());
            assert!(read_ledger(&wrap_e).items.is_empty());
            assert!(read_ledgers_in_home(&home_e, "canopy").is_empty());
        }
    }
}
