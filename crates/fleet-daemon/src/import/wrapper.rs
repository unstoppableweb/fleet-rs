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

/// File name of the ledger beside a wrapper plugin's tree.
const LEDGER: &str = "import.json";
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
    home.join("imports").join(source)
}

/// `item id -> wrapper plugin` for every ledger under `source_dir`.
#[must_use]
pub(super) fn read_ledgers(source_dir: &Path) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let Ok(entries) = fs::read_dir(source_dir) else {
        return out;
    };
    for entry in entries.filter_map(Result::ok) {
        let Some(plugin) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Ok(text) = fs::read_to_string(entry.path().join(LEDGER)) else {
            continue;
        };
        if let Ok(ledger) = serde_json::from_str::<Ledger>(&text) {
            for item in ledger.items {
                out.insert(item, plugin.clone());
            }
        }
    }
    out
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
    let mut ledger: Ledger = fs::read_to_string(wrapper.join(LEDGER))
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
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
}
