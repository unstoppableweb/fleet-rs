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

mod dir;

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io::{self, ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dir::Dir;
use fleet_core::plugins::{PluginEntry, PluginSource};
use fleet_plugins::{FileMap, ReadDirOptions, read_dir};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// File name of the ledger beside a wrapper plugin's tree.
const LEDGER: &str = "import.json";
/// Directory name of the plugin tree inside its wrapper directory.
const TREE: &str = "plugin";
const SCRATCH: &str = ".tmp-";
const RETIRED: &str = ".retired-";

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

pub(super) fn owns(entry: &PluginEntry, name: &str, staging: &Path, configured: &Path) -> bool {
    entry.name.as_str() == name
        && matches!(&entry.source, PluginSource::Path { path, .. }
            if path == &staging.join(name).join(TREE) || path == &configured.join(name).join(TREE))
}

#[derive(Debug)]
pub(crate) struct Retired {
    held: Arc<Dir>,
    sibling: String,
}

impl Retired {
    pub(crate) async fn restore(self, name: &str) -> Result<(), String> {
        let target = name.to_owned();
        let restored = tokio::task::spawn_blocking(move || self.held.relocate(&target).map(drop))
            .await
            .map_err(io::Error::other)
            .flatten();
        restored.map_err(|error| {
            format!(
                "could not restore `{name}`; wrapper preserved at imports/canopy/{}: {error}",
                self.sibling
            )
        })
    }
}

pub(crate) fn retire(home: &Path, name: &str, entry: &PluginEntry) -> io::Result<Option<Retired>> {
    if name != "canopy-custom-skills"
        && !name.starts_with("canopy-skills-")
        && !name.starts_with("canopy-mcp-")
    {
        return Ok(None);
    }
    let Some(staging) = missing(Dir::staging(home, false))? else {
        return Ok(None);
    };
    let Some(wrapper) = missing(staging.directory(name, false))? else {
        return Ok(None);
    };
    let canonical = source_dir(&home.canonicalize()?, "canopy");
    if !owns(entry, name, &canonical, &source_dir(home, "canopy")) {
        return Err(io::Error::other(
            "catalog source does not match the staged wrapper",
        ));
    }
    wrapper.walk(false, 0)?;
    let sibling = format!("{RETIRED}{}", uuid::Uuid::now_v7());
    let held = wrapper.relocate(&sibling)?;
    Ok(Some(Retired { held, sibling }))
}

/// `item id -> wrapper plugin` for every staged ledger.
#[must_use]
pub(super) fn read_ledgers(home: &Path) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let Ok(staging) = Dir::staging(home, false) else {
        return out;
    };
    for plugin in staging.names().unwrap_or_default() {
        if !plugin.starts_with(RETIRED)
            && let Ok(wrapper) = staging.child(&plugin, false)
            && let Ok(ledger) = read_ledger(&wrapper)
        {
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
        .filter(|name| !name.starts_with(RETIRED))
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
    pub(super) created: Option<CreatedWrapper>,
}

#[derive(Debug)]
pub(super) struct CreatedWrapper(Arc<Dir>);

impl CreatedWrapper {
    pub(super) fn rollback(self) -> io::Result<()> {
        self.0.discard()
    }
}

pub(super) enum Target {
    New,
    Owned(FileMap),
}

pub(super) fn stage_skills(
    home: &Path,
    plugin: &str,
    description: &str,
    skills: &[SkillInput],
    target: Target,
) -> Result<Staged, String> {
    let tree = source_dir(home, "canopy").join(plugin).join(TREE);
    let mut results = Vec::with_capacity(skills.len());
    let mut inputs = skills
        .iter()
        .map(|skill| (skill, read_skill(skill)))
        .peekable();
    while let Some((_, result)) = inputs.next_if(|(_, result)| result.is_err()) {
        results.push(result.map(drop));
    }
    if inputs.peek().is_none() {
        return Ok(Staged {
            tree,
            results,
            created: None,
        });
    }
    let stage = || -> io::Result<Option<CreatedWrapper>> {
        let staging = Dir::staging(home, true)?;
        let new = matches!(target, Target::New);
        let wrapper = match target {
            Target::New => staging.directory(plugin, true)?,
            Target::Owned(_) => staging.child(plugin, true)?,
        };
        wrapper.walk(false, 0)?;
        let mut ledger = read_ledger(&wrapper)?;
        if let Some(root) = missing(wrapper.child(TREE, false))? {
            if let Some(manifest) = missing(root.child(".claude-plugin", false))?
                && missing(manifest.is_dir("plugin.json"))? == Some(true)
            {
                return Err(ErrorKind::IsADirectory.into());
            }
            if let Some(dest) = missing(root.child("skills", false))? {
                for skill in skills {
                    let _ = missing(dest.child(&skill.skill, false))?;
                }
            }
        } else if let Target::Owned(seed) = target {
            write_tree(&wrapper, TREE, &seed, None)?;
        }
        let root = wrapper.child(TREE, true)?;
        let destination = root.child("skills", true)?;
        root.child(".claude-plugin", true)?
            .replace_file("plugin.json", manifest_json(plugin, description).as_bytes())?;
        for (skill, files) in inputs {
            match files {
                Ok(files) => {
                    let old = missing(destination.child(&skill.skill, false))?;
                    write_tree(&destination, &skill.skill, &files, old)?;
                    ledger.items.insert(skill.item.clone());
                    results.push(Ok(()));
                }
                Err(error) => results.push(Err(error)),
            }
        }
        write_ledger(&wrapper, &ledger)?;
        root.verify()?;
        Ok(new.then_some(CreatedWrapper(wrapper)))
    };
    let created = stage().map_err(io_text("staging the wrapper"))?;
    Ok(Staged {
        tree,
        results,
        created,
    })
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

fn read_skill(skill: &SkillInput) -> Result<FileMap, String> {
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
    Ok(files)
}

fn missing<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        other => other.map(Some),
    }
}

fn scratch_name() -> String {
    format!("{SCRATCH}{}", uuid::Uuid::now_v7())
}

fn write_tree(
    parent: &Arc<Dir>,
    name: &str,
    files: &FileMap,
    previous: Option<Arc<Dir>>,
) -> io::Result<()> {
    let scratch = scratch_name();
    let fresh = parent.directory(&scratch, true)?;
    let built = (|| {
        for (rel, bytes) in files {
            let mut dir = fresh.clone();
            for part in rel.parent_str().split_terminator('/') {
                dir = dir.child(part, true)?;
            }
            dir.open(rel.file_name(), false, true)?.write_all(bytes)?;
        }
        fresh.verify()?;
        drop(fresh);
        if let Some(old) = previous {
            old.walk(true, 0)?;
            drop(old);
            parent.unlink(name, true)?;
        }
        parent.publish(&scratch, name, true)
    })();
    if built.is_err() {
        parent.child(&scratch, false)?.walk(true, 0)?;
        parent.unlink(&scratch, true)?;
    }
    built
}

fn read_ledger(wrapper: &Dir) -> io::Result<Ledger> {
    let mut ledger: Ledger = match missing(wrapper.open(LEDGER, false, false))? {
        Some(file) => {
            serde_json::from_reader(io::BufReader::new(file)).map_err(io::Error::other)?
        }
        None => Ledger::default(),
    };
    ledger.version = 1;
    "canopy".clone_into(&mut ledger.source);
    Ok(ledger)
}

fn write_ledger(wrapper: &Dir, ledger: &Ledger) -> io::Result<()> {
    let mut text = serde_json::to_string_pretty(ledger).map_err(io::Error::other)?;
    text.push('\n');
    wrapper.replace_file(LEDGER, text.as_bytes())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::Target::{New, Owned};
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
    fn wrapper_creation_and_ledger_discovery() {
        #[cfg(unix)]
        let tmp = tempfile::tempdir_in(".").unwrap();
        #[cfg(unix)]
        let home = Path::new(tmp.path().file_name().unwrap());
        #[cfg(windows)]
        let tmp = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let home = tmp.path();

        let dir = skill_dir(home, "one", &[("SKILL.md", "sample")]);
        let staged = stage_skills(home, "wrap", "d", &[input(dir, "one")], New).unwrap();
        assert!(staged.results[0].is_ok());
        assert_eq!(
            fs::read(staged.tree.join("skills/one/SKILL.md")).unwrap(),
            b"sample"
        );
        assert!(staged.tree.join(".claude-plugin/plugin.json").is_file());
        drop(staged);
        assert_eq!(read_ledgers(home)["skill:custom:app/one"], "wrap");
    }

    #[test]
    fn discovery_skips_retired_wrappers() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();
        let dir = skill_dir(home, "one", &[("SKILL.md", "sample")]);
        stage_skills(home, "wrap", "d", &[input(dir, "one")], New).unwrap();
        let staging = source_dir(home, "canopy");
        assert_eq!(read_ledgers(home).len(), 1);
        let retired = format!(".retired-{}", uuid::Uuid::now_v7());
        fs::rename(staging.join("wrap"), staging.join(retired)).unwrap();
        assert!(read_ledgers(home).is_empty());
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

        let first = stage_skills(tmp.path(), "wrap", "d", &[input(a.clone(), "a")], New).unwrap();
        assert!(first.results[0].is_ok());
        let owned = Owned(FileMap::new());
        let second = stage_skills(
            tmp.path(),
            "wrap",
            "d",
            &[input(b, "b"), input(a, "a")],
            owned,
        )
        .unwrap();
        assert!(second.results.iter().all(Result::is_ok));
        assert_eq!(
            staged_skill_names(&second.tree).keys().collect::<Vec<_>>(),
            ["a", "b"],
            "the earlier skill is kept"
        );
        assert!(second.tree.join("skills/a/refs/x.md").is_file());
        let ledgers = read_ledgers(tmp.path());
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
        let good = skill_dir(tmp.path(), "good", &[("SKILL.md", "ok")]);
        let empty = skill_dir(tmp.path(), "empty", &[("notes.md", "no skill file")]);
        let missing = tmp.path().join("src/missing");
        let staged = stage_skills(
            tmp.path(),
            "wrap",
            "d",
            &[
                input(empty, "empty"),
                input(missing, "missing"),
                input(good, "good"),
            ],
            New,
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
        let ledgers = read_ledgers(tmp.path());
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
        let staged = stage_skills(tmp.path(), "wrap", "d", &[input(dir, "linked")], New).unwrap();
        assert!(staged.results[0].is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_skill_folder_that_is_a_symbolic_link_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let real = skill_dir(tmp.path(), "real", &[("SKILL.md", "ok")]);
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let staged = stage_skills(tmp.path(), "wrap", "d", &[input(link, "link")], New).unwrap();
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
        let mut seed = FileMap::new();
        seed.insert(
            fleet_plugins::RelPath::new("skills/kept/SKILL.md").unwrap(),
            "kept".into(),
        );
        let dir = skill_dir(tmp.path(), "new", &[("SKILL.md", "new")]);
        let staged =
            stage_skills(tmp.path(), "wrap", "d", &[input(dir, "new")], Owned(seed)).unwrap();
        assert_eq!(
            staged_skill_names(&staged.tree).keys().collect::<Vec<_>>(),
            ["kept", "new"]
        );
    }
}
