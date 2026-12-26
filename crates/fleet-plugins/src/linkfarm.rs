//! A session's *link farm*: stable plugin paths that can be re-pointed.
//!
//! Published roots are immutable, so a path to one never changes content. A
//! harness that can re-read plugin directories while it runs (Claude Code:
//! `reload_plugins` re-scans every `--plugin-dir`; verified live against
//! 2.1.316) is therefore launched with paths *inside the farm* instead:
//!
//! ```text
//! <store>/live/<owner-digest>/<plugin-name>  ->  ../../roots/<sha256>
//! ```
//!
//! Each link is published by atomic rename. A harness that reads paths during
//! reload needs an immutable path for additions and a fresh farm on restart
//! for replacements. Nothing under `roots/` is touched or shared for writing.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use data_encoding::HEXLOWER;
use sha2::{Digest, Sha256};

/// Directory (under the store base) holding every farm.
const LIVE_DIR: &str = "live";

/// One owner's directory of re-pointable plugin links. Removes itself on drop.
#[derive(Debug)]
pub struct LinkFarm {
    dir: PathBuf,
    claimed: Mutex<HashMap<String, String>>,
}

impl LinkFarm {
    /// Creates (or reuses) the farm of `owner` under `store_base`.
    pub fn create(store_base: &Path, owner: &str) -> io::Result<Self> {
        let digest = Sha256::digest(owner.as_bytes());
        let dir = store_base
            .join(LIVE_DIR)
            .join(HEXLOWER.encode(&digest[..12]));
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            claimed: Mutex::new(HashMap::new()),
        })
    }

    /// Validates that distinct plugin names resolve to distinct link
    /// destinations (compared case-insensitively).
    pub fn validate_names<'a>(names: impl IntoIterator<Item = &'a str>) -> io::Result<()> {
        use std::collections::hash_map::Entry;
        let mut seen: HashMap<String, &str> = HashMap::new();
        for name in names {
            let key = link_name(name).to_ascii_lowercase();
            match seen.entry(key) {
                Entry::Occupied(entry) if *entry.get() != name => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!(
                            "plugin names `{}` and `{name}` resolve to the same link destination",
                            entry.get()
                        ),
                    ));
                }
                Entry::Occupied(_) => {}
                Entry::Vacant(entry) => {
                    entry.insert(name);
                }
            }
        }
        Ok(())
    }

    /// Removes every farm under `store_base`: crash leftovers, since farms
    /// only matter while the harness that loaded them runs. Call at startup,
    /// before any session is opened.
    pub fn sweep_all(store_base: &Path) {
        let live = store_base.join(LIVE_DIR);
        if let Err(e) = fs::remove_dir_all(&live)
            && e.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(dir = %live.display(), error = %e, "could not sweep stale plugin links");
        }
    }

    /// The farm directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The path of the link called `name` (whether or not it exists yet).
    #[must_use]
    pub fn path_of(&self, name: &str) -> PathBuf {
        self.dir.join(link_name(name))
    }

    /// Points the link `name` at `root`, creating or atomically replacing it,
    /// and returns the link's path.
    pub fn point(&self, name: &str, root: &Path) -> io::Result<PathBuf> {
        self.point_with(name, root, symlink)
    }

    fn point_with(
        &self,
        name: &str,
        root: &Path,
        make_link: fn(&Path, &Path) -> io::Result<()>,
    ) -> io::Result<PathBuf> {
        let dest = link_name(name);
        let key = dest.to_ascii_lowercase();
        let mut claimed = self
            .claimed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(prev) = claimed.get(&key)
            && prev != name
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("plugin `{name}` collides with link destination of `{prev}`"),
            ));
        }
        let link = self.dir.join(&dest);
        let tmp = self
            .dir
            .join(format!(".{dest}.{}.{}", std::process::id(), unique()));
        match fs::remove_file(&tmp) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        make_link(root, &tmp)?;
        if let Err(e) = fs::rename(&tmp, &link) {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        claimed.insert(key, name.to_owned());
        Ok(link)
    }

    /// What the link `name` points at, if it exists.
    #[must_use]
    pub fn target_of(&self, name: &str) -> Option<PathBuf> {
        fs::read_link(self.path_of(name)).ok()
    }
}

impl Drop for LinkFarm {
    fn drop(&mut self) {
        if let Err(e) = fs::remove_dir_all(&self.dir)
            && e.kind() != io::ErrorKind::NotFound
        {
            tracing::debug!(dir = %self.dir.display(), error = %e, "could not remove plugin link directory");
        }
    }
}

/// A file-system-safe, collision-free link name for a plugin name.
fn link_name(name: &str) -> String {
    let clean: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    #[cfg(windows)]
    {
        let clean = clean.trim_start_matches('.').trim_end_matches(['.', ' ']);
        if clean == name && !clean.is_empty() && !fleet_core::slug::is_windows_reserved_name(clean)
        {
            return clean.to_owned();
        }
        // Sanitizing changed the name or matched a Windows reserved device stem:
        // keep distinct names distinct and rewrite dotted reserved stems such as
        // `aux.ext`.
        let digest = Sha256::digest(name.as_bytes());
        let suffix = HEXLOWER.encode(&digest[..4]);
        let base = if clean.is_empty() {
            "plugin".to_owned()
        } else if fleet_core::slug::is_windows_reserved_name(clean) {
            clean.replace('.', "_")
        } else {
            clean.to_owned()
        };
        format!("{base}-{suffix}")
    }
    #[cfg(not(windows))]
    {
        let clean = clean.trim_start_matches('.');
        if clean == name {
            return clean.to_owned();
        }
        // Sanitizing changed the name: keep distinct names distinct.
        let digest = Sha256::digest(name.as_bytes());
        let suffix = HEXLOWER.encode(&digest[..4]);
        let clean = if clean.is_empty() { "plugin" } else { clean };
        format!("{clean}-{suffix}")
    }
}

fn unique() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    COUNTER.fetch_add(1, Ordering::Relaxed)
}

#[cfg(unix)]
fn symlink(target: &Path, link: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(not(unix))]
fn symlink(_target: &Path, _link: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "live plugin links need symbolic links, which this platform build does not use",
    ))
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    use super::*;

    // Live link-farm symlinks are used only on Unix.
    #[cfg(unix)]
    #[test]
    fn points_replaces_and_cleans_up() {
        let base = tempfile::tempdir().unwrap();
        let a = base.path().join("roots/a");
        let b = base.path().join("roots/b");
        fs::create_dir_all(&a).unwrap();
        fs::create_dir_all(&b).unwrap();
        let farm_dir;
        {
            let farm = LinkFarm::create(base.path(), "session:1").unwrap();
            farm_dir = farm.dir().to_path_buf();
            let link = farm.point("demo", &a).unwrap();
            assert_eq!(fs::read_link(&link).unwrap(), a);
            let again = farm.point("demo", &b).unwrap();
            assert_eq!(link, again, "same stable path");
            assert_eq!(farm.target_of("demo").unwrap(), b);
            // Only the link itself is left behind (no temp files).
            assert_eq!(fs::read_dir(farm.dir()).unwrap().count(), 1);
        }
        assert!(!farm_dir.exists(), "dropping the farm removes its links");
        assert!(a.exists() && b.exists(), "roots are never touched");
    }

    #[test]
    fn names_are_sanitized_without_collisions() {
        assert_eq!(link_name("ud-perf"), "ud-perf");
        let a = link_name("a/b");
        let b = link_name("a_b");
        assert_ne!(a, b);
        assert!(!a.contains('/'));
        assert!(!link_name("..").starts_with('.'));
        for ok in [
            "con2", "console", "null", "com0", "com10", "lpt10", "my-con", "aux_1",
        ] {
            assert_eq!(link_name(ok), ok, "{ok}");
        }
        #[cfg(not(windows))]
        assert_eq!(link_name("aux"), "aux");
        #[cfg(windows)]
        {
            assert_eq!(link_name("aux"), "aux-321f6814");
            for bad in [
                "",
                "CON",
                "aux.ext",
                "NUL.",
                "NUL.tar.gz",
                "com1",
                "com1.",
                "aux ",
                "prn .txt",
                "lpt0",
                "lpt9.md",
                "CONIN$",
                "com\u{00B2}",
                "foo.",
                "foo ",
            ] {
                let out = link_name(bad);
                assert!(!out.is_empty(), "{bad} -> {out}");
                assert!(
                    !fleet_core::slug::is_windows_reserved_name(&out),
                    "{bad} -> {out}"
                );
                assert!(!out.ends_with(['.', ' ']), "{bad} -> {out}");
                assert_ne!(out, bad, "{bad}");
            }
            assert_ne!(link_name("foo."), link_name("foo"));
            assert_ne!(link_name("CON"), link_name("con"));
            assert_ne!(link_name("aux.ext"), link_name("aux_ext"));
            assert_ne!(link_name(""), link_name(".."));
        }
    }

    #[test]
    fn colliding_link_names_are_rejected_without_overwriting() {
        let raw = "A/B";
        let exact = link_name(raw);
        let lower = exact.to_ascii_lowercase();
        assert_ne!(raw, exact);
        assert_eq!(link_name(&exact), exact);
        assert_eq!(link_name(&lower), lower);

        assert!(LinkFarm::validate_names([raw, "other"]).is_ok());
        assert!(LinkFarm::validate_names([raw, raw]).is_ok());
        for colliding in [&exact, &lower] {
            let err = LinkFarm::validate_names([raw, colliding.as_str()]).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::AlreadyExists, "{colliding}");
        }

        let base = tempfile::tempdir().unwrap();
        let a = base.path().join("roots/a");
        let b = base.path().join("roots/b");
        fs::create_dir_all(&a).unwrap();
        fs::create_dir_all(&b).unwrap();
        let farm = LinkFarm::create(base.path(), "collision-test").unwrap();

        #[cfg(unix)]
        {
            let first = farm.point(raw, &a).unwrap();
            for colliding in [&exact, &lower] {
                let err = farm.point(colliding, &b).unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::AlreadyExists, "{colliding}");
            }
            assert_eq!(fs::read_link(&first).unwrap(), a);
            assert_eq!(farm.point(raw, &b).unwrap(), first);
            assert_eq!(fs::read_link(&first).unwrap(), b);
        }

        #[cfg(not(unix))]
        {
            fn marker_link(target: &Path, link: &Path) -> io::Result<()> {
                fs::write(link, target.to_string_lossy().as_bytes())
            }
            let first = farm.point_with(raw, &a, marker_link).unwrap();
            for colliding in [&exact, &lower] {
                let err = farm.point_with(colliding, &b, marker_link).unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::AlreadyExists, "{colliding}");
            }
            assert_eq!(fs::read_to_string(&first).unwrap(), a.to_string_lossy());
            assert_eq!(farm.point_with(raw, &b, marker_link).unwrap(), first);
            assert_eq!(fs::read_to_string(&first).unwrap(), b.to_string_lossy());
        }
    }

    #[test]
    fn farms_of_different_owners_do_not_overlap_and_sweep_clears_all() {
        let base = tempfile::tempdir().unwrap();
        let one = LinkFarm::create(base.path(), "a").unwrap();
        let two = LinkFarm::create(base.path(), "b").unwrap();
        assert_ne!(one.dir(), two.dir());
        LinkFarm::sweep_all(base.path());
        assert!(!one.dir().exists() && !two.dir().exists());
    }
}
