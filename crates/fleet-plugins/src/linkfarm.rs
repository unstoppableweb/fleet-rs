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
//! Switching the plugin on, off or to a different skill selection is an
//! atomic swap of one symlink (create beside it, `rename` over it), followed
//! by the harness's own reload. Nothing under `roots/` is touched, and two
//! sessions never share a farm.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use sha2::{Digest, Sha256};

/// Directory (under the store base) holding every farm.
const LIVE_DIR: &str = "live";

/// One owner's directory of re-pointable plugin links. Removes itself on drop.
#[derive(Debug)]
pub struct LinkFarm {
    dir: PathBuf,
}

impl LinkFarm {
    /// Creates (or reuses) the farm of `owner` under `store_base`.
    pub fn create(store_base: &Path, owner: &str) -> io::Result<Self> {
        let digest = Sha256::digest(owner.as_bytes());
        let dir = store_base
            .join(LIVE_DIR)
            .join(HEXLOWER.encode(&digest[..12]));
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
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
        let link = self.path_of(name);
        let tmp = self.dir.join(format!(
            ".{}.{}.{}",
            link_name(name),
            std::process::id(),
            unique()
        ));
        match fs::remove_file(&tmp) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        symlink(root, &tmp)?;
        if let Err(e) = fs::rename(&tmp, &link) {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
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
