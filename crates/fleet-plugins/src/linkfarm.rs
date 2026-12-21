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
    let clean = clean.trim_start_matches('.').trim_end_matches(['.', ' ']);
    if clean == name && !clean.is_empty() && !fleet_core::slug::is_windows_reserved_name(clean) {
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
        for ok in [
            "con2", "console", "null", "com0", "com10", "lpt10", "my-con", "aux_1",
        ] {
            assert_eq!(link_name(ok), ok, "{ok}");
        }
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
