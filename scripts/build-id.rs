//! Computes the build identity compiled into every fleet binary
//! (runtime identity is passed into libraries by each entrypoint).
//!
//! The identity is the short commit hash of the checkout, plus `-dirty` when
//! tracked files differ from it: `1a2b3c4d5e` or `1a2b3c4d5e-dirty`. It lets a
//! client tell that the daemon it found is not the build it shipped with,
//! which the crate version (always `0.1.0` for now) cannot.
//!
//! Resolution order:
//!
//! 1. `$FLEET_BUILD_ID`, when set and non-empty (packagers, CI, reproducible
//!    builds).
//! 2. `git` in the source tree.
//! 3. `unknown`: no git, or not a checkout (a source tarball). Peers that see
//!    `unknown` on either side do not compare.
//!
//! Cargo re-runs this script when `HEAD`, the branch it names or `packed-refs`
//! change, i.e. on a commit or a checkout. Editing files does not re-run it (it
//! would rebuild the binaries on every keystroke), so the `-dirty` flag is as of
//! the last run; `scripts/build.sh` touches this file to refresh it.
#![allow(
    clippy::print_stdout,
    reason = "a build script talks to cargo over stdout"
)]

use std::path::Path;
use std::process::{Command, Stdio};

fn main() {
    println!("cargo:rerun-if-env-changed=FLEET_BUILD_ID");
    println!("cargo:rerun-if-changed=../../scripts/build-id.rs");
    let dir = std::env::var_os("CARGO_MANIFEST_DIR").unwrap_or_default();
    let dir = Path::new(&dir);
    let id = std::env::var("FLEET_BUILD_ID")
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
        .or_else(|| source_id(dir))
        .unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=FLEET_BUILD_ID_RESOLVED={id}");
}

/// Runs `git` in `dir`; the trimmed stdout of a successful run.
fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn source_id(dir: &Path) -> Option<String> {
    let commit = git(dir, &["rev-parse", "--short=10", "HEAD"]).filter(|c| !c.is_empty())?;
    watch_refs(dir);
    // Tracked files only: untracked scratch files are not part of the build.
    let dirty = git(dir, &["status", "--porcelain", "--untracked-files=no"])
        .is_some_and(|status| !status.is_empty());
    Some(if dirty {
        format!("{commit}-dirty")
    } else {
        commit
    })
}

/// Asks cargo to re-run when the commit changes. Paths come from git so that
/// a linked worktree (whose `.git` is a file) works.
fn watch_refs(dir: &Path) {
    let mut paths = vec![git(dir, &["rev-parse", "--git-path", "HEAD"])];
    if let Some(branch) = git(dir, &["symbolic-ref", "-q", "HEAD"]) {
        paths.push(git(dir, &["rev-parse", "--git-path", &branch]));
    }
    paths.push(git(dir, &["rev-parse", "--git-path", "packed-refs"]));
    for path in paths.into_iter().flatten() {
        let path = Path::new(&path);
        let path = if path.is_absolute() {
            path.to_owned()
        } else {
            dir.join(path)
        };
        println!("cargo:rerun-if-changed={}", path.display());
    }
}
