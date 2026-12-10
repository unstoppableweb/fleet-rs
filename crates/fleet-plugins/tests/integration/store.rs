//! `PluginStore`: dedupe, atomic publish, read-only roots, concurrency, pins, gc.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test helpers outside #[test] functions may unwrap"
)]

use crate::test_tempdir as tempfile;

use std::fs;
use std::path::Path;
use std::sync::Barrier;
use std::thread;
use std::time::Duration;

use fleet_plugins::{
    FileMap, FileMapError, FileMapExt, FileMapLimits, IngestOptions, Layout, PluginError,
    PluginRef, PluginStore, RootId, StoreError, root_id,
};

fn plugin(name: &str, extra: &[(&str, &str)]) -> FileMap {
    let mut m = FileMap::new();
    m.insert_text(
        ".claude-plugin/plugin.json",
        format!("{{\"name\":\"{name}\"}}"),
    )
    .unwrap();
    m.insert_text(
        "skills/s/SKILL.md",
        format!("---\nname: s\ndescription: skill of {name}\n---\nbody\n"),
    )
    .unwrap();
    m.insert_text("skills/s/run.sh", "#!/bin/sh\necho hi\n")
        .unwrap();
    for (p, c) in extra {
        m.insert_text(p, *c).unwrap();
    }
    m
}

fn set_dir_modified(path: &Path, time: std::time::SystemTime) {
    #[cfg(not(windows))]
    {
        fs::File::open(path).unwrap().set_modified(time).unwrap();
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_WRITE_ATTRIBUTES: u32 = 0x0100;
        fs::OpenOptions::new()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
            .unwrap()
            .set_modified(time)
            .unwrap();
    }
}

fn open() -> (tempfile::TempDir, PluginStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = PluginStore::open(dir.path().join("plugins")).unwrap();
    (dir, store)
}

#[cfg(unix)]
#[test]
fn sealed_fixture_cleanup_does_not_follow_symlinks() {
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    let outside_root = tempfile::tempdir().unwrap();
    let outside = outside_root.path().join("sentinel");
    fs::create_dir(&outside).unwrap();
    let marker = outside.join("marker");
    fs::write(&marker, b"sentinel").unwrap();
    fs::set_permissions(&outside, fs::Permissions::from_mode(0o555)).unwrap();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().to_owned();
    let sealed = root.join("sealed");
    fs::create_dir(&sealed).unwrap();
    symlink(&outside, sealed.join("outside")).unwrap();
    fs::write(sealed.join("fixture"), b"fixture").unwrap();
    fs::set_permissions(&sealed, fs::Permissions::from_mode(0o555)).unwrap();
    drop(temp);

    assert!(!root.exists());
    assert_eq!(
        fs::metadata(&outside).unwrap().permissions().mode() & 0o777,
        0o555
    );
    assert_eq!(fs::read(&marker).unwrap(), b"sentinel");
}

#[cfg(unix)]
#[test]
fn fixture_cleanup_leaves_replacement_after_parent_swap() {
    use std::os::unix::fs::PermissionsExt as _;

    let scratch = tempfile::tempdir().unwrap();
    let parent = scratch.path().join("parent");
    let moved = scratch.path().join("moved");
    fs::create_dir(&parent).unwrap();
    let fixture = tempfile::tempdir_in(&parent).unwrap();
    let root = fixture.path().to_owned();
    let name = root.file_name().unwrap();
    fs::write(root.join("original"), b"original").unwrap();
    fs::rename(&parent, &moved).unwrap();

    fs::create_dir_all(&root).unwrap();
    let marker = root.join("sentinel");
    fs::write(&marker, b"sentinel").unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o555)).unwrap();
    drop(fixture);

    assert_eq!(fs::read(&marker).unwrap(), b"sentinel");
    assert_eq!(
        fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o555
    );
    assert_eq!(
        fs::read(moved.join(name).join("original")).unwrap(),
        b"original"
    );
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn ingest_publishes_exactly_the_files() {
    let (_g, store) = open();
    let files = plugin("a", &[("references/deep/er.md", "nested")]);
    let r = store.ingest_map(&files).unwrap();
    assert_eq!(r.id(), root_id(&files));
    assert!(r.layouts().contains(Layout::Claude) && !r.layouts().contains(Layout::Codex));
    let root = store.root_path(&r);
    assert_eq!(root, store.base().join("roots").join(r.id().to_hex()));
    assert_eq!(
        fs::read_to_string(root.join("references/deep/er.md")).unwrap(),
        "nested"
    );
    assert_eq!(store.read_root(&r).unwrap(), files);
    store.verify(&r).unwrap();
    assert!(store.contains(&r));
    assert_eq!(store.list().unwrap(), [r.id()]);
    assert!(
        entries(&store.base().join("tmp")).is_empty(),
        "staging area must be empty after publish"
    );
}

#[test]
fn identical_content_dedupes_to_the_same_root() {
    let (_g, store) = open();
    let a = store.ingest_map(&plugin("a", &[])).unwrap();
    // Built in a different insertion order, from a different map instance.
    let mut again = FileMap::new();
    for (k, v) in plugin("a", &[]).into_iter().rev() {
        again.insert(k, v);
    }
    let b = store.ingest_map(&again).unwrap();
    assert_eq!(a, b);
    assert_eq!(store.list().unwrap().len(), 1);
    let c = store
        .ingest_map(&plugin("a", &[("extra.md", "x")]))
        .unwrap();
    assert_ne!(a.id(), c.id());
    assert_eq!(store.list().unwrap().len(), 2);
}

#[test]
fn ingest_dir_matches_ingest_map_and_skips_vcs_noise() {
    let (g, store) = open();
    let src = g.path().join("src-plugin");
    for (rel, body) in [
        (".claude-plugin/plugin.json", "{\"name\":\"d\"}"),
        ("skills/s/SKILL.md", "---\nname: s\n---\n"),
        (".git/HEAD", "ref: refs/heads/main"),
        ("skills/s/__pycache__/x.pyc", "junk"),
        (".DS_Store", "junk"),
    ] {
        let p = src.join(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, body).unwrap();
    }
    let from_dir = store.ingest_dir(&src).unwrap();
    let mut map = FileMap::new();
    map.insert_text(".claude-plugin/plugin.json", "{\"name\":\"d\"}")
        .unwrap();
    map.insert_text("skills/s/SKILL.md", "---\nname: s\n---\n")
        .unwrap();
    assert_eq!(from_dir, store.ingest_map(&map).unwrap());
}

#[test]
fn ingest_dir_rejects_symlinks_and_oversize() {
    let (g, store) = open();
    let src = g.path().join("p");
    fs::create_dir_all(src.join(".claude-plugin")).unwrap();
    fs::write(src.join(".claude-plugin/plugin.json"), "{\"name\":\"p\"}").unwrap();
    fs::write(src.join("big.bin"), vec![0u8; 2048]).unwrap();
    let small = IngestOptions::with_limits(FileMapLimits {
        max_file_bytes: 1024,
        ..FileMapLimits::default()
    });
    assert!(matches!(
        store.ingest_dir_with(&src, &small),
        Err(StoreError::FileMap(_))
    ));
    fs::remove_file(src.join("big.bin")).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("/etc/passwd", src.join("leak")).unwrap();
        assert!(matches!(
            store.ingest_dir(&src),
            Err(StoreError::FileMap(_))
        ));
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let outside = g.path().join("outside-target");
        fs::create_dir(&outside).unwrap();
        let leak = src.join("leak");
        let status = Command::new("cmd.exe")
            .args(["/C", "mklink", "/J"])
            .arg(&leak)
            .arg(&outside)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()
            .unwrap();
        assert!(status.success(), "mklink /J failed");
        assert!(matches!(
            store.ingest_dir(&src),
            Err(StoreError::FileMap(_))
        ));
        fs::remove_dir(&leak).unwrap();
    }
    assert!(
        store.list().unwrap().is_empty(),
        "failed ingests publish nothing"
    );
    assert!(
        entries(&store.base().join("tmp")).is_empty(),
        "no staging leftovers"
    );
}

#[test]
fn content_without_a_manifest_is_rejected() {
    let (_g, store) = open();
    let mut m = FileMap::new();
    m.insert_text("README.md", "x").unwrap();
    assert!(matches!(
        store.ingest_map(&m),
        Err(StoreError::Plugin(PluginError::UnrecognizedLayout))
    ));
}

#[cfg(unix)]
fn walk(p: &Path, bad: &mut Vec<String>) {
    use std::os::unix::fs::PermissionsExt;
    if fs::metadata(p).unwrap().permissions().mode() & 0o222 != 0 {
        bad.push(p.display().to_string());
    }
    if p.is_dir() {
        for e in fs::read_dir(p).unwrap() {
            walk(&e.unwrap().path(), bad);
        }
    }
}

#[cfg(unix)]
#[test]
fn roots_are_read_only_and_scripts_stay_executable() {
    use std::os::unix::fs::PermissionsExt;
    let (_g, store) = open();
    let r = store
        .ingest_map(&plugin("a", &[("deep/er/file.md", "x")]))
        .unwrap();
    let root = store.root_path(&r);
    let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&root), 0o555);
    assert_eq!(mode(&root.join("deep")), 0o555);
    assert_eq!(mode(&root.join("deep/er")), 0o555);
    assert_eq!(mode(&root.join("deep/er/file.md")), 0o444);
    assert_eq!(
        mode(&root.join("skills/s/run.sh")),
        0o555,
        "#! scripts keep the execute bit"
    );
    // Nothing anywhere under the root is writable by anyone.
    let mut writable = Vec::new();
    walk(&root, &mut writable);
    assert!(writable.is_empty(), "{writable:?}");
}

#[cfg(unix)]
#[test]
fn dedupe_hit_repairs_a_root_whose_final_chmod_was_lost() {
    use std::os::unix::fs::PermissionsExt;
    let (_g, store) = open();
    let files = plugin("a", &[]);
    let r = store.ingest_map(&files).unwrap();
    let root = store.root_path(&r);
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap(); // simulate crash before seal
    store.ingest_map(&files).unwrap();
    assert_eq!(
        fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o555
    );
}

#[test]
fn stale_staging_directories_are_invisible_and_swept() {
    let (_g, store) = open();
    // A crashed ingest leaves a half-written staging dir.
    let stale = store.base().join("tmp/ingest-crashed");
    fs::create_dir_all(stale.join("skills")).unwrap();
    fs::write(stale.join("skills/partial.md"), "half").unwrap();
    let live = store.base().join("tmp/ingest-in-flight");
    fs::create_dir_all(&live).unwrap();
    let r = store.ingest_map(&plugin("a", &[])).unwrap();
    assert_eq!(
        store.list().unwrap(),
        [r.id()],
        "staging dirs are never roots"
    );
    // gc(0) must not touch a fresh staging dir (it could be a live ingest in another process).
    let report = store.gc(Duration::ZERO).unwrap();
    assert!(stale.exists() && live.exists());
    assert_eq!(report.swept_tmp, 0);
    // Once it is abandoned for hours it goes.
    let two_hours_ago = std::time::SystemTime::now() - Duration::from_hours(2);
    set_dir_modified(&stale, two_hours_ago);
    let report = store.gc(Duration::ZERO).unwrap();
    assert!(!stale.exists() && live.exists());
    assert_eq!(report.swept_tmp, 1);
}

#[test]
fn verify_detects_tampering() {
    let (_g, store) = open();
    let r = store.ingest_map(&plugin("a", &[])).unwrap();
    let root = store.root_path(&r);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(root.join("skills/s"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(
            root.join("skills/s/SKILL.md"),
            fs::Permissions::from_mode(0o644),
        )
        .unwrap();
    }
    #[cfg(windows)]
    {
        let target = root.join("skills/s/SKILL.md");
        let mut perms = fs::metadata(&target).unwrap().permissions();
        #[expect(
            clippy::permissions_set_readonly_false,
            reason = "Windows-only test clearing read-only attribute to simulate tampering"
        )]
        perms.set_readonly(false);
        fs::set_permissions(&target, perms).unwrap();
    }
    fs::write(root.join("skills/s/SKILL.md"), "evil").unwrap();
    assert!(matches!(store.verify(&r), Err(StoreError::Corrupt { .. })));
    let gone = PluginRef::from_parts(root_id(&FileMap::new()), r.layouts());
    assert!(matches!(
        store.verify(&gone),
        Err(StoreError::RootMissing(_))
    ));
}

#[test]
fn concurrent_ingest_of_identical_content_publishes_once() {
    let (_g, store) = open();
    let files = plugin("a", &[("references/big.md", &"x".repeat(50_000))]);
    let threads = 16;
    let barrier = Barrier::new(threads);
    let refs: Vec<PluginRef> = thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    store.ingest_map(&files).unwrap()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert!(refs.windows(2).all(|w| w[0] == w[1]));
    assert_eq!(store.list().unwrap(), [refs[0].id()]);
    assert!(
        entries(&store.base().join("tmp")).is_empty(),
        "losers must discard their staging copy"
    );
    assert!(
        entries(&store.base().join("roots"))
            .iter()
            .all(|n| !n.starts_with('.')),
        "no trash left behind"
    );
    store.verify(&refs[0]).unwrap();
    assert_eq!(store.read_root(&refs[0]).unwrap(), files);
}

#[test]
fn concurrent_ingest_of_distinct_content_does_not_interfere() {
    let (_g, store) = open();
    let results: Vec<(FileMap, PluginRef)> = thread::scope(|scope| {
        let handles: Vec<_> = (0..12)
            .map(|i| {
                let store = &store;
                scope.spawn(move || {
                    // Two threads per distinct plugin.
                    let files = plugin(&format!("p{}", i / 2), &[]);
                    let r = store.ingest_map(&files).unwrap();
                    (files, r)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(store.list().unwrap().len(), 6);
    for (files, r) in &results {
        assert_eq!(&store.read_root(r).unwrap(), files);
    }
}

#[test]
fn many_sessions_share_one_root() {
    let (_g, store) = open();
    let files = plugin("shared", &[]);
    let first = store.ingest_map(&files).unwrap();
    for session in 0..2_000 {
        let r = store
            .ingest_map_pinned(&files, &format!("session-{session}"))
            .unwrap();
        assert_eq!(r, first);
    }
    assert_eq!(store.list().unwrap().len(), 1);
    assert_eq!(store.pins(&first).unwrap().len(), 2_000);
}

// ── pins and gc ──

#[test]
fn pins_are_idempotent_listed_and_validated() {
    let (_g, store) = open();
    let r = store.ingest_map(&plugin("a", &[])).unwrap();
    store.pin(&r, "s1").unwrap();
    store.pin(&r, "s1").unwrap();
    store.pin(&r, "s2").unwrap();
    assert_eq!(store.pins(&r).unwrap(), ["s1", "s2"]);
    store.unpin(&r, "s1").unwrap();
    store.unpin(&r, "s1").unwrap();
    assert_eq!(store.pins(&r).unwrap(), ["s2"]);
    assert!(matches!(store.pin(&r, ""), Err(StoreError::InvalidOwner)));
    assert!(matches!(
        store.pin(&r, &"x".repeat(300)),
        Err(StoreError::InvalidOwner)
    ));
    let missing = PluginRef::from_parts(root_id(&FileMap::new()), r.layouts());
    assert!(matches!(
        store.pin(&missing, "s"),
        Err(StoreError::RootMissing(_))
    ));
    assert!(
        store.pins(&missing).unwrap().is_empty(),
        "failed pin leaves nothing behind"
    );
    // Owner strings that are not path-safe still work (they are hashed for the file name).
    store.pin(&r, "../../etc/passwd").unwrap();
    assert!(
        store
            .pins(&r)
            .unwrap()
            .contains(&"../../etc/passwd".to_owned())
    );
}

#[test]
fn gc_removes_unpinned_old_roots_only() {
    let (_g, store) = open();
    let kept = store
        .ingest_map_pinned(&plugin("kept", &[]), "owner")
        .unwrap();
    let dropped = store.ingest_map(&plugin("dropped", &[])).unwrap();

    // Everything is "young" with a long min_age.
    let young = store.gc(Duration::from_secs(3600)).unwrap();
    assert!(young.removed.is_empty(), "nothing is old enough");
    assert_eq!((young.kept_pinned, young.kept_young), (1, 1));
    assert!(store.contains(&dropped));

    let report = store.gc(Duration::ZERO).unwrap();
    assert_eq!(report.removed, [dropped.id()]);
    assert!(store.contains(&kept) && !store.contains(&dropped));
    assert_eq!(store.list().unwrap(), [kept.id()]);
    assert!(
        entries(&store.base().join("roots"))
            .iter()
            .all(|n| !n.starts_with('.')),
        "trash is deleted"
    );

    // Releasing the pin makes it collectable.
    store.unpin(&kept, "owner").unwrap();
    assert_eq!(store.gc(Duration::ZERO).unwrap().removed, [kept.id()]);
    assert!(store.list().unwrap().is_empty(), "everything collected");
    assert!(
        entries(&store.base().join("pins")).is_empty(),
        "empty pin directories are removed"
    );
}

#[test]
fn using_a_root_again_protects_it_from_gc() {
    let (_g, store) = open();
    let files = plugin("a", &[]);
    let r = store.ingest_map(&files).unwrap();
    let long_ago = std::time::SystemTime::now() - Duration::from_hours(48);
    set_dir_modified(&store.root_path(&r), long_ago);
    // A dedupe hit counts as a use ...
    store.ingest_map(&files).unwrap();
    assert!(
        store
            .gc(Duration::from_hours(24))
            .unwrap()
            .removed
            .is_empty(),
        "re-ingest must refresh the root"
    );
    // ... and so does pinning, and unpinning.
    set_dir_modified(&store.root_path(&r), long_ago);
    store.pin(&r, "s").unwrap();
    store.unpin(&r, "s").unwrap();
    assert!(
        store
            .gc(Duration::from_hours(24))
            .unwrap()
            .removed
            .is_empty(),
        "pin/unpin must refresh the root"
    );
    // Otherwise it is collected once old enough.
    set_dir_modified(&store.root_path(&r), long_ago);
    assert_eq!(
        store.gc(Duration::from_hours(24)).unwrap().removed,
        [r.id()]
    );
}

#[test]
fn stale_trash_is_swept_but_fresh_trash_is_left_to_its_gc() {
    let (_g, store) = open();
    let id = root_id(&FileMap::new()).to_hex();
    let old = store.base().join(format!("roots/.trash-{id}-1000-1-0"));
    let fresh_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let fresh = store
        .base()
        .join(format!("roots/.trash-{id}-{fresh_secs}-1-1"));
    for d in [&old, &fresh] {
        fs::create_dir_all(d.join("sub")).unwrap();
    }
    // The directories' own mtimes are "ancient" in both cases: only the embedded time counts.
    let ancient = std::time::SystemTime::now() - Duration::from_hours(100);
    for d in [&old, &fresh] {
        set_dir_modified(d, ancient);
    }
    let report = store.gc(Duration::ZERO).unwrap();
    assert!(!old.exists() && fresh.exists());
    assert_eq!(report.swept_tmp, 1);
}

#[test]
fn case_colliding_paths_are_rejected_before_anything_is_written() {
    let (_g, store) = open();
    let mut files = plugin("a", &[]);
    files.insert_text("References/x.md", "1").unwrap();
    files.insert_text("references/x.md", "2").unwrap();
    assert!(matches!(
        store.ingest_map(&files),
        Err(StoreError::FileMap(FileMapError::CaseCollision(..)))
    ));
    assert!(store.list().unwrap().is_empty(), "nothing may be published");
}

#[test]
fn gc_removes_read_only_trees_completely() {
    let (_g, store) = open();
    let r = store
        .ingest_map(&plugin("a", &[("a/b/c/d.md", "deep")]))
        .unwrap();
    let report = store.gc(Duration::ZERO).unwrap();
    assert_eq!(report.removed, [r.id()]);
    assert!(
        entries(&store.base().join("roots")).is_empty(),
        "read-only trees are fully removed"
    );
}

#[test]
fn a_collected_root_can_be_republished() {
    let (_g, store) = open();
    let files = plugin("a", &[]);
    let first = store.ingest_map(&files).unwrap();
    store.gc(Duration::ZERO).unwrap();
    assert!(!store.contains(&first));
    let second = store.ingest_map(&files).unwrap();
    assert_eq!(first, second);
    store.verify(&second).unwrap();
}

#[test]
fn gc_never_loses_a_root_that_is_pinned_while_gc_runs() {
    let (_g, store) = open();
    let rounds = 150;
    thread::scope(|scope| {
        let gc = scope.spawn(|| {
            for _ in 0..rounds * 4 {
                store.gc(Duration::ZERO).unwrap();
            }
        });
        let ingest = scope.spawn(|| {
            for i in 0..rounds {
                // Pin-before-publish must hold even when gc(0) hammers the store.
                let files = plugin(&format!("p{}", i % 5), &[]);
                let r = store.ingest_map_pinned(&files, &format!("o{i}")).unwrap();
                assert!(store.contains(&r), "pinned root {} vanished", r.id());
                assert_eq!(store.read_root(&r).unwrap(), files);
                store.unpin(&r, &format!("o{i}")).unwrap();
            }
        });
        gc.join().unwrap();
        ingest.join().unwrap();
    });
    // Whatever survived is intact.
    for id in store.list().unwrap() {
        let r = PluginRef::from_parts(id, fleet_plugins::LayoutSet::of(Layout::Claude));
        store.verify(&r).unwrap();
    }
    let leftovers = entries(&store.base().join("roots"));
    assert!(
        leftovers.iter().all(|n| n.parse::<RootId>().is_ok()),
        "{leftovers:?}"
    );
}
