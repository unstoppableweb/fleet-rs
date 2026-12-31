//! Canopy's standalone skills as import items.
//!
//! The directory tree is the truth (`skills/<sourceId>/<skill>/SKILL.md`);
//! `skills-lock.json` and each source's `source.json` only add provenance, so
//! a missing or unreadable lock costs the origin URL and nothing else. Version
//! 1 of the layout was flat (`skills/<skill>/SKILL.md`, lock keyed by skill
//! name) and is still listed.
//!
//! fleet has no standalone skills, only plugins, so skills of one source are
//! wrapped in one local plugin (the daemon builds it from the intents).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use fleet_core::address::shown;
use fleet_core::import::{ImportFact, ImportItemId, ImportItemKind, ImportNote};
use fleet_plugins::{MAX_WALK_DEPTH, MAX_WALK_ENTRIES, ReadDirOptions, parse_frontmatter};

#[cfg(not(windows))]
use super::files::is_dir;
use super::files::{
    Loaded, Notes, is_link_meta, is_safe_segment, read_head, read_plain, read_versioned,
};
use super::model::{LockEntry, SkillsLock, SourceJson};
use crate::source::{Intent, SkillIntent, SourceItem, slugify};

/// Sources that ship with the app and are not the user's.
const BUILTIN_PREFIX: &str = "builtin";
/// Source ids of skills fetched from a hosted repository start with this.
const HOSTED_PREFIX: &str = "github:";
/// The user's own skills.
const CUSTOM_SOURCE_ID: &str = "custom:app";
/// Most skills one scan lists.
const MAX_SKILLS: usize = 2000;
/// How much of `SKILL.md` is read for its front matter.
const HEAD_BYTES: u64 = 64 * 1024;
/// Longest description shown.
const MAX_DESCRIPTION: usize = 200;
/// Longest skill directory name accepted (it becomes a path in a plugin).
const MAX_SKILL_NAME: usize = 64;
/// Most individual skipped-link or unreadable-descriptor warnings emitted per skill scan.
const MAX_SKIPPED_LINK_WARNINGS: usize = 32;
const MAX_DESCRIPTOR_WARNINGS: usize = 32;

#[derive(Default)]
struct SkillWarnings {
    links: (usize, usize),
    descriptors: (usize, usize),
}

impl SkillWarnings {
    fn emit(
        counts: &mut (usize, usize),
        limit: usize,
        what: &str,
        problem: impl std::fmt::Display,
        notes: &mut Notes,
    ) {
        if counts.0 < limit {
            counts.0 += 1;
            notes.warn(what, problem);
        } else {
            counts.1 += 1;
        }
    }

    fn warn_link(&mut self, what: &str, problem: &str, notes: &mut Notes) {
        Self::emit(
            &mut self.links,
            MAX_SKIPPED_LINK_WARNINGS,
            what,
            problem,
            notes,
        );
    }

    fn warn_descriptor(&mut self, what: &str, problem: impl std::fmt::Display, notes: &mut Notes) {
        Self::emit(
            &mut self.descriptors,
            MAX_DESCRIPTOR_WARNINGS,
            what,
            problem,
            notes,
        );
    }

    fn finish(self, notes: &mut Notes) {
        for (suppressed, noun) in [
            (self.links.1, "skipped link(s)"),
            (self.descriptors.1, "unreadable SKILL.md descriptor(s)"),
        ] {
            if suppressed > 0 {
                notes.warn("skills", format!("... and {suppressed} more {noun}"));
            }
        }
    }
}

fn is_escaped_note_char(ch: char) -> bool {
    ch.is_control()
        || matches!(
            ch,
            '\u{061C}'
                | '\u{200E}'
                | '\u{200F}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2066}'..='\u{2069}'
        )
}

/// Escapes control, bidi, and Unicode line-separator characters in a path segment before writing it into a note.
fn escape_note_segment(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if is_escaped_note_char(ch) {
            for escaped in ch.escape_default() {
                out.push(escaped);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[cfg(windows)]
const MAX_DESCRIPTOR_SCAN_ENTRIES: usize = 4_096;

#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkillDescriptor {
    Missing,
    Regular,
    Reparse,
}

#[cfg(windows)]
fn find_skill_descriptor(dir: &fs::File) -> std::io::Result<SkillDescriptor> {
    find_skill_descriptor_with_limit(dir, MAX_DESCRIPTOR_SCAN_ENTRIES, None)
}

#[cfg(windows)]
fn find_skill_descriptor_with_limit(
    dir: &fs::File,
    max_entries: usize,
    mut visited: Option<&mut usize>,
) -> std::io::Result<SkillDescriptor> {
    use fleet_core::win_fs as w;
    match w::open_child_metadata_allow_reparse(dir, std::ffi::OsStr::new("SKILL.md")) {
        Ok(file) => {
            if let Ok(id) = w::file_identity(&file) {
                return Ok(if id.is_reparse_point() {
                    SkillDescriptor::Reparse
                } else if !id.is_dir() {
                    SkillDescriptor::Regular
                } else {
                    SkillDescriptor::Missing
                });
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SkillDescriptor::Missing);
        }
        Err(_) => {}
    }
    let mut found = SkillDescriptor::Missing;
    let mut seen = 0usize;
    w::visit_dir_entries(dir, |name, attrs| {
        if seen >= max_entries {
            return false;
        }
        seen += 1;
        if let Some(count) = visited.as_deref_mut() {
            *count = seen;
        }
        let Some(name_str) = name.to_str() else {
            return true;
        };
        if !name_str.eq_ignore_ascii_case("SKILL.md") {
            return true;
        }
        let is_reparse = (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        let is_entry_dir = (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0;
        found = if is_reparse {
            SkillDescriptor::Reparse
        } else if !is_entry_dir {
            SkillDescriptor::Regular
        } else {
            return true;
        };
        name_str != "SKILL.md"
    })?;
    Ok(found)
}

/// Reads every skill under `root`.
pub(super) fn scan(root: &Path, notes: &mut Notes) -> Vec<SourceItem> {
    let skills_dir = root.join("skills");
    #[cfg(windows)]
    let (skills_handle, mut dirs): (fs::File, Vec<(String, u32, PathBuf)>) = {
        let handle = match super::files::open_dir_no_follow(&skills_dir) {
            Ok(handle) => handle,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(err) => {
                super::files::warn_refused_dir("skills", &err, notes);
                return Vec::new();
            }
        };
        let mut found = Vec::new();
        if let Err(err) = fleet_core::win_fs::visit_dir_entries(&handle, |name, attrs| {
            if (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_DIRECTORY) != 0
                && let Ok(name_str) = name.into_string()
            {
                let path = skills_dir.join(&name_str);
                found.push((name_str, attrs, path));
            }
            true
        }) {
            notes.warn(
                "skills",
                format!("could not be read ({}); skipped", err.kind()),
            );
            return Vec::new();
        }
        (handle, found)
    };
    #[cfg(not(windows))]
    let mut dirs: Vec<(String, u32, PathBuf)> = {
        let Ok(entries) = fs::read_dir(&skills_dir) else {
            return Vec::new();
        };
        entries
            .filter_map(Result::ok)
            .filter(|e| is_dir(&e.path()))
            .filter_map(|e| Some((e.file_name().into_string().ok()?, 0u32, e.path())))
            .collect()
    };
    let lock = read_lock(&skills_dir, notes);
    dirs.sort();
    let mut items = Vec::new();
    let mut warnings = SkillWarnings::default();
    for (dir_name, attrs, dir) in dirs {
        if dir_name.starts_with('.') || is_builtin(&dir_name) {
            continue;
        }
        #[cfg(windows)]
        let flat_v1 = if (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            None
        } else {
            super::files::open_child_dir_no_follow(&skills_handle, &dir_name)
                .ok()
                .and_then(|child_handle| match find_skill_descriptor(&child_handle) {
                    Ok(SkillDescriptor::Regular) => Some(false),
                    Ok(SkillDescriptor::Reparse) => Some(true),
                    Ok(SkillDescriptor::Missing) | Err(_) => None,
                })
        };
        #[cfg(not(windows))]
        let flat_v1 = {
            let _ = attrs;
            dir.join("SKILL.md").is_file().then_some(false)
        };
        if let Some(descriptor_linked) = flat_v1 {
            // Version 1 layout: the skill sits directly under `skills/`.
            let source = legacy_source(&dir_name, &lock);
            let rel = format!("skills/{}", escape_note_segment(&dir_name));
            items.extend(skill_item(
                &source,
                &dir_name,
                &dir,
                descriptor_linked,
                &rel,
                notes,
                &mut warnings,
            ));
        } else {
            items.extend(source_items(&dir_name, &dir, &lock, notes, &mut warnings));
        }
        if items.len() >= MAX_SKILLS {
            notes.warn(
                "skills",
                format!("more than {MAX_SKILLS} skills; the rest are not listed"),
            );
            items.truncate(MAX_SKILLS);
            break;
        }
    }
    warnings.finish(notes);
    items
}

/// How many skills `root` holds, without reading any of them (detection).
pub(super) fn count(root: &Path) -> usize {
    let skills_dir = root.join("skills");
    #[cfg(windows)]
    {
        let Ok(handle) = super::files::open_dir_no_follow(&skills_dir) else {
            return 0;
        };
        let mut child_names = Vec::new();
        if fleet_core::win_fs::visit_dir_entries(&handle, |name, attrs| {
            if (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_DIRECTORY) != 0
                && (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) == 0
                && let Ok(name_str) = name.into_string()
            {
                child_names.push(name_str);
            }
            true
        })
        .is_err()
        {
            return 0;
        }
        let mut total = 0;
        for name in child_names {
            if name.starts_with('.') || is_builtin(&name) {
                continue;
            }
            let Ok(child_h) = super::files::open_child_dir_no_follow(&handle, &name) else {
                continue;
            };
            if matches!(
                find_skill_descriptor(&child_h),
                Ok(SkillDescriptor::Regular)
            ) {
                total += 1;
            } else {
                let mut grand_names = Vec::new();
                if fleet_core::win_fs::visit_dir_entries(&child_h, |gname, attrs| {
                    if (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_DIRECTORY) != 0
                        && (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) == 0
                        && let Ok(gstr) = gname.into_string()
                    {
                        grand_names.push(gstr);
                    }
                    true
                })
                .is_ok()
                {
                    for gname in grand_names {
                        if super::files::open_child_dir_no_follow(&child_h, &gname)
                            .and_then(|gh| find_skill_descriptor(&gh))
                            .is_ok_and(|desc| desc == SkillDescriptor::Regular)
                        {
                            total += 1;
                        }
                    }
                }
            }
        }
        total
    }
    #[cfg(not(windows))]
    {
        let Ok(entries) = fs::read_dir(&skills_dir) else {
            return 0;
        };
        let mut total = 0;
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') || is_builtin(&name) || !is_dir(&path) {
                continue;
            }
            if path.join("SKILL.md").is_file() {
                total += 1;
            } else if let Ok(children) = fs::read_dir(&path) {
                total += children
                    .filter_map(Result::ok)
                    .filter(|c| c.path().join("SKILL.md").is_file())
                    .count();
            }
        }
        total
    }
}

fn is_builtin(dir_name: &str) -> bool {
    dir_name == BUILTIN_PREFIX
        || dir_name.starts_with("builtin:")
        || dir_name.starts_with("builtin/")
}

fn read_lock(skills_dir: &Path, notes: &mut Notes) -> Lock {
    // Version 1 (flat) keys entries by skill name, version 2 by
    // `<sourceId>/<skill>`; nothing else is read from either.
    match read_versioned::<SkillsLock>(
        &skills_dir.join("skills-lock.json"),
        "skills/skills-lock.json",
        &[1, 2],
        notes,
    ) {
        Loaded::Found(lock) => Lock {
            entries: lock.skills,
        },
        Loaded::Missing | Loaded::Unusable => Lock::default(),
    }
}

#[derive(Debug, Default)]
struct Lock {
    entries: BTreeMap<String, LockEntry>,
}

impl Lock {
    fn get(&self, source_id: &str, skill: &str) -> Option<&LockEntry> {
        self.entries
            .get(&format!("{source_id}/{skill}"))
            .or_else(|| self.entries.get(skill))
    }
}

/// Where the skills of one directory come from.
#[derive(Debug, Clone)]
struct Source {
    /// Canopy's logical source id.
    id: String,
    /// What the user sees.
    label: String,
    /// The origin URL, when there is one.
    origin: Option<String>,
}

fn source_items(
    dir_name: &str,
    dir: &Path,
    lock: &Lock,
    notes: &mut Notes,
    warnings: &mut SkillWarnings,
) -> Vec<SourceItem> {
    let safe_dir = escape_note_segment(dir_name);
    let source_linked = is_symlink(dir);
    #[cfg(windows)]
    if source_linked {
        warnings.warn_link(
            &format!("skills/{safe_dir}"),
            "is a symbolic link, which fleet does not follow; skipped",
            notes,
        );
        return Vec::new();
    }
    let rel = format!("skills/{safe_dir}/source.json");
    let meta: SourceJson = read_plain(&dir.join("source.json"), &rel, notes)
        .found()
        .unwrap_or_default();
    let id = if meta.source_id.is_empty() {
        percent_decode(dir_name)
    } else {
        meta.source_id.clone()
    };
    if is_builtin(&id) {
        return Vec::new();
    }
    let source = Source {
        label: source_label(&id, &meta.kind),
        origin: Some(meta.url.trim().to_owned()).filter(|u| !u.is_empty()),
        id,
    };
    #[cfg(windows)]
    let skills: Vec<(String, PathBuf, bool)> = {
        let dir_handle = match super::files::open_dir_no_follow(dir) {
            Ok(handle) => handle,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(err) => {
                if err.kind() == std::io::ErrorKind::PermissionDenied
                    && err
                        .get_ref()
                        .is_some_and(|src| src.to_string() == "reparse point")
                {
                    warnings.warn_link(
                        &format!("skills/{safe_dir}"),
                        "is a symbolic link, which fleet does not follow; skipped",
                        notes,
                    );
                } else {
                    notes.warn(
                        &format!("skills/{safe_dir}"),
                        format!("could not be read ({}); skipped", err.kind()),
                    );
                }
                return Vec::new();
            }
        };
        let mut entries: Vec<(String, u32)> = Vec::new();
        if let Err(err) = fleet_core::win_fs::visit_dir_entries(&dir_handle, |name, attrs| {
            if let Ok(name_str) = name.into_string() {
                entries.push((name_str, attrs));
            }
            true
        }) {
            notes.warn(
                &format!("skills/{safe_dir}"),
                format!("could not be read ({}); skipped", err.kind()),
            );
            return Vec::new();
        }
        entries.sort();
        let mut skills = Vec::new();
        for (name, attrs) in entries {
            let path = dir.join(&name);
            let is_reparse = (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0;
            let is_entry_dir = (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_DIRECTORY) != 0;
            if is_reparse {
                if is_entry_dir || !name.eq_ignore_ascii_case("source.json") {
                    let safe_name = escape_note_segment(&name);
                    warnings.warn_link(
                        &format!("skills/{safe_dir}/{safe_name}"),
                        "is a symbolic link, which fleet does not follow; skipped",
                        notes,
                    );
                }
                if is_entry_dir {
                    skills.push((name, path, true));
                }
                continue;
            }
            if !is_entry_dir {
                continue;
            }
            let Ok(child_handle) = super::files::open_child_dir_no_follow(&dir_handle, &name)
            else {
                continue;
            };
            match find_skill_descriptor(&child_handle) {
                Ok(SkillDescriptor::Regular) => skills.push((name, path, false)),
                Ok(SkillDescriptor::Reparse) => skills.push((name, path, true)),
                Ok(SkillDescriptor::Missing) | Err(_) => {}
            }
        }
        skills
    };
    #[cfg(not(windows))]
    let skills: Vec<(String, PathBuf, bool)> = {
        let children = match fs::read_dir(dir) {
            Ok(children) => children,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(err) => {
                notes.warn(
                    &format!("skills/{safe_dir}"),
                    format!("could not be read ({}); skipped", err.kind()),
                );
                return Vec::new();
            }
        };
        let mut entries: Vec<(String, PathBuf)> = children
            .filter_map(Result::ok)
            .filter_map(|e| Some((e.file_name().into_string().ok()?, e.path())))
            .collect();
        entries.sort();
        let mut skills = Vec::new();
        for (name, path) in entries {
            if is_dir(&path) && path.join("SKILL.md").is_file() {
                skills.push((name, path, false));
            }
        }
        skills
    };
    skills
        .into_iter()
        .filter_map(|(name, path, descriptor_linked)| {
            let mut source = source.clone();
            if source.origin.is_none() {
                source.origin = lock
                    .get(&source.id, &name)
                    .map(|e| e.source_url.trim().to_owned())
                    .filter(|u| !u.is_empty());
            }
            let safe_name = escape_note_segment(&name);
            let rel = format!("skills/{safe_dir}/{safe_name}");
            skill_item(
                &source,
                &name,
                &path,
                source_linked || descriptor_linked,
                &rel,
                notes,
                warnings,
            )
        })
        .collect()
}

fn legacy_source(skill: &str, lock: &Lock) -> Source {
    let entry = lock.entries.get(skill);
    let (id, label) = entry.map_or_else(
        || ("legacy".to_owned(), "Skills".to_owned()),
        |e| {
            let id = derive_source_id(&e.source_type, &e.source);
            let label = source_label(&id, &e.source_type);
            (id, label)
        },
    );
    Source {
        id,
        label,
        origin: entry
            .map(|e| e.source_url.trim().to_owned())
            .filter(|u| !u.is_empty()),
    }
}

/// Canopy's `deriveSourceId` (`skills/paths.ts`): `github:owner:repo`, else
/// `<type>:<path with separators replaced>`.
fn derive_source_id(source_type: &str, source: &str) -> String {
    if source_type == "github" {
        return format!("github:{}", source.replace('/', ":"));
    }
    let escaped: String = source
        .chars()
        .map(|c| if matches!(c, '/' | '\\') { '_' } else { c })
        .collect();
    let tail: String = escaped
        .chars()
        .rev()
        .take(100)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{source_type}:{tail}")
}

fn source_label(id: &str, kind: &str) -> String {
    if id == CUSTOM_SOURCE_ID {
        return "Your own skills".to_owned();
    }
    if let Some(rest) = id.strip_prefix("github:") {
        return format!("GitHub {}", rest.replacen(':', "/", 1));
    }
    match id.split_once(':').map_or(kind, |(prefix, _)| prefix) {
        "local" => "A local folder".to_owned(),
        "url" => "A web address".to_owned(),
        _ => id.to_owned(),
    }
}

/// Decodes the `%XX` escapes Canopy uses for source directory names on
/// Windows (`:` becomes `%3A`); text without escapes is returned unchanged.
fn percent_decode(name: &str) -> String {
    if !name.contains('%') {
        return name.to_owned();
    }
    let bytes = name.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(hex) = name.get(i + 1..i + 3)
            && let Ok(byte) = u8::from_str_radix(hex, 16)
        {
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| name.to_owned())
}

/// The local plugin that wraps the skills of a source.
///
/// Distinct sources always get distinct names. The readable form
/// (`canopy-skills-<owner>-<repo>`) is used only when it is lossless, which
/// it is for a hosted-repository source whose owner is lower-case letters and
/// digits and whose repository adds only hyphens: otherwise `<host>:a:b-c`
/// and `<host>:a-b:c` (or a `local:` path that slugs like a repository) would
/// share one plugin and overwrite each other's skills. Any other id keeps its readable part
/// and gets a short stable hash of the full id after it.
fn wrapper_plugin(source_id: &str) -> String {
    if source_id == CUSTOM_SOURCE_ID {
        return "canopy-custom-skills".to_owned();
    }
    let hosted = source_id.strip_prefix(HOSTED_PREFIX);
    let base = hosted.unwrap_or(source_id).replace(':', "-");
    let slug = slugify(&base, 50);
    // `owner:repo` with an owner that has no hyphen: the first hyphen of the
    // slug is then the separator, so the pair can be read back.
    let lossless = slug == base
        && hosted.is_some_and(|rest| {
            rest.split_once(':').is_some_and(|(owner, repo)| {
                !owner.is_empty()
                    && owner
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
                    && repo
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
            })
        });
    let digest = super::short_hash(source_id);
    if slug.is_empty() {
        format!("canopy-skills-{digest}")
    } else if lossless {
        format!("canopy-skills-{slug}")
    } else {
        format!("canopy-skills-{slug}-{digest}")
    }
}

fn valid_skill_name(name: &str) -> bool {
    is_safe_segment(name)
        && name.len() <= MAX_SKILL_NAME
        && !name.starts_with('.')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// Whether `path` is itself a symbolic link or Windows reparse point.
fn is_symlink(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| is_link_meta(&m))
}

/// `source_linked`: the directory holding the skill is a symbolic link.
fn skill_item(
    source: &Source,
    name: &str,
    dir: &Path,
    source_linked: bool,
    rel: &str,
    scan_notes: &mut Notes,
    warnings: &mut SkillWarnings,
) -> Option<SourceItem> {
    if !valid_skill_name(name) {
        return None;
    }
    // ARCHITECTURE section 10: a symbolic link is not followed. The skill is
    // still listed, so the user sees why it is not importable.
    let linked = source_linked || is_symlink(dir) || is_symlink(&dir.join("SKILL.md"));
    let (head, descriptor_error) = if linked {
        (String::new(), None)
    } else {
        match read_head(&dir.join("SKILL.md"), HEAD_BYTES) {
            Ok(head) => (head, None),
            Err(err) => {
                let kind = err.kind();
                warnings.warn_descriptor(
                    &format!("{rel}/SKILL.md"),
                    format!("could not be read ({kind})"),
                    scan_notes,
                );
                (String::new(), Some(kind))
            }
        }
    };
    let (front, _) = parse_frontmatter(&head);
    let description = front
        .str("description")
        .map(|d| {
            truncate(
                &d.split_whitespace().collect::<Vec<_>>().join(" "),
                MAX_DESCRIPTION,
            )
        })
        .filter(|d| !d.is_empty());
    let (files, truncated, nested_link, limit_reason) = if linked {
        (0, false, false, None)
    } else {
        count_files(dir)
    };
    if nested_link {
        warnings.warn_link(
            rel,
            "contains a symbolic link, which fleet does not follow; unavailable",
            scan_notes,
        );
    }
    let mut facts = vec![ImportFact::new("Source", source.label.clone())];
    if let Some(origin) = &source.origin {
        let origin = super::projects::strip_credentials(origin);
        facts.push(ImportFact::new("Origin", shown(&origin)));
    }
    facts.push(ImportFact::new("Format", "SKILL.md"));
    facts.push(ImportFact::new(
        "Files",
        if truncated {
            format!("{files}+")
        } else {
            files.to_string()
        },
    ));
    if let Some(description) = description {
        facts.push(ImportFact::new("Description", description));
    }
    let member = front
        .str("name")
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .unwrap_or(name)
        .to_owned();
    let mut notes = Vec::new();
    if member != name {
        notes.push(ImportNote::info(format!(
            "SKILL.md names it `{member}`; that is the name it has in a plugin"
        )));
    }
    let unavailable = if linked {
        Some("The skill is (or sits in) a symbolic link, which fleet does not follow".to_owned())
    } else if nested_link {
        Some("The skill contains a symbolic link, which fleet does not follow".to_owned())
    } else if let Some(reason) = limit_reason {
        Some(reason)
    } else {
        descriptor_error.map(|kind| format!("SKILL.md could not be read ({kind})"))
    };
    Some(SourceItem {
        id: ImportItemId::new(format!("skill:{}/{name}", source.id)),
        kind: ImportItemKind::Skill,
        name: name.to_owned(),
        group: Some(source.label.clone()),
        facts,
        notes,
        selected: true,
        unavailable,
        intent: Intent::Skill(SkillIntent {
            plugin: wrapper_plugin(&source.id),
            plugin_description: format!("Skills imported from Canopy ({})", source.label),
            skill: name.to_owned(),
            member,
            dir: dir.to_path_buf(),
        }),
    })
}

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max.saturating_sub(1)).collect();
    out.push('\u{2026}');
    out
}

/// Regular files under `dir`, using the staging reader's exclusion list and walk bounds;
/// returns `(files, truncated, nested_link, limit_reason)`.
fn count_files(dir: &Path) -> (usize, bool, bool, Option<String>) {
    #[cfg(windows)]
    {
        count_files_windows(dir, MAX_WALK_ENTRIES, None)
    }
    #[cfg(not(windows))]
    {
        count_files_posix(dir)
    }
}

#[cfg(windows)]
fn count_files_windows(
    dir: &Path,
    max_entries: usize,
    mut max_open: Option<&mut usize>,
) -> (usize, bool, bool, Option<String>) {
    use fleet_core::win_fs as w;
    let exclude = &ReadDirOptions::default().exclude_names;
    let Ok(root_h) = super::files::open_dir_no_follow(dir) else {
        return (0, false, false, None);
    };
    let (mut count, mut seen, mut nested_link, mut too_deep) = (0usize, 0usize, false, false);
    let mut stack: Vec<(fs::File, Option<Vec<String>>)> = vec![(root_h, None)];
    while !stack.is_empty() {
        if let Some(peak) = max_open.as_deref_mut() {
            *peak = (*peak).max(stack.len());
        }
        let depth = stack.len() - 1;
        let frame = &mut stack[depth];
        if frame.1.is_none() {
            let mut subdirs = Vec::new();
            let mut truncated = false;
            let _ = w::visit_dir_entries(&frame.0, |name, attrs| {
                seen = seen.saturating_add(1);
                if seen > max_entries {
                    truncated = true;
                    return false;
                }
                if name
                    .to_str()
                    .is_some_and(|n| exclude.iter().any(|ex| ex == n))
                {
                    return true;
                }
                if (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0 || (attrs & 0x0040) != 0 {
                    nested_link = true;
                } else if (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0 {
                    if depth >= MAX_WALK_DEPTH {
                        too_deep = true;
                    } else if let Ok(name_str) = name.into_string() {
                        subdirs.push(name_str);
                    }
                } else {
                    count += 1;
                }
                true
            });
            if truncated {
                return (
                    count,
                    true,
                    nested_link,
                    Some(format!(
                        "The skill exceeds the maximum entry count ({max_entries})"
                    )),
                );
            }
            frame.1 = Some(subdirs);
        }
        let Some(name) = frame.1.as_mut().and_then(Vec::pop) else {
            stack.pop();
            continue;
        };
        match super::files::open_child_dir_no_follow(&frame.0, &name) {
            Ok(child_h) => stack.push((child_h, None)),
            Err(err)
                if err.kind() == std::io::ErrorKind::PermissionDenied
                    && err
                        .get_ref()
                        .is_some_and(|src| src.to_string() == "reparse point") =>
            {
                nested_link = true;
            }
            Err(_) => {}
        }
    }
    let limit = too_deep
        .then(|| format!("The skill exceeds the maximum directory depth ({MAX_WALK_DEPTH})"));
    (count, false, nested_link, limit)
}

#[cfg(any(not(windows), test))]
fn count_files_posix(dir: &Path) -> (usize, bool, bool, Option<String>) {
    let exclude = &ReadDirOptions::default().exclude_names;
    let (mut count, mut seen, mut truncated, mut nested_link) = (0usize, 0usize, false, false);
    let mut stack = vec![(dir.to_path_buf(), 0usize)];
    while let Some((current, depth)) = stack.pop() {
        let Ok(entries) = fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| exclude.iter().any(|ex| ex == name))
            {
                continue;
            }
            seen += 1;
            if seen > MAX_WALK_ENTRIES {
                return (count, true, nested_link, None);
            }
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_symlink() || (!kind.is_file() && !kind.is_dir()) {
                nested_link = true;
            } else if kind.is_file() {
                count += 1;
            } else if depth >= MAX_WALK_DEPTH {
                truncated = true;
            } else {
                stack.push((entry.path(), depth + 1));
            }
        }
    }
    (count, truncated, nested_link, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_ids_follow_canopys_derivation() {
        assert_eq!(derive_source_id("github", "o/r"), "github:o:r");
        assert_eq!(derive_source_id("local", "/a/b"), "local:_a_b");
        assert_eq!(source_label("github:o:r", "github"), "GitHub o/r");
        assert_eq!(source_label("custom:app", "custom"), "Your own skills");
        assert_eq!(source_label("local:_a", "local"), "A local folder");
    }

    #[test]
    fn wrapper_plugins_are_named_after_their_source() {
        assert_eq!(wrapper_plugin("custom:app"), "canopy-custom-skills");
        assert_eq!(
            wrapper_plugin("github:acme:workflow"),
            "canopy-skills-acme-workflow"
        );
        assert!(wrapper_plugin("???").starts_with("canopy-skills-"));
    }

    #[test]
    fn wrapper_plugin_names_are_injective() {
        let ids = [
            "github:a:b-c",
            "github:a-b:c",
            "github:a:b:c",
            "github:A:b-c",
            "local:_a_b",
            "local:a-b",
            "url:a-b",
            "github:a:b",
            "a:b",
            "custom:app",
            "???",
            "!!!",
        ];
        let names: std::collections::HashSet<String> =
            ids.iter().map(|id| wrapper_plugin(id)).collect();
        assert_eq!(names.len(), ids.len(), "{names:?}");
        let long = wrapper_plugin(&format!("github:{}:{}", "o".repeat(80), "r".repeat(80)));
        assert!(long.len() <= 80, "{long}");
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_skills_are_listed_as_unavailable() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let source = root.join("skills/github:o:r");
        let real = root.join("elsewhere/real");
        fs::create_dir_all(&real).unwrap();
        fs::write(real.join("SKILL.md"), "body").unwrap();
        fs::create_dir_all(source.join("plain")).unwrap();
        fs::write(source.join("plain/SKILL.md"), "body").unwrap();
        std::os::unix::fs::symlink(&real, source.join("linked")).unwrap();
        let mut notes = Notes::default();
        let items = scan(root, &mut notes);
        let by_name = |n: &str| items.iter().find(|i| i.name == n).unwrap();
        assert!(by_name("plain").unavailable.is_none());
        assert!(
            by_name("linked")
                .unavailable
                .as_deref()
                .is_some_and(|why| why.contains("symbolic link"))
        );
    }

    #[test]
    fn windows_escapes_are_decoded() {
        assert_eq!(percent_decode("github%3Ao%3Ar"), "github:o:r");
        assert_eq!(percent_decode("github:o:r"), "github:o:r");
        assert_eq!(percent_decode("100%"), "100%");
    }

    #[test]
    fn skill_names_must_be_plain() {
        assert!(valid_skill_name("my-skill_2.0"));
        for bad in ["", ".hidden", "a b", "a/b", &"x".repeat(65)] {
            assert!(!valid_skill_name(bad), "{bad}");
        }
    }

    #[cfg(windows)]
    fn warn_texts(notes: Notes) -> Vec<String> {
        notes.into_vec().into_iter().map(|n| n.text).collect()
    }

    fn write_skill(dir: &Path, body: &str) {
        fs::create_dir_all(dir).unwrap();
        fs::write(dir.join("SKILL.md"), body).unwrap();
    }

    #[cfg(windows)]
    fn run_hidden(exe: &str, args: &[&str], envs: &[(&str, &Path)]) -> std::process::ExitStatus {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};
        let mut cmd = Command::new(exe);
        cmd.args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000);
        for &(k, v) in envs {
            cmd.env(k, v);
        }
        cmd.status().unwrap()
    }

    #[cfg(windows)]
    fn make_test_junction(link: &Path, target: &Path) {
        let status = run_hidden(
            "powershell.exe",
            &[
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:FLEET_TEST_LINK -Target $env:FLEET_TEST_TARGET | Out-Null",
            ],
            &[("FLEET_TEST_LINK", link), ("FLEET_TEST_TARGET", target)],
        );
        assert!(status.success(), "junction creation failed: {status}");
    }

    #[cfg(windows)]
    #[test]
    fn windows_junctioned_skills_warn_and_are_skipped_by_scan_and_count() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let skills_dir = root.join("skills");
        fs::create_dir_all(skills_dir.join("github%3Ao%3Ar").join("plain")).unwrap();
        fs::write(
            skills_dir
                .join("github%3Ao%3Ar")
                .join("plain")
                .join("SKILL.md"),
            "body",
        )
        .unwrap();

        let ext_modern = tmp.path().join("ext-modern");
        fs::create_dir_all(ext_modern.join("secret-skill")).unwrap();
        fs::write(ext_modern.join("secret-skill").join("SKILL.md"), "ext").unwrap();
        make_test_junction(&skills_dir.join("linked-source"), &ext_modern);

        let ext_v1 = tmp.path().join("ext-v1");
        fs::create_dir_all(&ext_v1).unwrap();
        fs::write(ext_v1.join("SKILL.md"), "v1").unwrap();
        make_test_junction(&skills_dir.join("linked-v1"), &ext_v1);

        assert_eq!(count(&root), 1);

        let mut notes = Notes::default();
        let items = scan(&root, &mut notes);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].name, "plain");
        let warnings: Vec<String> = notes.into_vec().into_iter().map(|n| n.text).collect();
        assert!(
            warnings.iter().any(|w| {
                w == "skills/linked-source: is a symbolic link, which fleet does not follow; skipped"
            }),
            "{warnings:?}"
        );
        assert!(
            warnings.iter().any(|w| {
                w == "skills/linked-v1: is a symbolic link, which fleet does not follow; skipped"
            }),
            "{warnings:?}"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_legacy_skill_with_symlinked_skill_md_is_listed_as_unavailable() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let legacy_dir = root.join("skills").join("legacy-linked");
        fs::create_dir_all(&legacy_dir).unwrap();

        let outside = tmp.path().join("outside-skill.md");
        fs::write(
            &outside,
            "---\nname: outside\ndescription: outside secret\n---\nbody\n",
        )
        .unwrap();
        let skill_md = legacy_dir.join("SKILL.md");
        if let Err(err) = std::os::windows::fs::symlink_file(&outside, &skill_md) {
            if err.raw_os_error() == Some(1314) {
                let outside_dir = tmp.path().join("outside-dir");
                fs::create_dir_all(&outside_dir).unwrap();
                make_test_junction(&skill_md, &outside_dir);
            } else {
                panic!("symlink_file failed: {err}");
            }
        }

        let mut notes = Notes::default();
        let items = scan(&root, &mut notes);
        let item = items
            .iter()
            .find(|item| item.name == "legacy-linked")
            .expect("legacy skill with symlinked SKILL.md should be listed");
        assert!(
            item.unavailable
                .as_deref()
                .is_some_and(|why| why.contains("symbolic link")),
            "{:?}",
            item.unavailable
        );
        assert!(
            item.facts
                .iter()
                .all(|fact| !fact.value.contains("outside secret")),
            "symlink target must not be read: {:?}",
            item.facts
        );
        assert!(
            item.facts
                .iter()
                .any(|fact| fact.label == "Files" && fact.value == "0"),
            "{:?}",
            item.facts
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_refused_skills_root_and_nested_links_emit_warnings() {
        let tmp = tempfile::tempdir().unwrap();

        let empty_root = tmp.path().join("empty-root");
        fs::create_dir_all(&empty_root).unwrap();
        let mut empty_notes = Notes::default();
        assert!(scan(&empty_root, &mut empty_notes).is_empty());
        assert_eq!(empty_notes.into_vec(), Vec::<ImportNote>::new());

        let root_junc = tmp.path().join("junc-root");
        fs::create_dir_all(&root_junc).unwrap();
        let outside = tmp.path().join("outside-skills");
        write_skill(&outside.join("custom%3Aapp/other"), "body");
        make_test_junction(&root_junc.join("skills"), &outside);
        let mut root_notes = Notes::default();
        assert!(scan(&root_junc, &mut root_notes).is_empty());
        let root_warnings = warn_texts(root_notes);
        assert!(
            root_warnings
                .iter()
                .any(|w| w == "skills: is a symbolic link, which fleet does not follow; skipped"),
            "{root_warnings:?}"
        );
        assert!(
            root_warnings.iter().all(|w| !w.contains("outside-skills")),
            "{root_warnings:?}"
        );

        let nested_root = tmp.path().join("nested-root");
        let source = nested_root.join("skills/custom%3Aapp");
        let plain = source.join("plain");
        write_skill(&plain, "body");
        make_test_junction(&plain.join("nested-link"), &outside);
        make_test_junction(&source.join("linked"), &outside);
        make_test_junction(&source.join("invalid link name"), &outside);

        let mut nested_notes = Notes::default();
        let items = scan(&nested_root, &mut nested_notes);
        for name in ["plain", "linked"] {
            assert!(
                items
                    .iter()
                    .any(|i| i.name == name && i.unavailable.is_some())
            );
        }
        let warnings = warn_texts(nested_notes);
        for expected in [
            "skills/custom%3Aapp/linked: is a symbolic link, which fleet does not follow; skipped",
            "skills/custom%3Aapp/invalid link name: is a symbolic link, which fleet does not follow; skipped",
            "skills/custom%3Aapp/plain: contains a symbolic link, which fleet does not follow; unavailable",
        ] {
            assert!(warnings.iter().any(|w| w == expected), "{warnings:?}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_unreadable_skill_descriptor_is_listed_and_reported() {
        use std::os::windows::fs::OpenOptionsExt as _;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let source = root.join("skills").join("custom%3Aapp");
        let lock_skill = |dir: &Path| {
            write_skill(dir, "body\n");
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .share_mode(0)
                .open(dir.join("SKILL.md"))
                .unwrap()
        };
        let _lock_v2 = lock_skill(&source.join("locked-v2"));
        let _lock_v1 = lock_skill(&root.join("skills").join("locked-v1"));
        assert_eq!(count(&root), 2);

        let mut notes = Notes::default();
        let items = scan(&root, &mut notes);
        for name in ["locked-v2", "locked-v1"] {
            let item = items.iter().find(|i| i.name == name).unwrap();
            assert!(
                item.unavailable
                    .as_deref()
                    .is_some_and(|w| w.contains("SKILL.md could not be read"))
            );
        }
        let warnings = warn_texts(notes);
        for prefix in [
            "skills/custom%3Aapp/locked-v2/SKILL.md: could not be read",
            "skills/locked-v1/SKILL.md: could not be read",
        ] {
            assert!(
                warnings.iter().any(|w| w.starts_with(prefix)),
                "{warnings:?}"
            );
        }

        // Large unreadable source caps descriptor warnings with one summary note.
        let cap_root = tmp.path().join("cap");
        let cap_source = cap_root.join("skills").join("custom%3Aapp");
        let locks: Vec<_> = (0..40)
            .map(|i| lock_skill(&cap_source.join(format!("locked-{i:02}"))))
            .collect();
        let mut cap_notes = Notes::default();
        let cap_items = scan(&cap_root, &mut cap_notes);
        assert_eq!(cap_items.len(), 40);
        assert!(cap_items.iter().all(|i| {
            i.unavailable
                .as_deref()
                .is_some_and(|w| w.contains("SKILL.md could not be read"))
        }));
        let cap_warnings = warn_texts(cap_notes);
        assert_eq!(cap_warnings.len(), 33, "{cap_warnings:?}");
        assert_eq!(
            cap_warnings.last().map(String::as_str),
            Some("skills: ... and 8 more unreadable SKILL.md descriptor(s)")
        );
        drop(locks);
    }

    #[cfg(windows)]
    #[test]
    fn windows_skill_descriptor_denying_read_attributes_is_listed_and_reported() {
        struct DenyGuard(PathBuf);
        impl Drop for DenyGuard {
            fn drop(&mut self) {
                let _ = run_hidden("icacls.exe", &[&self.0.to_string_lossy(), "/reset"], &[]);
            }
        }
        let deny_descriptor_open = |path: &Path| {
            let s = path.to_string_lossy();
            let status = run_hidden(
                "icacls.exe",
                &[
                    &s,
                    "/inheritance:r",
                    "/grant:r",
                    "*S-1-1-0:(RD,D,WDAC,WO)",
                    "/deny",
                    "*S-1-1-0:(RA,S)",
                ],
                &[],
            );
            assert!(status.success(), "icacls /deny failed: {status}");
            DenyGuard(path.to_path_buf())
        };

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let v2_skill = root.join("skills").join("custom%3Aapp").join("no-attrs-v2");
        let v1_skill = root.join("skills").join("no-attrs-v1");
        write_skill(&v2_skill, "body\n");
        write_skill(&v1_skill, "body\n");
        let (_g2, _g1) = (
            deny_descriptor_open(&v2_skill.join("SKILL.md")),
            deny_descriptor_open(&v1_skill.join("SKILL.md")),
        );

        assert_eq!(count(&root), 2);
        let mut notes = Notes::default();
        let items = scan(&root, &mut notes);
        for name in ["no-attrs-v2", "no-attrs-v1"] {
            let item = items.iter().find(|i| i.name == name).unwrap();
            assert!(
                item.unavailable
                    .as_deref()
                    .is_some_and(|w| w.contains("SKILL.md could not be read"))
            );
        }
        let warnings = warn_texts(notes);
        for prefix in [
            "skills/custom%3Aapp/no-attrs-v2/SKILL.md: could not be read",
            "skills/no-attrs-v1/SKILL.md: could not be read",
        ] {
            assert!(
                warnings.iter().any(|w| w.starts_with(prefix)),
                "{warnings:?}"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_skipped_skill_link_warnings_are_capped_with_summary() {
        let tmp = tempfile::tempdir().unwrap();
        let (root, outside) = (tmp.path().join("canopy"), tmp.path().join("outside"));
        let source = root.join("skills").join("custom%3Aapp");
        fs::create_dir_all(&source).unwrap();
        fs::create_dir_all(&outside).unwrap();
        let script = "for ($i = 0; $i -lt 40; $i++) { $n = 'link-{0:D2}' -f $i; New-Item -ItemType Junction -Path (Join-Path $env:FLEET_TEST_SRC $n) -Target $env:FLEET_TEST_TARGET | Out-Null }";
        let status = run_hidden(
            "powershell.exe",
            &["-NoProfile", "-NonInteractive", "-Command", script],
            &[("FLEET_TEST_SRC", &source), ("FLEET_TEST_TARGET", &outside)],
        );
        assert!(status.success(), "junction batch creation failed: {status}");

        let mut notes = Notes::default();
        let _ = scan(&root, &mut notes);
        let warnings = warn_texts(notes);
        assert_eq!(
            warnings.len(),
            MAX_SKIPPED_LINK_WARNINGS + 1,
            "{warnings:?}"
        );
        assert_eq!(
            warnings.last().map(String::as_str),
            Some("skills: ... and 8 more skipped link(s)")
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_nested_links_match_staging_rejection_and_exclusions() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("canopy");
        let source = root.join("skills").join("custom%3Aapp");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(&outside).unwrap();

        let has_link = source.join("has-link");
        write_skill(&has_link, "body");
        make_test_junction(&has_link.join("refs-link"), &outside);

        let excluded_link = source.join("excluded-link");
        write_skill(&excluded_link, "body");
        make_test_junction(&excluded_link.join(".git"), &outside);
        fs::create_dir_all(excluded_link.join("__pycache__")).unwrap();
        make_test_junction(&excluded_link.join("__pycache__").join("inner"), &outside);

        let deep = source.join("d");
        let mut deep_dir = deep.clone();
        for _ in 0..64 {
            deep_dir.push("a");
        }
        fs::create_dir_all(&deep_dir).unwrap();
        fs::write(deep.join("SKILL.md"), "body").unwrap();
        make_test_junction(&deep_dir.join("l"), &outside);
        assert!(
            fleet_plugins::read_dir(&deep, &ReadDirOptions::default()).is_err(),
            "staging rejects a nested link at depth 64"
        );

        let mut notes = Notes::default();
        let items = scan(&root, &mut notes);
        let item = |name: &str| items.iter().find(|i| i.name == name).unwrap();
        for name in ["has-link", "d"] {
            let found = item(name);
            assert!(
                found
                    .unavailable
                    .as_deref()
                    .is_some_and(|w| w.contains("symbolic link")),
                "{name}: {:?}",
                found.unavailable
            );
            assert!(
                !found
                    .to_item(fleet_core::import::ImportState::Unavailable, None, None, 0)
                    .selected
            );
        }
        let excluded_item = item("excluded-link");
        assert_eq!(excluded_item.unavailable, None);
        assert!(
            excluded_item
                .to_item(fleet_core::import::ImportState::New, None, None, 0)
                .selected
        );

        let warnings = warn_texts(notes);
        assert!(
            warnings.iter().any(|w| {
                w == "skills/custom%3Aapp/has-link: contains a symbolic link, which fleet does not follow; unavailable"
            }),
            "{warnings:?}"
        );
        assert!(
            warnings.iter().all(|w| !w.contains("excluded-link")),
            "{warnings:?}"
        );
    }

    #[test]
    fn skill_note_segments_escape_control_characters() {
        assert_eq!(
            escape_note_segment("a\x1bb\rc\nd\0e\u{009b}f"),
            r"a\u{1b}b\rc\nd\u{0}e\u{9b}f"
        );
        assert_eq!(
            escape_note_segment(
                "\u{061C}\u{200E}\u{200F}\u{2028}\u{2029}\u{202A}\u{202E}\u{2066}\u{2069}"
            ),
            r"\u{61c}\u{200e}\u{200f}\u{2028}\u{2029}\u{202a}\u{202e}\u{2066}\u{2069}"
        );
        assert_eq!(escape_note_segment("custom%3Aapp"), "custom%3Aapp");

        #[cfg(windows)]
        {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("canopy");
            let source = root.join("skills").join("custom%3Aapp");
            let outside = tmp.path().join("outside");
            fs::create_dir_all(&source).unwrap();
            fs::create_dir_all(&outside).unwrap();
            make_test_junction(&source.join("bad-\u{009b}-link"), &outside);

            let mut notes = Notes::default();
            let _ = scan(&root, &mut notes);
            let warnings = warn_texts(notes);
            assert!(
                warnings.iter().any(|w| {
                    w == r"skills/custom%3Aapp/bad-\u{9b}-link: is a symbolic link, which fleet does not follow; skipped"
                }),
                "{warnings:?}"
            );
            assert!(warnings.iter().all(|w| !w.chars().any(char::is_control)));
        }
    }

    #[test]
    fn unix_scan_keeps_deep_empty_dir_skill_available() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("c");
        let skill = root.join("skills").join("s").join("d");
        write_skill(&skill, "body");
        let mut deep = skill.clone();
        for _ in 0..65 {
            deep.push("a");
        }
        fs::create_dir_all(&deep).unwrap();
        let (files, truncated, nested_link, limit_reason) = count_files_posix(&skill);
        assert_eq!(
            (files, truncated, nested_link, limit_reason),
            (1, true, false, None)
        );
        #[cfg(not(windows))]
        {
            assert!(fleet_plugins::read_dir(&skill, &ReadDirOptions::default()).is_ok());
            let mut notes = Notes::default();
            let items = scan(&root, &mut notes);
            let item = items.iter().find(|i| i.name == "d").unwrap();
            assert_eq!(item.unavailable, None);
            assert!(
                item.facts
                    .iter()
                    .any(|f| f.label == "Files" && f.value == "1+")
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_scan_counts_excluded_entries_toward_limit() {
        let tmp = tempfile::tempdir().unwrap();
        let skill = tmp.path().join("skill");
        write_skill(&skill, "body");
        fs::create_dir_all(skill.join(".git")).unwrap();
        fs::write(skill.join(".git").join("config"), "ignored").unwrap();
        fs::create_dir_all(skill.join("__pycache__")).unwrap();
        fs::write(skill.join(".DS_Store"), "ignored").unwrap();

        let (files, truncated, nested_link, limit) = count_files_windows(&skill, 4, None);
        assert_eq!(
            (files, truncated, nested_link, limit),
            (1, false, false, None)
        );
        let (_, truncated, _, limit) = count_files_windows(&skill, 3, None);
        assert!(truncated);
        assert!(
            limit
                .as_deref()
                .is_some_and(|r| r.contains("maximum entry count"))
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_descriptor_lookup_avoids_enumerating_unrelated_entries() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("cand");
        fs::create_dir_all(&dir).unwrap();
        for i in 0..20 {
            fs::write(dir.join(format!("f{i:02}.txt")), "x").unwrap();
        }
        let h = super::super::files::open_dir_no_follow(&dir).unwrap();
        let mut visited = 0usize;
        assert_eq!(
            find_skill_descriptor_with_limit(&h, 8, Some(&mut visited)).unwrap(),
            SkillDescriptor::Missing
        );
        assert_eq!(visited, 0);
        fs::write(dir.join("SKILL.md"), "body").unwrap();
        assert_eq!(
            find_skill_descriptor_with_limit(&h, 8, Some(&mut visited)).unwrap(),
            SkillDescriptor::Regular
        );
        assert_eq!(visited, 0);
    }

    #[cfg(windows)]
    #[test]
    fn windows_scan_bounds_concurrent_directory_handles_by_depth() {
        let tmp = tempfile::tempdir().unwrap();
        let skill = tmp.path().join("wide");
        write_skill(&skill, "body");
        for i in 0..20 {
            let sub = skill.join(format!("d{i:02}"));
            fs::create_dir_all(&sub).unwrap();
            fs::write(sub.join("a.txt"), "x").unwrap();
        }
        let mut peak_open = 0usize;
        let (files, truncated, nested_link, limit) =
            count_files_windows(&skill, MAX_WALK_ENTRIES, Some(&mut peak_open));
        assert_eq!(
            (files, truncated, nested_link, limit),
            (21, false, false, None)
        );
        assert!(
            peak_open <= 2,
            "peak open dir handles {peak_open} exceeded depth bound"
        );
    }
}
