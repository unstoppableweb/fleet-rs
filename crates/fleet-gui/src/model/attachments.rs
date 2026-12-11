//! The composer's attachment tray: the files a message will carry.
//!
//! Files arrive three ways (Canopy's): dropped from Finder, pasted (file URLs
//! copied in Finder, or raw image data such as a screenshot) and picked with
//! the `+` button or `Cmd-U`. A path is looked at off the UI thread
//! ([`probe`]: its size, whether it is a folder, and its first bytes for the
//! kind); pasted image bytes are held here until the message is sent, when
//! the bridge uploads them (`stage_attachment`).
//!
//! The tray checks the daemon's limits (`fleet_core::attachment`) as files
//! arrive, so the composer says what was left out and why before anything is
//! sent; the daemon checks again. A path already in the tray is not added
//! twice.

use std::fs::File;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::attachment::{
    AttachmentKind, MAX_FILE_BYTES, MAX_MESSAGE_BYTES, MAX_PER_MESSAGE, MAX_STAGED_BYTES,
    SNIFF_BYTES, Size, classify,
};

/// Where an attachment's bytes come from.
#[derive(Debug, Clone)]
pub enum Source {
    /// A file on disk (dropped, pasted from Finder, picked): the daemon
    /// copies it when the message is sent.
    Path(PathBuf),
    /// Image data from the clipboard, uploaded when the message is sent.
    Pasted {
        /// The bytes.
        bytes: Arc<[u8]>,
        /// A key for the decoded thumbnail the view keeps (the clipboard
        /// image's content hash).
        key: u64,
        /// The staged path and its session, shared with an in-flight send.
        staged: Arc<parking_lot::Mutex<Option<(SessionId, PathBuf)>>>,
    },
}

impl PartialEq for Source {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Path(path), Self::Path(other_path)) => path == other_path,
            (
                Self::Pasted { bytes, key, .. },
                Self::Pasted {
                    bytes: other_bytes,
                    key: other_key,
                    ..
                },
            ) => key == other_key && bytes == other_bytes,
            _ => false,
        }
    }
}

impl Eq for Source {}

/// One file in the tray.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrayItem {
    /// The tray's own id for it (element ids, removal).
    pub id: u64,
    /// The name shown (the file's, or `Pasted image 1.png`).
    pub name: CompactString,
    /// Image or file.
    pub kind: AttachmentKind,
    /// Size in bytes.
    pub size: u64,
    /// Its bytes' origin.
    pub source: Source,
}

/// A file looked at by [`probe`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probed {
    /// Where it is.
    pub path: PathBuf,
    /// Its name.
    pub name: CompactString,
    /// Image or file, from its first bytes.
    pub kind: AttachmentKind,
    /// Size in bytes.
    pub size: u64,
}

/// Why a path cannot be attached, found before sending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// A folder (Canopy cannot take one either).
    Folder(CompactString),
    /// Not a regular file (a device, a socket).
    NotAFile(CompactString),
    /// Gone or unreadable.
    Unreadable(CompactString),
    /// Over [`MAX_FILE_BYTES`].
    TooLarge(CompactString, u64),
}

impl Refusal {
    /// The sentence the composer shows.
    #[must_use]
    pub fn message(&self) -> String {
        match self {
            Self::Folder(name) => format!("{name} is a folder; attach the files in it"),
            Self::NotAFile(name) => format!("{name} is not a regular file"),
            Self::Unreadable(name) => format!("{name} could not be read"),
            Self::TooLarge(name, size) => format!(
                "{name} is {}; a file can be at most {}",
                Size(*size),
                Size(MAX_FILE_BYTES)
            ),
        }
    }
}

/// Looks at `paths` (blocking: run it off the UI thread). Symlinks are
/// followed, like the daemon does.
#[must_use]
pub fn probe(paths: Vec<PathBuf>) -> Vec<Result<Probed, Refusal>> {
    paths.into_iter().map(|path| probe_one(&path)).collect()
}

fn probe_one(path: &Path) -> Result<Probed, Refusal> {
    let name: CompactString = path.file_name().map_or_else(
        || path.to_string_lossy().into(),
        |n| n.to_string_lossy().into(),
    );
    let meta = std::fs::metadata(path).map_err(|_| Refusal::Unreadable(name.clone()))?;
    if meta.is_dir() {
        return Err(Refusal::Folder(name));
    }
    if !meta.is_file() {
        return Err(Refusal::NotAFile(name));
    }
    if meta.len() > MAX_FILE_BYTES {
        return Err(Refusal::TooLarge(name, meta.len()));
    }
    let mut head = Vec::with_capacity(SNIFF_BYTES);
    File::open(path)
        .and_then(|f| f.take(SNIFF_BYTES as u64).read_to_end(&mut head))
        .map_err(|_| Refusal::Unreadable(name.clone()))?;
    let (kind, _) = classify(&name, &head);
    Ok(Probed {
        path: path.to_path_buf(),
        name,
        kind,
        size: meta.len(),
    })
}

/// The attachments of the message being written.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tray {
    items: Vec<TrayItem>,
    next_id: u64,
    /// What the last addition left out, and why (shown under the tray until
    /// the next change).
    error: Option<String>,
    /// How many images were pasted, for their names.
    pasted: u32,
}

impl Tray {
    /// The files, in the order they were added.
    #[must_use]
    pub fn items(&self) -> &[TrayItem] {
        &self.items
    }

    /// Whether there is nothing to attach.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Why the last addition left something out.
    #[must_use]
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Bytes attached so far.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.items.iter().map(|i| i.size).sum()
    }

    /// Whether any attachment is an image.
    #[must_use]
    pub fn has_image(&self) -> bool {
        self.items.iter().any(|i| i.kind == AttachmentKind::Image)
    }

    /// Adds what [`probe`] found, in order, as far as the limits allow; the
    /// first refusal or limit hit is kept as [`Tray::error`]. Returns how
    /// many were added.
    pub fn add_probed(&mut self, found: Vec<Result<Probed, Refusal>>) -> usize {
        self.error = None;
        let mut added = 0;
        for result in found {
            match result {
                Ok(file) => {
                    let duplicate = self
                        .items
                        .iter()
                        .any(|i| matches!(&i.source, Source::Path(p) if *p == file.path));
                    if duplicate {
                        continue;
                    }
                    if self.room_for(file.size) {
                        self.push(file.name, file.kind, file.size, Source::Path(file.path));
                        added += 1;
                    }
                }
                Err(refusal) => self.note(refusal.message()),
            }
        }
        added
    }

    /// Adds pasted image bytes (`ext` is the format's extension, `key` the
    /// thumbnail's). Returns whether it was added (else [`Tray::error`] says
    /// why).
    pub fn add_pasted(&mut self, bytes: Arc<[u8]>, ext: &str, key: u64) -> bool {
        self.error = None;
        let size = bytes.len() as u64;
        if bytes.len() > MAX_STAGED_BYTES {
            self.note(format!(
                "The pasted image is {}; a pasted image can be at most {}. Save it to a file and attach that",
                Size(size),
                Size(MAX_STAGED_BYTES as u64)
            ));
            return false;
        }
        if !self.room_for(size) {
            return false;
        }
        self.pasted += 1;
        let name = CompactString::from(format!("Pasted image {}.{ext}", self.pasted));
        let (kind, _) = classify(&name, &bytes[..bytes.len().min(SNIFF_BYTES)]);
        self.push(
            name,
            kind,
            size,
            Source::Pasted {
                bytes,
                key,
                staged: Arc::default(),
            },
        );
        true
    }

    /// The thumbnail keys of the pasted images.
    pub fn pasted_keys(&self) -> impl Iterator<Item = u64> + '_ {
        self.items.iter().filter_map(|i| match i.source {
            Source::Pasted { key, .. } => Some(key),
            Source::Path(_) => None,
        })
    }

    /// Removes the item `id`.
    pub fn remove(&mut self, id: u64) {
        self.items.retain(|i| i.id != id);
        self.error = None;
    }

    /// Removes the last item (Backspace in an empty box); whether one went.
    pub fn remove_last(&mut self) -> bool {
        self.error = None;
        self.items.pop().is_some()
    }

    /// Notes why something could not be attached (the agent takes no files,
    /// the clipboard could not be read).
    pub fn note(&mut self, message: impl Into<String>) {
        if self.error.is_none() {
            self.error = Some(message.into());
        }
    }

    /// Empties the tray (the message was sent).
    pub fn clear(&mut self) {
        self.items.clear();
        self.error = None;
    }

    fn room_for(&mut self, size: u64) -> bool {
        if self.items.len() >= MAX_PER_MESSAGE {
            self.note(format!(
                "A message can carry at most {MAX_PER_MESSAGE} files"
            ));
            false
        } else if self.total() + size > MAX_MESSAGE_BYTES {
            self.note(format!(
                "Attached files can add up to at most {}",
                Size(MAX_MESSAGE_BYTES)
            ));
            false
        } else {
            true
        }
    }

    fn push(&mut self, name: CompactString, kind: AttachmentKind, size: u64, source: Source) {
        self.next_id += 1;
        self.items.push(TrayItem {
            id: self.next_id,
            name,
            kind,
            size,
            source,
        });
    }
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    use super::*;

    const PNG: [u8; 9] = [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0];

    #[expect(
        clippy::unnecessary_wraps,
        reason = "the tray takes what `probe` answers"
    )]
    fn probed(name: &str, size: u64) -> Result<Probed, Refusal> {
        Ok(Probed {
            path: PathBuf::from(format!("/files/{name}")),
            name: name.into(),
            kind: AttachmentKind::File,
            size,
        })
    }

    #[test]
    fn dropped_paths_are_probed_off_disk() {
        let dir = tempfile::tempdir().unwrap();
        let shot = dir.path().join("shot.png");
        std::fs::write(&shot, PNG).unwrap();
        let notes = dir.path().join("notes.md");
        std::fs::write(&notes, "# hi").unwrap();
        let folder = dir.path().join("folder");
        std::fs::create_dir(&folder).unwrap();
        let found = probe(vec![shot, notes, folder, dir.path().join("gone.txt")]);
        let Ok(image) = &found[0] else { panic!() };
        assert_eq!((image.kind, image.size), (AttachmentKind::Image, 9));
        assert!(matches!(&found[1], Ok(p) if p.kind == AttachmentKind::File && p.size == 4));
        assert_eq!(found[2], Err(Refusal::Folder("folder".into())));
        assert_eq!(found[3], Err(Refusal::Unreadable("gone.txt".into())));

        let mut tray = Tray::default();
        assert_eq!(tray.add_probed(found), 2);
        assert_eq!(tray.items().len(), 2);
        assert_eq!(
            tray.error(),
            Some("folder is a folder; attach the files in it")
        );
        assert!(tray.has_image());
    }

    #[test]
    fn the_same_path_is_added_once() {
        let mut tray = Tray::default();
        tray.add_probed(vec![probed("a.txt", 1)]);
        assert_eq!(
            tray.add_probed(vec![probed("a.txt", 1), probed("b.txt", 1)]),
            1
        );
        assert_eq!(tray.items().len(), 2);
    }

    #[test]
    fn limits_are_said_before_sending() {
        let mut tray = Tray::default();
        let many = (0..=MAX_PER_MESSAGE)
            .map(|n| probed(&format!("{n}.txt"), 1))
            .collect();
        assert_eq!(tray.add_probed(many), MAX_PER_MESSAGE);
        assert_eq!(tray.error(), Some("A message can carry at most 10 files"));

        let mut tray = Tray::default();
        let big = MAX_FILE_BYTES;
        tray.add_probed(vec![probed("a", big), probed("b", big), probed("c", 1)]);
        assert_eq!(tray.items().len(), 2);
        assert_eq!(
            tray.error(),
            Some("Attached files can add up to at most 64.0 MB")
        );

        let refusal = Refusal::TooLarge("huge.bin".into(), MAX_FILE_BYTES + 1);
        assert_eq!(
            refusal.message(),
            "huge.bin is 32.0 MB; a file can be at most 32.0 MB"
        );
    }

    #[test]
    fn pasted_images_are_named_in_turn_and_bounded() {
        let mut tray = Tray::default();
        assert!(tray.add_pasted(Arc::from(PNG.as_slice()), "png", 1));
        assert!(tray.add_pasted(Arc::from(PNG.as_slice()), "png", 2));
        let names: Vec<_> = tray.items().iter().map(|i| i.name.as_str()).collect();
        assert_eq!(names, ["Pasted image 1.png", "Pasted image 2.png"]);
        assert_eq!(tray.items()[0].kind, AttachmentKind::Image);

        let huge: Arc<[u8]> = vec![0u8; MAX_STAGED_BYTES + 1].into();
        assert!(!tray.add_pasted(huge, "png", 3));
        assert_eq!(tray.pasted_keys().collect::<Vec<_>>(), [1, 2]);
        assert!(
            tray.error()
                .unwrap()
                .starts_with("The pasted image is 6.0 MB")
        );
    }

    #[test]
    fn a_staged_path_is_shared_with_a_send_and_dropped_with_the_tray() {
        let mut tray = Tray::default();
        assert!(tray.add_pasted(Arc::from(PNG.as_slice()), "png", 1));
        let Source::Pasted { staged, .. } = tray.items()[0].source.clone() else {
            panic!("expected a pasted image");
        };
        let cached = Some((SessionId::new(), PathBuf::from("staged.png")));
        *staged.lock() = cached.clone();
        let Source::Pasted {
            staged: in_tray, ..
        } = &tray.items()[0].source
        else {
            panic!("expected a pasted image");
        };
        assert_eq!(*in_tray.lock(), cached);
        let cached_upload = Arc::downgrade(in_tray);
        drop(staged);
        tray.clear();
        assert!(cached_upload.upgrade().is_none());
    }

    #[test]
    fn items_are_removed_by_id_or_from_the_end() {
        let mut tray = Tray::default();
        tray.add_probed(vec![probed("a", 1), probed("b", 1), probed("c", 1)]);
        let b = tray.items()[1].id;
        tray.remove(b);
        assert!(tray.remove_last());
        let names: Vec<_> = tray.items().iter().map(|i| i.name.as_str()).collect();
        assert_eq!(names, ["a"]);
        tray.clear();
        assert!(tray.is_empty() && !tray.remove_last());
    }
}
