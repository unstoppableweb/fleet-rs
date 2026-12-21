//! Files a person attaches to a message.
//!
//! A client names the files it attaches in [`TurnInput::attachments`]
//! (paths on the daemon's machine). The daemon validates each one, copies it
//! into a folder it owns for the session (`$FLEET_HOME/attachments/<session>`)
//! and replaces the request with a [`ContentBlock::Resource`] whose
//! `attachment` carries what clients show: the original name, the
//! [`AttachmentKind`], the media type and the size. Harnesses only ever see
//! the resolved blocks; how each one delivers them (inline image blocks, local
//! image inputs, paths in the prompt) is the adapter's business.
//!
//! The limits here are the daemon's; clients check the same numbers to say
//! so before sending.
//!
//! [`TurnInput::attachments`]: crate::event::TurnInput::attachments
//! [`ContentBlock::Resource`]: crate::event::ContentBlock::Resource

pub mod paths;

use std::fmt;
use std::path::PathBuf;

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

/// Most files one message can carry.
pub const MAX_PER_MESSAGE: usize = 10;
/// Largest file the daemon copies (32 MiB).
pub const MAX_FILE_BYTES: u64 = 32 * 1024 * 1024;
/// Most bytes one message's attachments add up to (64 MiB).
pub const MAX_MESSAGE_BYTES: u64 = 64 * 1024 * 1024;
/// Largest upload `stage_attachment` takes (6 MiB): the bytes travel in one
/// protocol frame, whose cap is 8 MiB.
pub const MAX_STAGED_BYTES: usize = 6 * 1024 * 1024;
/// Most uploads a session holds that were not sent yet.
pub const MAX_STAGED_PER_SESSION: usize = 32;
/// Largest image an adapter sends inline as image data (3.75 MB, which is
/// 5 MB once base64 encoded: the Messages API's limit per image). A larger
/// image reaches the agent as a path it can read like any other file.
pub const MAX_INLINE_IMAGE_BYTES: u64 = 3_750_000;
/// Longest file name kept, in bytes (the usual filesystem limit).
pub const MAX_NAME_BYTES: usize = 255;

/// What kind of file an attachment is, for delivery and display.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentKind {
    /// A raster image an agent can look at inline: PNG, JPEG, GIF or WebP,
    /// recognized by its content, not its name.
    Image,
    /// Any other file; the agent reads it from its path.
    File,
    /// A kind this build does not know (sent by a newer daemon).
    #[serde(other)]
    Other,
}

impl AttachmentKind {
    /// Lower-case label for lists and logs.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::File | Self::Other => "file",
        }
    }
}

/// What clients show about an attached file. The daemon fills it in; a
/// client never sets it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Attachment {
    /// The file's name as the person attached it (`Screenshot 1.png`).
    pub name: CompactString,
    /// Image or file.
    pub kind: AttachmentKind,
    /// Media type (`image/png`, `application/pdf`; `application/octet-stream`
    /// when unknown).
    pub mime: CompactString,
    /// Size in bytes.
    pub size: u64,
}

/// One file a client attaches to a message: a path on the daemon's machine.
///
/// Either a file of the person's (the daemon copies it when the message is
/// sent) or the path `stage_attachment` answered for uploaded bytes (a pasted
/// screenshot). Symlinks are followed once; folders, devices and fleet's own
/// data are refused.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AttachmentRequest {
    /// Absolute path.
    pub path: PathBuf,
    /// The name to show, when it is not the file's own (an upload keeps the
    /// name it was staged with: `Screenshot 1.png`, not the stored
    /// `screenshot-1.png`). 1 to [`MAX_NAME_BYTES`] bytes, no control
    /// characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl AttachmentRequest {
    /// A request for `path`, shown by its file name.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            name: None,
        }
    }

    /// The request shown as `name`.
    #[must_use]
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
}

/// The media type of a raster image an agent can view inline, from the
/// file's first bytes: PNG, JPEG, GIF or WebP. `None` for anything else.
#[must_use]
pub fn sniff_image(head: &[u8]) -> Option<&'static str> {
    match head {
        [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, ..] => Some("image/png"),
        [0xff, 0xd8, 0xff, ..] => Some("image/jpeg"),
        [b'G', b'I', b'F', b'8', b'7' | b'9', b'a', ..] => Some("image/gif"),
        [
            b'R',
            b'I',
            b'F',
            b'F',
            _,
            _,
            _,
            _,
            b'W',
            b'E',
            b'B',
            b'P',
            ..,
        ] => Some("image/webp"),
        _ => None,
    }
}

/// How many leading bytes [`classify`] needs.
pub const SNIFF_BYTES: usize = 16;

/// The kind and media type of a file named `name` whose first bytes are
/// `head` (at least [`SNIFF_BYTES`] of them when the file has that many).
#[must_use]
pub fn classify(name: &str, head: &[u8]) -> (AttachmentKind, &'static str) {
    match sniff_image(head) {
        Some(mime) => (AttachmentKind::Image, mime),
        None => (AttachmentKind::File, mime_for_name(name)),
    }
}

/// A media type guessed from a file name's extension, for files that are not
/// inline images. `application/octet-stream` when the extension is unknown.
#[must_use]
pub fn mime_for_name(name: &str) -> &'static str {
    let Some((_, ext)) = name.rsplit_once('.') else {
        return "application/octet-stream";
    };
    match ext.to_ascii_lowercase().as_str() {
        "md" | "markdown" => "text/markdown",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        "css" => "text/css",
        "json" => "application/json",
        "yaml" | "yml" => "application/yaml",
        "toml" => "application/toml",
        "xml" => "application/xml",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        "tif" | "tiff" => "image/tiff",
        "heic" => "image/heic",
        "txt" | "log" | "rs" | "py" | "js" | "ts" | "tsx" | "jsx" | "go" | "java" | "c" | "h"
        | "cpp" | "sh" | "rb" | "swift" | "kt" | "sql" => "text/plain",
        _ => "application/octet-stream",
    }
}

/// The name a copy is stored under (Canopy's rule): the stem lower-cased with
/// every run of characters outside `[a-z0-9]` turned into one `-`, and the
/// extension kept when it is 1 to 16 ASCII letters or digits. An empty stem
/// becomes `attachment`, and on Windows a reserved DOS device stem gets a
/// `file-` prefix. The result is at most [`MAX_NAME_BYTES`] bytes and never
/// contains a path separator, so it is safe to join to a directory.
///
/// `Screenshot 2026-11-04 at 10.00.00.png` → `screenshot-2026-11-04-at-10-00-00.png`.
#[must_use]
pub fn disk_name(name: &str) -> String {
    let (stem, ext) = match name.rsplit_once('.') {
        Some((stem, ext))
            if !stem.is_empty()
                && (1..=16).contains(&ext.len())
                && ext.bytes().all(|b| b.is_ascii_alphanumeric()) =>
        {
            (stem, Some(ext))
        }
        _ => (name, None),
    };
    let mut out = String::with_capacity(name.len());
    for c in stem.chars().flat_map(char::to_lowercase) {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            out.push(c);
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches('-');
    #[cfg(windows)]
    let mut stem = if trimmed.is_empty() {
        "attachment".to_owned()
    } else if crate::slug::is_windows_reserved_name(trimmed) {
        format!("file-{trimmed}")
    } else {
        trimmed.to_owned()
    };
    #[cfg(not(windows))]
    let mut stem = if trimmed.is_empty() {
        "attachment".to_owned()
    } else {
        trimmed.to_owned()
    };
    let suffix = ext.map_or(0, |e| e.len() + 1);
    // Leave room for a collision suffix (`-99`).
    stem.truncate(MAX_NAME_BYTES - suffix - 4);
    match ext {
        Some(ext) => format!("{stem}.{ext}"),
        None => stem,
    }
}

/// A byte count for people: `812 B`, `4.1 KB`, `3.2 MB` (powers of 1,024,
/// one decimal; Canopy's popover format).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Size(pub u64);

impl fmt::Display for Size {
    #[expect(
        clippy::cast_precision_loss,
        reason = "one decimal of a file size; exactness beyond 2^52 bytes is moot"
    )]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const KB: u64 = 1024;
        const MB: u64 = KB * 1024;
        const GB: u64 = MB * 1024;
        let n = self.0;
        match n {
            0..KB => write!(f, "{n} B"),
            KB..MB => write!(f, "{:.1} KB", n as f64 / KB as f64),
            MB..GB => write!(f, "{:.1} MB", n as f64 / MB as f64),
            _ => write!(f, "{:.1} GB", n as f64 / GB as f64),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn images_are_recognized_by_content() {
        let png = [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0, 0];
        assert_eq!(sniff_image(&png), Some("image/png"));
        assert_eq!(sniff_image(&[0xff, 0xd8, 0xff, 0xe0]), Some("image/jpeg"));
        assert_eq!(sniff_image(b"GIF89a...."), Some("image/gif"));
        assert_eq!(sniff_image(b"RIFF\0\0\0\0WEBPVP8 "), Some("image/webp"));
        assert_eq!(sniff_image(b"%PDF-1.7"), None);
        assert_eq!(sniff_image(b""), None);
        // A `.png` that is really text is a file.
        assert_eq!(
            classify("fake.png", b"hello"),
            (AttachmentKind::File, "image/png")
        );
        assert_eq!(classify("shot", &png), (AttachmentKind::Image, "image/png"));
        assert_eq!(
            classify("notes.MD", b"# hi"),
            (AttachmentKind::File, "text/markdown")
        );
        assert_eq!(
            classify("blob", b"\0\0"),
            (AttachmentKind::File, "application/octet-stream")
        );
    }

    #[test]
    fn disk_names_follow_canopys_rule() {
        assert_eq!(
            disk_name("Screenshot 2026-11-04 at 10.00.00.png"),
            "screenshot-2026-11-04-at-10-00-00.png"
        );
        assert_eq!(disk_name("Report (final).PDF"), "report-final.PDF");
        assert_eq!(disk_name("../../etc/passwd"), "etc-passwd");
        assert_eq!(disk_name(".env"), "env");
        assert_eq!(disk_name("日本語.txt"), "attachment.txt");
        assert_eq!(disk_name(""), "attachment");
        assert_eq!(disk_name("a.tar.gz"), "a-tar.gz");
        assert_eq!(disk_name("weird.ext/../x"), "weird-ext-x");
        let long = format!("{}.txt", "a".repeat(400));
        let name = disk_name(&long);
        assert!(name.len() <= MAX_NAME_BYTES - 4);
        assert_eq!(
            std::path::Path::new(&name).extension(),
            Some("txt".as_ref())
        );
        for name in ["a/b", "a\\b", "..", "\0"] {
            let out = disk_name(name);
            assert!(!out.contains(['/', '\\', '\0']) && out != "..", "{out}");
        }
        assert_eq!(disk_name("NUL.tar.gz"), "nul-tar.gz");
        assert_eq!(disk_name("con-2.txt"), "con-2.txt");
        assert_eq!(disk_name("foo."), "foo");
        assert_eq!(disk_name("foo ."), "foo");
        #[cfg(windows)]
        {
            assert_eq!(disk_name("CON.txt"), "file-con.txt");
            assert_eq!(disk_name("nul.png"), "file-nul.png");
            assert_eq!(disk_name("PRN"), "file-prn");
            assert_eq!(disk_name("AUX."), "file-aux");
            assert_eq!(disk_name("aux "), "file-aux");
            assert_eq!(disk_name("COM1.dat"), "file-com1.dat");
            assert_eq!(disk_name("LPT0"), "file-lpt0");
            assert_eq!(disk_name("LPT9 .log"), "file-lpt9.log");
            for reserved in [
                "CON.txt",
                "nul.png",
                "PRN",
                "AUX.",
                "aux ",
                "COM1.dat",
                "LPT0",
                "LPT9 .log",
                "foo.",
            ] {
                let out = disk_name(reserved);
                assert!(!crate::slug::is_windows_reserved_name(&out), "{out}");
                assert!(!out.ends_with(['.', ' ']), "{out}");
                assert_eq!(disk_name(&out), out, "idempotent for {out}");
            }
        }
        #[cfg(not(windows))]
        {
            assert_eq!(disk_name("con.txt"), "con.txt");
            assert_eq!(disk_name("CON.txt"), "con.txt");
            assert_eq!(disk_name("aux"), "aux");
            assert_eq!(disk_name("COM1.dat"), "com1.dat");
        }
        for ok in [
            "con2.txt",
            "console.log",
            "null.json",
            "com0.txt",
            "com10.dat",
            "lpt10.txt",
            "my-con.md",
        ] {
            assert_eq!(disk_name(ok), ok, "{ok}");
        }
    }

    #[test]
    fn sizes_read_like_canopys() {
        assert_eq!(Size(812).to_string(), "812 B");
        assert_eq!(Size(4200).to_string(), "4.1 KB");
        assert_eq!(Size(3_355_443).to_string(), "3.2 MB");
    }

    #[test]
    fn an_unknown_kind_decodes_as_other() {
        let kind: AttachmentKind = serde_json::from_str("\"video\"").unwrap();
        assert_eq!(kind, AttachmentKind::Other);
    }
}
