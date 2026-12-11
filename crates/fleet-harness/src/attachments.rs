//! Delivering attached files to agents: the pieces every adapter shares.
//!
//! By the time a [`TurnInput`] reaches an adapter, the daemon has copied each
//! attached file into a folder it owns and turned it into an attached
//! [`ContentBlock::Resource`] ([`ContentBlock::as_attachment`]). An adapter
//! then sends each one in the richest form its agent takes:
//!
//! - an inline image (base64 data), when the agent takes images and the file
//!   is a small enough PNG, JPEG, GIF or WebP ([`read_inline_image`]);
//! - otherwise its absolute path, listed in Canopy's attachment block at the
//!   head of the prompt text ([`preamble`]), which the agent reads with its
//!   own tools. The block is Canopy's exact text, so agents see what they see
//!   there.
//!
//! The transcript keeps the person's own text and the attached blocks; the
//! block is wire text only. An agent that echoes the prompt (Codex) has it
//! taken back out with [`split_preamble`].

use std::path::Path;

use fleet_core::attachment::{
    Attachment, AttachmentKind, MAX_INLINE_IMAGE_BYTES, SNIFF_BYTES, sniff_image,
};
use fleet_core::event::{ContentBlock, TurnInput};

/// The first line of the attachment block.
pub const PREAMBLE_HEAD: &str =
    "<system_instruction>Review these attachments before responding to the user message:";
/// The block's closing tag.
pub const PREAMBLE_TAIL: &str = "</system_instruction>";

/// Canopy's attachment block for `paths`, one absolute path per line, or
/// `None` when there are none:
///
/// ```text
/// <system_instruction>Review these attachments before responding to the user message:
/// /abs/path/one.png
/// /abs/path/two.pdf
/// </system_instruction>
/// ```
#[must_use]
pub fn preamble<S: AsRef<str>>(paths: impl IntoIterator<Item = S>) -> Option<String> {
    let mut out = String::new();
    for path in paths {
        if out.is_empty() {
            out.push_str(PREAMBLE_HEAD);
        }
        out.push('\n');
        out.push_str(path.as_ref());
    }
    if out.is_empty() {
        return None;
    }
    out.push('\n');
    out.push_str(PREAMBLE_TAIL);
    Some(out)
}

/// `text` led by the attachment block and a blank line (Canopy's
/// `buildSubmittedMessageText`); `text` alone when there is no block, and the
/// block alone when there is no text.
#[must_use]
pub fn prefix_text(preamble: Option<&str>, text: &str) -> String {
    match (preamble, text.is_empty()) {
        (None, _) => text.to_owned(),
        (Some(block), true) => block.to_owned(),
        (Some(block), false) => format!("{block}\n\n{text}"),
    }
}

/// Splits a prompt that starts with an attachment block into the block's
/// paths and the rest of the text (the person's own). `None` when `text` does
/// not start with one.
#[must_use]
pub fn split_preamble(text: &str) -> Option<(Vec<&str>, &str)> {
    let body = text.strip_prefix(PREAMBLE_HEAD)?.strip_prefix('\n')?;
    let end = body.find(PREAMBLE_TAIL)?;
    let paths = body[..end].lines().filter(|l| !l.is_empty()).collect();
    let rest = &body[end + PREAMBLE_TAIL.len()..];
    let rest = rest.strip_prefix("\n\n").unwrap_or(rest);
    Some((paths, rest))
}

/// The attached files of `input`, in order: each one's absolute path and
/// metadata.
pub fn attached(
    input: &TurnInput,
) -> impl Iterator<Item = (std::borrow::Cow<'_, str>, &Attachment)> {
    input.content.iter().filter_map(ContentBlock::as_attachment)
}

/// An image read for inline delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineImage {
    /// Media type, from the file's content (`image/png`, `image/jpeg`,
    /// `image/gif` or `image/webp`).
    pub mime: &'static str,
    /// The bytes, base64 (standard alphabet, padded).
    pub data: String,
}

/// Whether an attachment may go inline: an image kind within
/// [`MAX_INLINE_IMAGE_BYTES`]. The file itself is checked again when read.
#[must_use]
pub const fn inline_candidate(meta: &Attachment) -> bool {
    matches!(meta.kind, AttachmentKind::Image) && meta.size <= MAX_INLINE_IMAGE_BYTES
}

/// Verifies the session's prepared attachment and, if supported, reads its image.
/// `Ok(None)` permits path delivery of that verified copy only.
///
/// # Errors
///
/// A missing, foreign, replaced, or unreadable copy refuses the entire delivery.
pub async fn read_inline_image(
    session: fleet_core::SessionId,
    input: &TurnInput,
    path: &str,
    meta: &Attachment,
    takes_images: bool,
) -> Result<Option<InlineImage>, crate::HarnessError> {
    let refused = || {
        crate::HarnessError::Unsupported("cannot verify this session's attachment").not_dispatched()
    };
    let copy = input
        .meta
        .stored_copy(session, Path::new(path))
        .ok_or_else(refused)?
        .clone();
    let candidate = takes_images && inline_candidate(meta);
    tokio::task::spawn_blocking(move || {
        let size = copy.verified_size()?;
        if !candidate || size > MAX_INLINE_IMAGE_BYTES {
            return Ok(None);
        }
        let (actual, bytes) = copy.prefix(usize::try_from(size).map_err(std::io::Error::other)?)?;
        if actual != size {
            return Err(std::io::Error::other("attachment changed"));
        }
        if let Some(mime) = sniff_image(&bytes[..bytes.len().min(SNIFF_BYTES)]) {
            Ok(Some(InlineImage {
                mime,
                data: data_encoding::BASE64.encode(&bytes),
            }))
        } else {
            copy.verified_size()?;
            Ok(None)
        }
    })
    .await
    .map_err(|_| refused())?
    .map_err(|_: std::io::Error| refused())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_block_is_canopys_text() {
        let block = preamble(["/a/one.png", "/a/two.pdf"]).unwrap();
        assert_eq!(
            block,
            "<system_instruction>Review these attachments before responding to the user message:\n\
             /a/one.png\n/a/two.pdf\n</system_instruction>"
        );
        assert_eq!(preamble::<&str>([]), None);
        let text = prefix_text(Some(&block), "what is this?");
        assert!(text.ends_with("</system_instruction>\n\nwhat is this?"));
        assert_eq!(prefix_text(None, "hi"), "hi");
        assert_eq!(prefix_text(Some(&block), ""), block);
    }

    #[test]
    fn a_block_splits_back_into_paths_and_text() {
        let block = preamble(["/a/one.png", "/a/two.pdf"]).unwrap();
        let text = prefix_text(Some(&block), "what is this?\n\nsecond paragraph");
        let (paths, rest) = split_preamble(&text).unwrap();
        assert_eq!(paths, ["/a/one.png", "/a/two.pdf"]);
        assert_eq!(rest, "what is this?\n\nsecond paragraph");
        let (paths, rest) = split_preamble(&block).unwrap();
        assert_eq!((paths.len(), rest), (2, ""));
        assert_eq!(split_preamble("plain text"), None);
        assert_eq!(split_preamble(PREAMBLE_HEAD), None);
    }

    fn meta(kind: AttachmentKind, size: u64) -> Attachment {
        Attachment {
            name: "x".into(),
            kind,
            mime: "image/png".into(),
            size,
        }
    }

    #[tokio::test]
    async fn an_inline_image_requires_its_own_prepared_copy() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("sample.png");
        std::fs::write(&path, b"\x89PNG\r\n\x1a\n").unwrap();
        assert!(
            read_inline_image(
                fleet_core::SessionId::new(),
                &TurnInput::default(),
                path.to_str().unwrap(),
                &meta(AttachmentKind::Image, 8),
                true
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn only_small_real_images_go_inline() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().canonicalize().unwrap();
        let owner = fleet_core::SessionId::new();
        let dir = home.join("attachments").join(owner.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let mut input = TurnInput::default();
        let bind = |path: &Path| {
            fleet_core::attachment::paths::PreparedAttachment::bind(
                &home,
                owner,
                path,
                std::fs::File::open(path).unwrap(),
            )
            .unwrap()
        };
        let png = dir.join("a.png");
        let mut bytes = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
        bytes.extend_from_slice(&[1, 2, 3]);
        std::fs::write(&png, &bytes).unwrap();
        input.meta.add_copy(bind(&png));
        let path = png.to_str().unwrap();
        let image = read_inline_image(owner, &input, path, &meta(AttachmentKind::Image, 11), true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(image.mime, "image/png");
        assert_eq!(image.data, data_encoding::BASE64.encode(&bytes));
        // A file kind, an oversized one, or bytes that are not an image: a path.
        assert_eq!(
            read_inline_image(owner, &input, path, &meta(AttachmentKind::File, 11), true)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            read_inline_image(
                owner,
                &input,
                path,
                &meta(AttachmentKind::Image, MAX_INLINE_IMAGE_BYTES + 1),
                true
            )
            .await
            .unwrap(),
            None
        );
        let text = dir.join("b.png");
        std::fs::write(&text, b"not an image").unwrap();
        input.meta.add_copy(bind(&text));
        assert_eq!(
            read_inline_image(
                owner,
                &input,
                text.to_str().unwrap(),
                &meta(AttachmentKind::Image, 12),
                true
            )
            .await
            .unwrap(),
            None
        );
        // A link is not followed.
        #[cfg(unix)]
        {
            let link = dir.join("link.png");
            std::os::unix::fs::symlink(&png, &link).unwrap();
            assert!(
                read_inline_image(
                    owner,
                    &input,
                    link.to_str().unwrap(),
                    &meta(AttachmentKind::Image, 11),
                    true
                )
                .await
                .is_err()
            );
        }
    }
}
