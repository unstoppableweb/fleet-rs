//! Item payload encoding for the `items.data` column.
//!
//! # Format
//!
//! Every payload starts with a one-byte format tag:
//!
//! | tag | rest of the payload |
//! |---|---|
//! | `0x01` | named-field `MessagePack` of the [`Item`] |
//! | `0x02` | `u32` little-endian length of the decompressed `MessagePack`, then a zstd frame of it |
//!
//! New rows are `0x01`, or `0x02` when the `MessagePack` is longer than
//! [`COMPRESS_ABOVE`] and compression actually shrinks it (zstd level 3, like
//! Zed's thread store). Rows written before tags existed are bare
//! named-field `MessagePack` maps; a map header (`0x80..=0x8f`, `0xde`,
//! `0xdf`) can never be a tag, so they still decode ([`decode_item`]
//! recognizes them by their first byte).
//!
//! Compression contexts are per thread (creating one costs far more than a
//! small compression), so encoding on any caller thread and decoding on the
//! read pool both reuse theirs.

use std::cell::RefCell;

use fleet_core::event::Item;

use crate::error::{Result, StoreError};

/// Payload tag: plain `MessagePack`.
pub const TAG_MSGPACK: u8 = 0x01;
/// Payload tag: length-prefixed zstd frame of `MessagePack`.
pub const TAG_ZSTD: u8 = 0x02;
/// `MessagePack` longer than this many bytes is compressed.
pub const COMPRESS_ABOVE: usize = 1024;
/// zstd level used for item payloads.
pub const ZSTD_LEVEL: i32 = 3;
/// Largest decompressed payload accepted on read (corruption guard).
pub(crate) const MAX_DECODED: usize = 64 << 20;

thread_local! {
    static COMPRESSOR: RefCell<Option<zstd::bulk::Compressor<'static>>> = const { RefCell::new(None) };
    static DECOMPRESSOR: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

fn io(err: &std::io::Error) -> StoreError {
    StoreError::Serde(format!("zstd: {err}"))
}

fn compress(data: &[u8]) -> Result<Vec<u8>> {
    COMPRESSOR.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            *slot = Some(zstd::bulk::Compressor::new(ZSTD_LEVEL).map_err(|e| io(&e))?);
        }
        match slot.as_mut() {
            Some(c) => c.compress(data).map_err(|e| io(&e)),
            None => Err(StoreError::Serde("zstd compressor unavailable".into())),
        }
    })
}

fn decompress(data: &[u8], len: usize) -> Result<Vec<u8>> {
    DECOMPRESSOR.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            *slot = Some(zstd::bulk::Decompressor::new().map_err(|e| io(&e))?);
        }
        match slot.as_mut() {
            Some(d) => d.decompress(data, len).map_err(|e| io(&e)),
            None => Err(StoreError::Serde("zstd decompressor unavailable".into())),
        }
    })
}

/// Encodes `item` for storage (see the module docs for the format).
///
/// # Errors
///
/// A `MessagePack` or zstd failure.
pub fn encode_item(item: &Item) -> Result<Vec<u8>> {
    if item.hosted_message_id.is_some() {
        let mut clean = item.clone();
        clean.hosted_message_id = None;
        return encode(&clean);
    }
    encode(item)
}

/// Encodes `value` in the item format (tagged named-field `MessagePack`,
/// zstd above the threshold): the format of other bounded-read rows too.
///
/// # Errors
///
/// A `MessagePack` or zstd failure.
pub fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(512);
    buf.push(TAG_MSGPACK);
    rmp_serde::encode::write_named(&mut buf, value)?;
    let raw_len = buf.len() - 1;
    if raw_len <= COMPRESS_ABOVE {
        return Ok(buf);
    }
    let packed = compress(&buf[1..])?;
    if packed.len() + 4 >= raw_len {
        // Incompressible: keep the plain form.
        return Ok(buf);
    }
    let len = u32::try_from(raw_len)
        .map_err(|_| StoreError::Serde("item payload exceeds 4 GiB".into()))?;
    let mut out = Vec::with_capacity(5 + packed.len());
    out.push(TAG_ZSTD);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&packed);
    Ok(out)
}

/// The size `data` decodes to, read from its header without decoding it
/// (the zstd form records it; the plain and legacy forms are their own
/// size).
///
/// # Errors
///
/// [`StoreError::Corrupt`] for a truncated zstd header.
pub fn decoded_len(data: &[u8]) -> Result<usize> {
    match data.first() {
        Some(&TAG_ZSTD) => {
            let header: [u8; 4] = data
                .get(1..5)
                .and_then(|h| h.try_into().ok())
                .ok_or_else(|| StoreError::Corrupt("truncated zstd item header".into()))?;
            Ok(u32::from_le_bytes(header) as usize)
        }
        _ => Ok(data.len()),
    }
}

/// Decodes a stored payload: tagged (plain or zstd) or legacy untagged.
///
/// # Errors
///
/// [`StoreError::Corrupt`] for an unknown tag or a bad length;
/// [`StoreError::Serde`] when the payload does not decode.
pub fn decode_item(data: &[u8]) -> Result<Item> {
    // The caller gets the item as the person sees it, not the stored bytes.
    // Rows from before the note was taken off at the write can hold it.
    Ok(fleet_core::handoff::without_focus_note(decode(data)?))
}

/// Decodes a payload [`encode`] wrote (or a legacy untagged item).
///
/// # Errors
///
/// As [`decode_item`].
pub fn decode<T: serde::de::DeserializeOwned>(data: &[u8]) -> Result<T> {
    match data.first() {
        Some(&TAG_MSGPACK) => Ok(rmp_serde::from_slice(&data[1..])?),
        Some(&TAG_ZSTD) => {
            let header: [u8; 4] = data
                .get(1..5)
                .and_then(|h| h.try_into().ok())
                .ok_or_else(|| StoreError::Corrupt("truncated zstd item header".into()))?;
            let len = u32::from_le_bytes(header) as usize;
            if len > MAX_DECODED {
                return Err(StoreError::Corrupt(format!("item payload of {len} bytes")));
            }
            let raw = decompress(&data[5..], len)?;
            Ok(rmp_serde::from_slice(&raw)?)
        }
        // Legacy rows: a bare MessagePack map (fixmap / map16 / map32).
        Some(0x80..=0x8f | 0xde | 0xdf) => Ok(rmp_serde::from_slice(data)?),
        Some(tag) => Err(StoreError::Corrupt(format!(
            "unknown item format tag {tag:#04x}"
        ))),
        None => Err(StoreError::Corrupt("empty item payload".into())),
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::event::{ContentBlock, ItemBody, Role};
    use fleet_core::{ItemId, TurnId};

    use super::*;

    fn item(text: String) -> Item {
        Item {
            id: ItemId::new(),
            turn: Some(TurnId::new()),
            body: ItemBody::Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text { text }],
            },
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    #[test]
    fn small_items_are_tagged_plain_and_round_trip() {
        let item = item("hello".into());
        let bytes = encode_item(&item).unwrap();
        assert_eq!(bytes[0], TAG_MSGPACK);
        assert_eq!(decode_item(&bytes).unwrap(), item);
    }

    #[test]
    fn large_compressible_items_are_zstd_and_smaller() {
        let item = item("the quick brown fox ".repeat(2_000));
        let bytes = encode_item(&item).unwrap();
        assert_eq!(bytes[0], TAG_ZSTD);
        assert!(bytes.len() < 4_000, "{} bytes", bytes.len());
        assert_eq!(decode_item(&bytes).unwrap(), item);
    }

    #[test]
    fn legacy_untagged_rows_still_decode() {
        for text in ["legacy".to_owned(), "x".repeat(70_000)] {
            let item = item(text);
            let mut bare = Vec::new();
            rmp_serde::encode::write_named(&mut bare, &item).unwrap();
            assert!(matches!(bare[0], 0x80..=0x8f | 0xde | 0xdf));
            assert_eq!(decode_item(&bare).unwrap(), item);
        }
    }

    #[test]
    fn corrupt_payloads_are_errors_not_panics() {
        assert!(decode_item(&[]).is_err());
        assert!(decode_item(&[0x7f, 1, 2]).is_err());
        assert!(decode_item(&[TAG_ZSTD, 1]).is_err());
        assert!(decode_item(&[TAG_ZSTD, 0xff, 0xff, 0xff, 0xff, 0, 0]).is_err());
        let mut good = encode_item(&item("y".repeat(5_000))).unwrap();
        good.truncate(good.len() - 3);
        assert!(decode_item(&good).is_err());
    }

    #[test]
    fn encode_item_never_persists_hosted_message_id() {
        let mut with_hosted = item("hello".into());
        with_hosted.hosted_message_id = Some("hosted-msg-secret-alias".into());
        let bytes = encode_item(&with_hosted).unwrap();
        assert!(
            !bytes
                .windows("hosted-msg-secret-alias".len())
                .any(|window| window == b"hosted-msg-secret-alias")
        );
        let decoded = decode_item(&bytes).unwrap();
        assert_eq!(decoded.hosted_message_id, None);
    }
}
