//! Unpadded base64url (RFC 4648 §5), as Canopy writes and reads it (wire spec,
//! "Conventions").
//!
//! Fleet always writes the canonical form. Canopy reads two ways, and so does
//! this module:
//! - [`decode_canonical`]: exact length, zero unused trailing bits
//!   (`decodeCanonicalBase64url`, used for pairing proofs and secrets);
//! - [`decode_lenient`]: what Node's `Buffer.from(s, 'base64url')` does for
//!   alphabet-only input (whole bytes only, leftover bits ignored), used for the
//!   handshake fields, whose decoded bytes enter the transcript as received.

use std::sync::LazyLock;

use data_encoding::{BASE64URL_NOPAD, Encoding, Specification};

/// The URL-safe alphabet with trailing-bit checks off, for [`decode_lenient`].
static LENIENT: LazyLock<Option<Encoding>> = LazyLock::new(|| {
    let mut spec = Specification::new();
    spec.symbols
        .push_str(BASE64URL_NOPAD.specification().symbols.as_str());
    spec.check_trailing_bits = false;
    spec.encoding().ok()
});

/// Encodes bytes as canonical unpadded base64url.
pub fn encode(bytes: &[u8]) -> String {
    BASE64URL_NOPAD.encode(bytes)
}

/// Decodes canonical unpadded base64url of exactly `N` bytes.
///
/// Refuses any other length, any character outside the alphabet, padding, and
/// non-zero unused trailing bits.
pub fn decode_canonical<const N: usize>(value: &str) -> Option<[u8; N]> {
    if value.len() != (N * 8).div_ceil(6) {
        return None;
    }
    BASE64URL_NOPAD
        .decode(value.as_bytes())
        .ok()?
        .try_into()
        .ok()
}

/// Decodes unpadded base64url the way Node does for alphabet-only input.
///
/// Returns `floor(len * 6 / 8)` bytes and ignores leftover bits. Returns `None`
/// for any character outside the alphabet (Canopy's schemas refuse those
/// before decoding, `/^[A-Za-z0-9_-]+$/`).
pub fn decode_lenient(value: &str) -> Option<Vec<u8>> {
    let bytes = value.as_bytes();
    if !bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return None;
    }
    // A lone final character carries fewer than 8 bits: Node drops it.
    let whole = if bytes.len() % 4 == 1 {
        &bytes[..bytes.len() - 1]
    } else {
        bytes
    };
    LENIENT.as_ref()?.decode(whole).ok()
}
