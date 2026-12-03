//! Length-prefixed frames and the [`FrameCodec`] `tokio_util` codec.
//!
//! ```text
//! +----------------+-----------+----------------------+
//! | len: u32 (BE)  | codec: u8 | payload: len - 1 B   |
//! +----------------+-----------+----------------------+
//! ```
//!
//! `len` counts everything after the length field itself (the codec tag plus
//! the payload), so the smallest legal frame has `len == 1` (an empty
//! payload). `len == 0` and `len > max_frame_len` are protocol errors.
//!
//! Memory is bounded in two ways: nothing is reserved for a frame whose
//! declared length exceeds the limit, and for a legal-but-incomplete frame the
//! decoder reserves at most [`RESERVE_STEP`] bytes at a time. Pre-auth
//! connections additionally use the much smaller [`PRE_AUTH_MAX_FRAME_LEN`].

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

/// Maximum frame length (codec tag + payload) accepted by default: 8 MiB.
pub const MAX_FRAME_LEN: usize = 8 * 1024 * 1024;

/// Maximum frame length accepted before the peer has authenticated: 64 KiB.
///
/// `Hello` and `Auth` are tiny, so an unauthenticated peer never needs the
/// full [`MAX_FRAME_LEN`]. Start a connection with [`FrameCodec::pre_auth`]
/// (or `MessageCodec::pre_auth`) and widen it with
/// [`FrameCodec::set_max_frame_len`] once `Welcome` has been sent.
pub const PRE_AUTH_MAX_FRAME_LEN: usize = 64 * 1024;

/// Most bytes the decoder reserves in one step while a frame body is
/// incomplete. A declared length alone never buys more than this much memory:
/// the buffer grows only as bytes actually arrive.
pub const RESERVE_STEP: usize = 64 * 1024;

/// Size of the length prefix in bytes.
pub(crate) const LEN_PREFIX: usize = 4;

/// Size of the fixed header: length prefix plus the codec tag.
pub(crate) const HEADER_LEN: usize = LEN_PREFIX + 1;

/// Serialization format of one frame's payload.
///
/// Every frame names its own codec, so the framing layer holds no negotiation
/// state; the handshake only decides which codec each side *sends*.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Codec {
    /// UTF-8 JSON. Human-readable; used for debugging and simple clients.
    #[serde(rename = "json")]
    Json,
    /// `MessagePack` with named struct fields (`rmp_serde::to_vec_named`).
    #[serde(rename = "msgpack")]
    MessagePack,
}

impl Codec {
    /// Wire tag of [`Codec::Json`].
    pub const TAG_JSON: u8 = 1;
    /// Wire tag of [`Codec::MessagePack`].
    pub const TAG_MSGPACK: u8 = 2;

    /// The byte written on the wire for this codec.
    #[must_use]
    pub const fn tag(self) -> u8 {
        match self {
            Self::Json => Self::TAG_JSON,
            Self::MessagePack => Self::TAG_MSGPACK,
        }
    }

    /// Parses a wire tag; `None` for tags this build does not know.
    #[must_use]
    pub const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            Self::TAG_JSON => Some(Self::Json),
            Self::TAG_MSGPACK => Some(Self::MessagePack),
            _ => None,
        }
    }
}

/// Errors raised by the framing layer.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    /// The underlying transport failed.
    #[error("transport error: {0}")]
    Io(#[from] std::io::Error),
    /// The declared (or produced) frame length exceeds the limit.
    #[error("frame of {len} bytes exceeds the {max} byte limit")]
    TooLarge {
        /// Declared length (tag + payload).
        len: usize,
        /// Configured maximum.
        max: usize,
    },
    /// The length prefix was zero, so there is no room for the codec tag.
    #[error("zero-length frame")]
    Empty,
    /// The codec tag is not one this build understands.
    #[error("unknown codec tag {0:#04x}")]
    UnknownCodec(u8),
}

/// One decoded frame: the payload bytes and the codec that produced them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// How [`Frame::payload`] is serialized.
    pub codec: Codec,
    /// Serialized message (without the header).
    pub payload: Bytes,
}

impl Frame {
    /// Builds a frame from an already-serialized payload.
    #[must_use]
    pub const fn new(codec: Codec, payload: Bytes) -> Self {
        Self { codec, payload }
    }
}

/// `tokio_util` codec for [`Frame`]s.
///
/// Decoding is zero-copy: the payload is split off the read buffer and frozen.
/// Use [`MessageCodec`](crate::MessageCodec) for typed messages.
#[derive(Debug, Clone)]
pub struct FrameCodec {
    max_frame_len: usize,
}

impl FrameCodec {
    /// A codec with the default [`MAX_FRAME_LEN`] limit.
    #[must_use]
    pub const fn new() -> Self {
        Self::with_max_frame_len(MAX_FRAME_LEN)
    }

    /// A codec limited to [`PRE_AUTH_MAX_FRAME_LEN`], for peers that have not
    /// authenticated yet.
    #[must_use]
    pub const fn pre_auth() -> Self {
        Self::with_max_frame_len(PRE_AUTH_MAX_FRAME_LEN)
    }

    /// A codec with a custom limit on `codec tag + payload` bytes.
    #[must_use]
    pub const fn with_max_frame_len(max_frame_len: usize) -> Self {
        Self { max_frame_len }
    }

    /// The configured limit.
    #[must_use]
    pub const fn max_frame_len(&self) -> usize {
        self.max_frame_len
    }

    /// Changes the limit, e.g. to widen it once a peer has authenticated.
    pub const fn set_max_frame_len(&mut self, max_frame_len: usize) {
        self.max_frame_len = max_frame_len;
    }
}

impl Default for FrameCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Decoder for FrameCodec {
    type Item = Frame;
    type Error = FrameError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, FrameError> {
        let Some(prefix) = src.first_chunk::<LEN_PREFIX>() else {
            return Ok(None);
        };
        // u32 -> usize is lossless on every supported (>= 32-bit) target.
        let len = u32::from_be_bytes(*prefix) as usize;
        if len == 0 {
            return Err(FrameError::Empty);
        }
        // Reject before reserving anything for the body.
        if len > self.max_frame_len {
            return Err(FrameError::TooLarge {
                len,
                max: self.max_frame_len,
            });
        }
        // Fail on a bad tag as soon as it arrives rather than buffering a body.
        let Some(&tag) = src.get(LEN_PREFIX) else {
            return Ok(None);
        };
        let codec = Codec::from_tag(tag).ok_or(FrameError::UnknownCodec(tag))?;

        let total = LEN_PREFIX + len;
        if src.len() < total {
            // Reserve in bounded steps (the missing bytes, capped at
            // RESERVE_STEP) rather than trusting the declared length: a
            // 5-byte header must not make us allocate the whole frame up
            // front. The buffer grows as the bytes actually arrive, and
            // large frames still avoid many tiny reallocations.
            src.reserve((total - src.len()).min(RESERVE_STEP));
            return Ok(None);
        }
        src.advance(HEADER_LEN);
        let payload = src.split_to(len - 1).freeze();
        Ok(Some(Frame { codec, payload }))
    }
}

impl Encoder<Frame> for FrameCodec {
    type Error = FrameError;

    fn encode(&mut self, frame: Frame, dst: &mut BytesMut) -> Result<(), FrameError> {
        Encoder::<&Frame>::encode(self, &frame, dst)
    }
}

impl Encoder<&Frame> for FrameCodec {
    type Error = FrameError;

    fn encode(&mut self, frame: &Frame, dst: &mut BytesMut) -> Result<(), FrameError> {
        let len = frame.payload.len() + 1;
        if len > self.max_frame_len {
            return Err(FrameError::TooLarge {
                len,
                max: self.max_frame_len,
            });
        }
        let len32 = u32::try_from(len).map_err(|_| FrameError::TooLarge {
            len,
            max: self.max_frame_len,
        })?;
        dst.reserve(LEN_PREFIX + len);
        dst.put_u32(len32);
        dst.put_u8(frame.codec.tag());
        dst.put_slice(&frame.payload);
        Ok(())
    }
}
