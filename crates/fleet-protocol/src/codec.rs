//! Typed messages on top of frames: serialization into and out of [`Frame`]s,
//! and [`MessageCodec`], a `tokio_util` codec for `Framed` transports.

use std::error::Error as StdError;
use std::fmt;
use std::marker::PhantomData;

use bytes::{BufMut, Bytes, BytesMut};
use compact_str::CompactString;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio_util::codec::{Decoder, Encoder};

use crate::error::ProtoError;
use crate::event::SubscriptionId;
use crate::frame::{Codec, Frame, FrameCodec, FrameError, HEADER_LEN, LEN_PREFIX};
use crate::message::{ClientMessage, ServerMessage};
use crate::request::RequestBody;
use crate::response::Response;

/// Initial headroom reserved before serializing a message into a buffer.
const ENCODE_HEADROOM: usize = 256;

/// Longest method name echoed back in an error message.
const MAX_ECHOED_METHOD_LEN: usize = 64;
/// Longest decoder detail echoed back in an error message.
const MAX_ECHOED_DETAIL_LEN: usize = 200;

/// What could be recovered from a frame whose payload did not decode.
///
/// Computed by a lenient second pass over the payload that looks only at the
/// envelope (`{"type": .., "data": {"id"|"sub": ..}}`), skipping everything
/// else, so it works even when the message body is from a newer protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Salvage {
    /// Nothing usable: not an envelope, or a message type without a
    /// correlation id (handshake messages, goodbye, a newer message type).
    Nothing,
    /// A `request` whose body did not decode. `method` is the `body.method`
    /// string when present (truncated for echoing).
    Request {
        /// The request's correlation id, to answer with an error response.
        id: u64,
        /// The requested method name, if it could be read.
        method: Option<CompactString>,
    },
    /// A `response` whose body did not decode: the client should fail the
    /// pending request with this id.
    Response {
        /// Id of the request being answered.
        id: u64,
    },
    /// An `event` or `deltas` message that did not decode: the client should
    /// skip it and treat the subscription as needing a snapshot.
    Subscription {
        /// The affected subscription.
        sub: SubscriptionId,
    },
}

/// A frame that was well-formed at the framing level but whose payload is not
/// a valid message of the expected type (typically: it came from a newer
/// peer).
///
/// This is **not fatal**: the typed decoder consumed the frame and carries on
/// with the next one. The receiver decides what to do from [`Self::salvage`]:
///
/// - server, [`Salvage::Request`]: answer with [`Self::error_response`];
/// - client, [`Salvage::Subscription`]: skip the message and resubscribe /
///   re-list for that subscription (see `SnapshotReason`);
/// - client, [`Salvage::Response`]: fail the pending request with that id;
/// - anything else: log, count, and (before `Welcome`, or after repeated
///   failures) close the connection with `ProtocolViolation`.
///
/// Framing errors (bad length, bad codec tag, oversize) remain fatal
/// [`CodecError`]s.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("undecodable {codec:?} message: {detail}")]
pub struct DecodeFailure {
    /// Codec the frame declared.
    pub codec: Codec,
    /// Deserializer message (structural, never contains payload secrets
    /// beyond field/variant names).
    pub detail: String,
    /// What could be recovered from the envelope.
    pub salvage: Salvage,
}

impl DecodeFailure {
    /// The subscription an undecodable event/delta batch belonged to.
    #[must_use]
    pub const fn subscription(&self) -> Option<SubscriptionId> {
        match self.salvage {
            Salvage::Subscription { sub } => Some(sub),
            _ => None,
        }
    }

    /// The error response a daemon should send for an undecodable request:
    /// `Unsupported` when the method is not one this build knows (a newer
    /// client), otherwise `InvalidRequest` (known method, bad params, or no
    /// readable method). `None` when no request id could be recovered.
    #[must_use]
    pub fn error_response(&self) -> Option<Response> {
        let Salvage::Request { id, method } = &self.salvage else {
            return None;
        };
        let error = match method.as_deref() {
            Some(m) if !RequestBody::is_known_method(m) => {
                ProtoError::unsupported(format!("unknown method `{m}`"))
            }
            Some(m) => ProtoError::invalid_request(format!(
                "invalid params for `{m}`: {}",
                truncated(&self.detail, MAX_ECHOED_DETAIL_LEN)
            )),
            None => ProtoError::invalid_request("request has no readable method"),
        };
        Some(Response::err(*id, error))
    }

    fn new(codec: Codec, detail: String, payload: &[u8]) -> Self {
        Self {
            codec,
            detail,
            salvage: Salvage::probe(codec, payload),
        }
    }
}

/// `s` cut to at most `max` bytes on a char boundary.
fn truncated(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Envelope probes: deserialize only what salvage needs and skip the rest.
#[derive(Deserialize)]
struct Envelope<D> {
    #[serde(rename = "type")]
    kind: CompactString,
    data: Option<D>,
}

#[derive(Deserialize)]
struct IdProbe {
    id: Option<u64>,
    sub: Option<u64>,
}

#[derive(Deserialize)]
struct MethodProbe {
    body: Option<BodyProbe>,
}

#[derive(Deserialize)]
struct BodyProbe {
    method: Option<CompactString>,
}

fn deserialize<T: DeserializeOwned>(
    codec: Codec,
    payload: &[u8],
) -> Result<T, Box<dyn StdError + Send + Sync>> {
    Ok(match codec {
        Codec::Json => serde_json::from_slice(payload)?,
        Codec::MessagePack => rmp_serde::from_slice(payload)?,
    })
}

impl Salvage {
    /// Lenient envelope probe; see the type docs. Failure-path only.
    fn probe(codec: Codec, payload: &[u8]) -> Self {
        let Ok(Envelope {
            kind,
            data: Some(IdProbe { id, sub }),
        }) = deserialize::<Envelope<IdProbe>>(codec, payload)
        else {
            return Self::Nothing;
        };
        match (kind.as_str(), id, sub) {
            ("request", Some(id), _) => {
                let method = deserialize::<Envelope<MethodProbe>>(codec, payload)
                    .ok()
                    .and_then(|e| e.data?.body?.method)
                    .map(|m| CompactString::from(truncated(&m, MAX_ECHOED_METHOD_LEN)));
                Self::Request { id, method }
            }
            ("response", Some(id), _) => Self::Response { id },
            ("event" | "deltas", _, Some(sub)) => Self::Subscription {
                sub: SubscriptionId(sub),
            },
            _ => Self::Nothing,
        }
    }
}

/// Errors raised while turning typed messages into frames and back.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// The framing layer rejected the bytes.
    #[error(transparent)]
    Frame(#[from] FrameError),
    /// The underlying transport failed.
    #[error("transport error: {0}")]
    Io(#[from] std::io::Error),
    /// A message could not be serialized.
    #[error("failed to encode {codec:?} message: {source}")]
    Encode {
        /// Codec in use.
        codec: Codec,
        /// Serializer error.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },
    /// A frame payload was not a valid message of the expected type.
    #[error("failed to decode {codec:?} message: {source}")]
    Decode {
        /// Codec the frame declared.
        codec: Codec,
        /// Deserializer error.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },
}

impl CodecError {
    fn encode(codec: Codec, source: impl StdError + Send + Sync + 'static) -> Self {
        Self::Encode {
            codec,
            source: Box::new(source),
        }
    }
}

/// Serializes `msg` as one complete frame (header included) appended to `dst`.
///
/// This is the hot-path encoder: the 5-byte header is written as a
/// placeholder, the message is serialized straight into `dst` (no
/// intermediate `Value` or `Vec`), and the length is patched afterwards. On
/// error `dst` is restored to its previous length.
pub fn encode_message_into<T: Serialize + ?Sized>(
    dst: &mut BytesMut,
    codec: Codec,
    msg: &T,
    max_frame_len: usize,
) -> Result<(), CodecError> {
    let start = dst.len();
    dst.reserve(HEADER_LEN + ENCODE_HEADROOM);
    dst.put_bytes(0, LEN_PREFIX);
    dst.put_u8(codec.tag());

    let written = match codec {
        Codec::Json => serde_json::to_writer(BufMut::writer(&mut *dst), msg)
            .map_err(CodecError::encode_with(codec)),
        Codec::MessagePack => rmp_serde::encode::write_named(&mut BufMut::writer(&mut *dst), msg)
            .map_err(CodecError::encode_with(codec)),
    };
    if let Err(err) = written {
        dst.truncate(start);
        return Err(err);
    }

    let len = dst.len() - start - LEN_PREFIX;
    match u32::try_from(len) {
        Ok(len32) if len <= max_frame_len => {
            dst[start..start + LEN_PREFIX].copy_from_slice(&len32.to_be_bytes());
            Ok(())
        }
        _ => {
            dst.truncate(start);
            Err(FrameError::TooLarge {
                len,
                max: max_frame_len,
            }
            .into())
        }
    }
}

impl CodecError {
    fn encode_with<E: StdError + Send + Sync + 'static>(codec: Codec) -> impl FnOnce(E) -> Self {
        move |source| Self::encode(codec, source)
    }
}

impl Frame {
    /// Serializes `msg` into a standalone frame (allocates the payload).
    ///
    /// Prefer [`encode_message_into`] or [`MessageCodec`] on hot paths.
    pub fn encode_message<T: Serialize + ?Sized>(
        codec: Codec,
        msg: &T,
    ) -> Result<Self, CodecError> {
        let payload = match codec {
            Codec::Json => serde_json::to_vec(msg).map_err(CodecError::encode_with(codec))?,
            Codec::MessagePack => {
                rmp_serde::to_vec_named(msg).map_err(CodecError::encode_with(codec))?
            }
        };
        Ok(Self {
            codec,
            payload: Bytes::from(payload),
        })
    }

    /// Deserializes the payload as `T` using the frame's own codec.
    ///
    /// # Errors
    ///
    /// [`CodecError::Decode`] if the payload is not a valid `T`.
    pub fn decode_message<T: DeserializeOwned>(&self) -> Result<T, CodecError> {
        let codec = self.codec;
        deserialize(codec, &self.payload).map_err(|source| CodecError::Decode { codec, source })
    }
}

/// Typed `tokio_util` codec: decodes frames into `In` and encodes `Out`.
///
/// Decoding yields `Result<In, DecodeFailure>` items: a payload that does not
/// decode (an unknown `method`, a variant from a newer peer, garbage) is a
/// recoverable item, so one bad message never ends the stream. Only framing
/// and transport problems surface as [`CodecError`]s, which are fatal.
///
/// Incoming frames may use either codec (each is self-describing); outgoing
/// messages use the codec set by [`MessageCodec::with_codec`] /
/// [`MessageCodec::set_codec`], normally the one agreed in the handshake.
pub struct MessageCodec<In, Out> {
    frames: FrameCodec,
    send_codec: Codec,
    _types: PhantomData<fn(Out) -> In>,
}

/// Codec for the client side of a connection.
pub type ClientCodec = MessageCodec<ServerMessage, ClientMessage>;
/// Codec for the daemon side of a connection.
pub type ServerCodec = MessageCodec<ClientMessage, ServerMessage>;

impl<In, Out> MessageCodec<In, Out> {
    /// A codec that sends with `send_codec` and uses the default frame limit.
    #[must_use]
    pub const fn new(send_codec: Codec) -> Self {
        Self::with_frame_codec(send_codec, FrameCodec::new())
    }

    /// A codec for a connection that has not authenticated yet: frames are
    /// limited to [`PRE_AUTH_MAX_FRAME_LEN`](crate::PRE_AUTH_MAX_FRAME_LEN).
    /// Widen it after `Welcome` with
    /// `codec.frames_mut().set_max_frame_len(MAX_FRAME_LEN)`.
    #[must_use]
    pub const fn pre_auth(send_codec: Codec) -> Self {
        Self::with_frame_codec(send_codec, FrameCodec::pre_auth())
    }

    /// A codec with an explicit frame-level configuration.
    #[must_use]
    pub const fn with_frame_codec(send_codec: Codec, frames: FrameCodec) -> Self {
        Self {
            frames,
            send_codec,
            _types: PhantomData,
        }
    }

    /// Builder-style variant of [`MessageCodec::set_codec`].
    #[must_use]
    pub const fn with_codec(mut self, send_codec: Codec) -> Self {
        self.send_codec = send_codec;
        self
    }

    /// Codec used for outgoing messages.
    #[must_use]
    pub const fn codec(&self) -> Codec {
        self.send_codec
    }

    /// Switches the outgoing codec (e.g. after the handshake).
    pub const fn set_codec(&mut self, send_codec: Codec) {
        self.send_codec = send_codec;
    }

    /// Mutable access to the framing layer, e.g. to adjust the size limit.
    pub const fn frames_mut(&mut self) -> &mut FrameCodec {
        &mut self.frames
    }
}

impl<In, Out> fmt::Debug for MessageCodec<In, Out> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MessageCodec")
            .field("frames", &self.frames)
            .field("send_codec", &self.send_codec)
            .finish()
    }
}

impl<In, Out> Clone for MessageCodec<In, Out> {
    fn clone(&self) -> Self {
        Self {
            frames: self.frames.clone(),
            send_codec: self.send_codec,
            _types: PhantomData,
        }
    }
}

impl<In: DeserializeOwned, Out> Decoder for MessageCodec<In, Out> {
    type Item = Result<In, DecodeFailure>;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, CodecError> {
        let Some(frame) = self.frames.decode(src)? else {
            return Ok(None);
        };
        Ok(Some(deserialize(frame.codec, &frame.payload).map_err(
            |e| DecodeFailure::new(frame.codec, e.to_string(), &frame.payload),
        )))
    }
}

impl<In, Out: Serialize> Encoder<Out> for MessageCodec<In, Out> {
    type Error = CodecError;

    fn encode(&mut self, item: Out, dst: &mut BytesMut) -> Result<(), CodecError> {
        encode_message_into(dst, self.send_codec, &item, self.frames.max_frame_len())
    }
}
