//! Frame-level decoder/encoder behaviour.
#![expect(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] fns may unwrap"
)]

use bytes::{BufMut, Bytes, BytesMut};
use fleet_protocol::*;
use pretty_assertions::assert_eq;
use proptest::prelude::*;
use tokio_util::codec::{Decoder, Encoder};

fn frame(codec: Codec, payload: &[u8]) -> Frame {
    Frame::new(codec, Bytes::copy_from_slice(payload))
}

fn encoded(f: &Frame) -> BytesMut {
    let mut buf = BytesMut::new();
    FrameCodec::new().encode(f, &mut buf).unwrap();
    buf
}

#[test]
fn header_layout_is_len_tag_payload() {
    let buf = encoded(&frame(Codec::MessagePack, b"abc"));
    assert_eq!(&buf[..], &[0, 0, 0, 4, 2, b'a', b'b', b'c']);
    let buf = encoded(&frame(Codec::Json, b""));
    assert_eq!(&buf[..], &[0, 0, 0, 1, 1]);
}

#[test]
fn decodes_byte_by_byte() {
    let want = frame(Codec::Json, b"{\"hello\":\"world\"}");
    let wire = encoded(&want);
    let mut dec = FrameCodec::new();
    let mut buf = BytesMut::new();
    for (i, byte) in wire.iter().enumerate() {
        buf.put_u8(*byte);
        let got = dec.decode(&mut buf).unwrap();
        if i + 1 < wire.len() {
            assert_eq!(got, None, "complete too early at byte {i}");
        } else {
            assert_eq!(got, Some(want.clone()));
        }
    }
    assert!(buf.is_empty());
}

#[test]
fn decodes_multiple_frames_from_one_buffer_with_trailing_partial() {
    let frames = [
        frame(Codec::Json, b"1"),
        frame(Codec::MessagePack, b"two"),
        frame(Codec::Json, b""),
    ];
    let mut buf = BytesMut::new();
    for f in &frames {
        buf.extend_from_slice(&encoded(f));
    }
    let partial = encoded(&frame(Codec::Json, b"tail"));
    buf.extend_from_slice(&partial[..partial.len() - 1]);

    let mut dec = FrameCodec::new();
    for want in &frames {
        assert_eq!(dec.decode(&mut buf).unwrap().as_ref(), Some(want));
    }
    assert_eq!(dec.decode(&mut buf).unwrap(), None);
    buf.extend_from_slice(&partial[partial.len() - 1..]);
    assert_eq!(
        dec.decode(&mut buf).unwrap().unwrap().payload,
        Bytes::from_static(b"tail")
    );
}

#[test]
fn partial_body_reserves_in_bounded_steps() {
    let mut dec = FrameCodec::new();
    let mut buf = BytesMut::new();
    buf.put_u32(100_000);
    buf.put_u8(1);
    assert_eq!(dec.decode(&mut buf).unwrap(), None);
    assert!(
        buf.capacity() >= 5 + RESERVE_STEP,
        "capacity {}",
        buf.capacity()
    );
    assert!(
        buf.capacity() <= 2 * RESERVE_STEP + 64,
        "capacity {}",
        buf.capacity()
    );
    // A frame that arrives in pieces still completes correctly.
    let rest = vec![b'x'; 100_000 - 1];
    for piece in rest.chunks(7_001) {
        assert_eq!(dec.decode(&mut buf).unwrap(), None);
        buf.extend_from_slice(piece);
    }
    let frame = dec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(frame.payload.len(), 100_000 - 1);
}

#[test]
fn a_bare_header_cannot_make_the_decoder_allocate_the_declared_length() {
    // Largest legal frame, nothing but the 5-byte header sent.
    let mut dec = FrameCodec::new();
    let mut buf = BytesMut::with_capacity(16);
    buf.put_u32(u32::try_from(MAX_FRAME_LEN).unwrap());
    buf.put_u8(2);
    assert_eq!(dec.decode(&mut buf).unwrap(), None);
    assert!(
        buf.capacity() <= RESERVE_STEP + 64,
        "reserved {} bytes for a 5-byte header",
        buf.capacity()
    );
    // Stalling (calling decode again with no new bytes) does not ratchet it up.
    for _ in 0..8 {
        assert_eq!(dec.decode(&mut buf).unwrap(), None);
    }
    assert!(buf.capacity() <= RESERVE_STEP + 64, "{}", buf.capacity());
}

#[test]
fn pre_auth_codec_rejects_frames_over_64_kib_without_allocating() {
    assert_eq!(PRE_AUTH_MAX_FRAME_LEN, 64 * 1024);
    {
        let mut dec = FrameCodec::pre_auth();
        assert_eq!(dec.max_frame_len(), PRE_AUTH_MAX_FRAME_LEN);
        let mut buf = BytesMut::with_capacity(16);
        buf.put_u32(u32::try_from(PRE_AUTH_MAX_FRAME_LEN + 1).unwrap());
        buf.put_u8(1);
        let cap = buf.capacity();
        assert!(matches!(
            dec.decode(&mut buf),
            Err(FrameError::TooLarge { max, .. }) if max == PRE_AUTH_MAX_FRAME_LEN
        ));
        assert_eq!(buf.capacity(), cap);
    }
    // The typed pre-auth codec carries the same limit and can be widened.
    let mut codec = ServerCodec::pre_auth(Codec::Json);
    assert_eq!(codec.frames_mut().max_frame_len(), PRE_AUTH_MAX_FRAME_LEN);
    codec.frames_mut().set_max_frame_len(MAX_FRAME_LEN);
    assert_eq!(codec.frames_mut().max_frame_len(), MAX_FRAME_LEN);
}

#[test]
fn oversized_length_is_rejected_without_allocating() {
    for max in [MAX_FRAME_LEN, 1024] {
        let mut dec = FrameCodec::with_max_frame_len(max);
        let declared = u32::try_from(max + 1).unwrap();
        let mut buf = BytesMut::with_capacity(16);
        buf.put_u32(declared);
        buf.put_u8(1);
        let cap = buf.capacity();
        let err = dec.decode(&mut buf).unwrap_err();
        assert!(
            matches!(err, FrameError::TooLarge { len, max: m } if len == max + 1 && m == max),
            "{err}"
        );
        assert_eq!(
            buf.capacity(),
            cap,
            "decoder must not reserve for a rejected frame"
        );
    }
    // u32::MAX must not overflow anything either.
    let mut buf = BytesMut::from(&u32::MAX.to_be_bytes()[..]);
    assert!(matches!(
        FrameCodec::new().decode(&mut buf),
        Err(FrameError::TooLarge { .. })
    ));
}

#[test]
fn limit_is_inclusive_and_configurable() {
    let mut dec = FrameCodec::with_max_frame_len(4);
    let ok = encoded(&frame(Codec::Json, b"abc")); // len = 4
    let mut buf = ok;
    assert!(dec.decode(&mut buf).unwrap().is_some());
    let mut buf = encoded(&frame(Codec::Json, b"abcd")); // len = 5
    assert!(matches!(
        dec.decode(&mut buf),
        Err(FrameError::TooLarge { len: 5, max: 4 })
    ));
    dec.set_max_frame_len(5);
    assert!(dec.decode(&mut buf).unwrap().is_some());
}

#[test]
fn zero_length_frame_is_an_error() {
    let mut buf = BytesMut::from(&[0u8, 0, 0, 0][..]);
    assert!(matches!(
        FrameCodec::new().decode(&mut buf),
        Err(FrameError::Empty)
    ));
}

#[test]
fn unknown_codec_tag_is_an_error_even_before_the_body_arrives() {
    for tag in [0u8, 3, 0x7f, 0xff] {
        let mut buf = BytesMut::from(&[0u8, 0, 0, 9, tag][..]);
        let err = FrameCodec::new().decode(&mut buf).unwrap_err();
        assert!(
            matches!(err, FrameError::UnknownCodec(t) if t == tag),
            "{err}"
        );
    }
}

#[test]
fn encoder_rejects_oversized_payloads() {
    let mut enc = FrameCodec::with_max_frame_len(8);
    let mut buf = BytesMut::new();
    let err = enc
        .encode(frame(Codec::Json, &[0; 8]), &mut buf)
        .unwrap_err();
    assert!(
        matches!(err, FrameError::TooLarge { len: 9, max: 8 }),
        "{err}"
    );
    assert!(buf.is_empty());
    enc.encode(frame(Codec::Json, &[0; 7]), &mut buf).unwrap();
}

#[test]
fn eof_in_the_middle_of_a_frame_is_an_error() {
    let wire = encoded(&frame(Codec::Json, b"abcdef"));
    let mut buf = BytesMut::from(&wire[..wire.len() - 2]);
    assert!(FrameCodec::new().decode_eof(&mut buf).is_err());
    let mut empty = BytesMut::new();
    assert_eq!(FrameCodec::new().decode_eof(&mut empty).unwrap(), None);
}

#[test]
fn codec_tags_round_trip() {
    for c in [Codec::Json, Codec::MessagePack] {
        assert_eq!(Codec::from_tag(c.tag()), Some(c));
    }
    assert_eq!(Codec::Json.tag(), 1);
    assert_eq!(Codec::MessagePack.tag(), 2);
    assert_eq!(Codec::from_tag(0), None);
}

proptest! {
    #[test]
    fn arbitrary_bytes_never_panic_the_frame_decoder(
        data in proptest::collection::vec(any::<u8>(), 0..512),
        chunk in 1usize..64,
    ) {
        let mut dec = FrameCodec::with_max_frame_len(256);
        let mut buf = BytesMut::new();
        'feed: for piece in data.chunks(chunk) {
            buf.extend_from_slice(piece);
            loop {
                match dec.decode(&mut buf) {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(_) => break 'feed,
                }
            }
        }
        let _ = dec.decode_eof(&mut buf);
    }

    #[test]
    fn arbitrary_bytes_never_panic_the_typed_decoder(
        data in proptest::collection::vec(any::<u8>(), 0..512),
    ) {
        let mut dec = ServerCodec::new(Codec::Json);
        let mut buf = BytesMut::from(&data[..]);
        while let Ok(Some(_)) = dec.decode(&mut buf) {}
    }

    #[test]
    fn well_formed_frames_with_garbage_payloads_error_cleanly(
        payload in proptest::collection::vec(any::<u8>(), 0..256),
        msgpack in any::<bool>(),
    ) {
        let codec = if msgpack { Codec::MessagePack } else { Codec::Json };
        let f = Frame::new(codec, Bytes::from(payload));
        let _ = f.decode_message::<ClientMessage>();
        let _ = f.decode_message::<ServerMessage>();
    }

    #[test]
    fn frames_round_trip_under_arbitrary_chunking(
        payloads in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..300), 1..6),
        chunk in 1usize..50,
        msgpack in any::<bool>(),
    ) {
        let codec = if msgpack { Codec::MessagePack } else { Codec::Json };
        let frames: Vec<Frame> = payloads.into_iter().map(|p| Frame::new(codec, Bytes::from(p))).collect();
        let mut wire = BytesMut::new();
        for f in &frames {
            FrameCodec::new().encode(f, &mut wire).unwrap();
        }
        let mut dec = FrameCodec::new();
        let mut buf = BytesMut::new();
        let mut got = Vec::new();
        for piece in wire.chunks(chunk) {
            buf.extend_from_slice(piece);
            while let Some(f) = dec.decode(&mut buf).unwrap() {
                got.push(f);
            }
        }
        prop_assert_eq!(got, frames);
        prop_assert!(buf.is_empty());
    }
}
