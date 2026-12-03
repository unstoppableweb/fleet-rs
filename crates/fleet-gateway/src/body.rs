//! Body plumbing: pass-through bodies that count bytes and release the
//! in-flight slot when the stream ends or is dropped. Upstream responses
//! stream through, except for bounded inspection of selected error bodies.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt as _;
use http_body_util::{BodyExt as _, BodyStream, Full, StreamBody};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use tokio::time::{Instant, Sleep};

use crate::stats::Stats;

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Request body handed to the upstream client: the harness's streamed body,
/// or a buffered one when the route may replay the request.
pub(crate) type ReqBody = http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>;

/// Route + global counter pair updated together.
#[derive(Clone)]
pub(crate) struct Meter {
    pub(crate) route: Arc<Stats>,
    pub(crate) global: Arc<Stats>,
}

impl Meter {
    pub(crate) fn status(&self, code: u16) {
        self.route.status(code);
        self.global.status(code);
    }

    pub(crate) fn upstream_error(&self) {
        self.route.upstream_error();
        self.global.upstream_error();
    }

    pub(crate) fn retry(&self) {
        self.route.retry();
        self.global.retry();
    }

    pub(crate) fn streamed_over_limit(&self) {
        self.route.streamed_over_limit();
        self.global.streamed_over_limit();
    }

    pub(crate) fn latency(&self, elapsed: std::time::Duration) {
        self.route.latency(elapsed);
        self.global.latency(elapsed);
    }
}

/// Counts a request as in flight until dropped.
pub(crate) struct InFlight(Meter);

impl InFlight {
    pub(crate) fn begin(meter: Meter) -> Self {
        meter.route.begin();
        meter.global.begin();
        Self(meter)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.route.end();
        self.0.global.end();
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Direction {
    /// Request body, harness to upstream.
    In,
    /// Response body, upstream to harness.
    Out,
}

/// Wraps a body, counting data bytes. The optional in-flight guard is dropped
/// as soon as the stream finishes (or the body is dropped mid-stream).
pub(crate) struct CountingBody<B> {
    inner: B,
    meter: Meter,
    direction: Direction,
    guard: Option<InFlight>,
}

impl<B> CountingBody<B> {
    pub(crate) fn new(
        inner: B,
        meter: Meter,
        direction: Direction,
        guard: Option<InFlight>,
    ) -> Self {
        Self {
            inner,
            meter,
            direction,
            guard,
        }
    }
}

impl<B> Body for CountingBody<B>
where
    B: Body<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = &mut *self;
        let polled = Pin::new(&mut this.inner).poll_frame(cx);
        match &polled {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let n = data.len() as u64;
                    match this.direction {
                        Direction::In => {
                            this.meter.route.add_bytes_in(n);
                            this.meter.global.add_bytes_in(n);
                        }
                        Direction::Out => {
                            this.meter.route.add_bytes_out(n);
                            this.meter.global.add_bytes_out(n);
                        }
                    }
                }
            }
            Poll::Ready(None | Some(Err(_))) => this.guard = None,
            Poll::Pending => {}
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Stops collection after the first data frame crossing the replay limit.
/// Keeps that frame intact so the collected prefix can stream without a copy.
pub(crate) struct ReplayPrefix<'a, B> {
    body: &'a mut B,
    remaining: usize,
    pub(crate) exceeded: bool,
}

impl<'a, B> ReplayPrefix<'a, B> {
    pub(crate) fn new(body: &'a mut B, limit: usize) -> Self {
        Self {
            body,
            remaining: limit,
            exceeded: false,
        }
    }
}

impl<B: Body<Data = Bytes> + Unpin> Body for ReplayPrefix<'_, B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        if this.exceeded {
            return Poll::Ready(None);
        }
        let frame = Pin::new(&mut *this.body).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &frame
            && let Some(data) = frame.data_ref()
        {
            this.exceeded = data.len() > this.remaining;
            this.remaining = this.remaining.saturating_sub(data.len());
        }
        frame
    }
}

/// Response body handed to the client-facing hyper connection.
pub(crate) enum ProxyBody {
    /// Gateway-generated (error) body.
    Local(Full<Bytes>),
    /// Streamed upstream body, aborted if no frame arrives for `idle`.
    Upstream {
        body: CountingBody<Incoming>,
        idle: Duration,
        timer: Pin<Box<Sleep>>,
        drop_trailers: bool,
    },
    Inspected(ReqBody),
}

const MAX_OBSERVED_BODY_BYTES: usize = 8 * 1024;
const MAX_OBSERVED_BODY_FRAMES: usize = 128;
const OBSERVED_BODY_TIMEOUT: Duration = Duration::from_millis(250);

/// The upstream went quiet mid-stream for longer than the idle timeout.
#[derive(Debug, thiserror::Error)]
#[error("upstream response body idle timeout")]
struct IdleTimeout;

impl ProxyBody {
    pub(crate) fn local(body: Vec<u8>) -> Self {
        Self::Local(Full::new(Bytes::from(body)))
    }

    pub(crate) fn upstream(
        body: CountingBody<Incoming>,
        idle: Duration,
        drop_trailers: bool,
    ) -> Self {
        Self::Upstream {
            body,
            idle,
            timer: Box::pin(tokio::time::sleep(idle)),
            drop_trailers,
        }
    }

    /// Copies a small complete response for inspection, replaying all frames
    /// read (including errors) even when the size or time limit is reached.
    pub(crate) async fn inspect(mut self) -> (Self, Option<Vec<u8>>) {
        if self.size_hint().lower() > MAX_OBSERVED_BODY_BYTES as u64 {
            return (self, None);
        }
        let mut frames = Vec::new();
        let mut bytes = Vec::new();
        let mut prefix = ReplayPrefix::new(&mut self, MAX_OBSERVED_BODY_BYTES);
        let complete = tokio::time::timeout(OBSERVED_BODY_TIMEOUT, async {
            while let Some(frame) = prefix.frame().await {
                let readable = if let Ok(frame) = &frame {
                    if let Some(data) = frame.data_ref()
                        && !prefix.exceeded
                    {
                        bytes.extend_from_slice(data);
                    }
                    !prefix.exceeded
                } else {
                    false
                };
                frames.push(frame);
                if !readable || frames.len() == MAX_OBSERVED_BODY_FRAMES {
                    return false;
                }
            }
            true
        })
        .await
        .unwrap_or(false);
        let tail = futures::stream::iter((!complete).then_some(self)).flat_map(BodyStream::new);
        let stream = futures::stream::iter(frames).chain(tail);
        (
            Self::Inspected(StreamBody::new(stream).boxed_unsync()),
            complete.then_some(bytes),
        )
    }
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        // Both variants are `Unpin`.
        match self.get_mut() {
            Self::Inspected(body) => Pin::new(body).poll_frame(cx),
            Self::Local(b) => Pin::new(b)
                .poll_frame(cx)
                .map(|o| o.map(|r| r.map_err(|never| match never {}))),
            Self::Upstream {
                body,
                idle,
                timer,
                drop_trailers,
            } => match Pin::new(body).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) if *drop_trailers && frame.is_trailers() => {
                    Poll::Ready(None)
                }
                Poll::Ready(polled) => {
                    timer.as_mut().reset(Instant::now() + *idle);
                    Poll::Ready(polled.map(|r| r.map_err(BoxError::from)))
                }
                Poll::Pending => match timer.as_mut().poll(cx) {
                    // Erroring aborts the client connection, so the harness
                    // sees a truncated stream rather than a clean end.
                    Poll::Ready(()) => Poll::Ready(Some(Err(BoxError::from(IdleTimeout)))),
                    Poll::Pending => Poll::Pending,
                },
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Inspected(body) => body.is_end_stream(),
            Self::Local(b) => b.is_end_stream(),
            Self::Upstream { body, .. } => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Inspected(body) => body.size_hint(),
            Self::Local(b) => b.size_hint(),
            Self::Upstream { body, .. } => body.size_hint(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;
    use std::convert::Infallible;

    #[tokio::test]
    async fn replay_prefix_stops_at_crossing_frame_and_preserves_its_allocation() {
        let first = Bytes::from_static(b"1234");
        let crossing = Bytes::from_static(b"5678");
        let tail = Bytes::from_static(b"tail");
        let pointers = [first.as_ptr(), crossing.as_ptr(), tail.as_ptr()];
        let frames = [first, crossing, tail].map(|bytes| Ok::<_, Infallible>(Frame::data(bytes)));
        let mut body = StreamBody::new(stream::iter(frames));
        let mut prefix = ReplayPrefix::new(&mut body, 5);
        let collected = (&mut prefix).collect().await.unwrap();
        assert!(prefix.exceeded);
        // The unread tail is still in the original body, and the prefix
        // replays the original Bytes frames rather than a flattened copy.
        let mut chained = collected.into_stream().chain(body.into_stream());
        for pointer in pointers {
            let frame = chained.next().await.unwrap().unwrap();
            assert_eq!(frame.data_ref().unwrap().as_ptr(), pointer);
        }
        assert!(chained.next().await.is_none());
    }

    #[tokio::test]
    async fn replay_prefix_at_exact_limit_collects_trailers() {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("x-check", http::HeaderValue::from_static("ok"));
        let frames = [
            Ok::<_, Infallible>(Frame::data(Bytes::from_static(b"1234"))),
            Ok(Frame::trailers(trailers.clone())),
        ];
        let mut body = StreamBody::new(stream::iter(frames));
        let mut prefix = ReplayPrefix::new(&mut body, 4);
        let collected = (&mut prefix).collect().await.unwrap();
        assert!(!prefix.exceeded);
        assert_eq!(collected.trailers(), Some(&trailers));
        assert_eq!(collected.to_bytes(), "1234");
    }
}
