mod engine;
mod preflight;

use std::io::{self, Read, Write};
#[cfg(unix)]
use std::os::unix::process::parent_id;
use std::process::ExitCode;
use std::thread;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use data_encoding::{BASE64, HEXLOWER};
use engine::{Operation, Response, Runtime, Scope};
use fleet_protocol::extension::{MAX_COMPONENT, MAX_FRAME, PARENT_CHECK_MS};
use fleet_protocol::{Codec, Frame, FrameCodec};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use tokio_util::codec::{Decoder, Encoder};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<'a> {
    id: u64,
    #[serde(borrow)]
    request: &'a RawValue,
}

#[derive(Serialize)]
struct Answer<'a> {
    id: u64,
    reply: &'a Reply,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Begin {
        size: usize,
        sha256: String,
    },
    Chunk {
        data: String,
    },
    Compile {},
    Open {
        scope: Scope,
        #[serde(default)]
        saved: bool,
    },
    Restore {
        scope: Scope,
        offset: u32,
        data: String,
        last: bool,
    },
    Snapshot {
        scope: Scope,
        offset: u32,
    },
    Invoke {
        scope: Scope,
        operation: Operation,
    },
    Close {
        scope: Scope,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Failure {
    Protocol,
    Size,
    Digest,
    Engine,
    Compile,
    Import,
    Contract,
    Instantiate,
    Capacity,
    Scope,
    Trap,
    StateSize,
    StateInvalid,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Reply {
    Ack {
        ok: bool,
    },
    Result(Response),
    Restored {
        scope: Scope,
        offset: u32,
        ok: bool,
    },
    State {
        scope: Scope,
        offset: u32,
        data: String,
        last: bool,
    },
    Error {
        error: Failure,
    },
    Oversized {
        error: &'static str,
        message: &'static str,
        invalidated: bool,
    },
}

impl Reply {
    fn oversized(error: &'static str, invalidated: bool) -> Self {
        Self::Oversized {
            error,
            message: "the call may have run",
            invalidated,
        }
    }
}

enum Worker {
    Empty,
    Receiving {
        size: usize,
        digest: [u8; 32],
        bytes: Vec<u8>,
    },
    Ready(Runtime),
    Failed,
}

impl Worker {
    fn handle(&mut self, request: Request) -> Result<Reply, Failure> {
        match (&mut *self, request) {
            (Self::Empty, Request::Begin { size, sha256 }) => {
                if !(1..=MAX_COMPONENT).contains(&size) {
                    return Err(Failure::Size);
                }
                let mut digest = [0; 32];
                if sha256.len() != 64 {
                    return Err(Failure::Digest);
                }
                HEXLOWER
                    .decode_mut(sha256.as_bytes(), &mut digest)
                    .map_err(|_| Failure::Digest)?;
                *self = Self::Receiving {
                    size,
                    digest,
                    bytes: Vec::with_capacity(size),
                };
            }
            (Self::Receiving { bytes, size, .. }, Request::Chunk { data }) => {
                let chunk = BASE64
                    .decode(data.as_bytes())
                    .map_err(|_| Failure::Protocol)?;
                if chunk.is_empty() || chunk.len() > *size - bytes.len() {
                    return Err(Failure::Size);
                }
                bytes.extend_from_slice(&chunk);
            }
            (Self::Receiving { .. }, Request::Compile {}) => {
                let Self::Receiving {
                    size,
                    digest,
                    bytes,
                } = std::mem::replace(self, Self::Failed)
                else {
                    return Err(Failure::Protocol);
                };
                if size != bytes.len() {
                    return Err(Failure::Size);
                }
                if Sha256::digest(&bytes)[..] != digest {
                    return Err(Failure::Digest);
                }
                *self = Self::Ready(Runtime::compile(&bytes)?);
            }
            (Self::Ready(runtime), Request::Open { scope, saved }) => runtime.open(scope, saved)?,
            (
                Self::Ready(runtime),
                Request::Restore {
                    scope,
                    offset,
                    data,
                    last,
                },
            ) => {
                let data = BASE64
                    .decode(data.as_bytes())
                    .map_err(|_| Failure::Protocol)?;
                runtime.restore(scope, offset, data, last)?;
                return Ok(Reply::Restored {
                    scope,
                    offset,
                    ok: true,
                });
            }
            (Self::Ready(runtime), Request::Snapshot { scope, offset }) => {
                return runtime.snapshot(scope, offset);
            }
            (Self::Ready(runtime), Request::Invoke { scope, operation }) => {
                return runtime.invoke(scope, operation);
            }
            (Self::Ready(runtime), Request::Close { scope }) => runtime.close(scope)?,
            _ => return Err(Failure::Protocol),
        }
        Ok(Reply::Ack { ok: true })
    }
}

fn encode(id: u64, reply: &Reply, buffer: &mut [u8], worker: &mut Worker) -> io::Result<Bytes> {
    let mut target = &mut *buffer;
    if let Err(error) = serde_json::to_writer(&mut target, &Answer { id, reply }) {
        let Reply::Result(result) = reply else {
            return Err(error.into());
        };
        target = &mut *buffer;
        let reply = &Reply::oversized("output", result.invalidated);
        serde_json::to_writer(&mut target, &Answer { id, reply })?;
    } else if let Reply::Result(result) = reply
        && let Some(scope) = result.snapshot
        && let Worker::Ready(runtime) = worker
    {
        runtime.allow_snapshot(scope);
    }
    let remaining = target.len();
    let len = buffer.len() - remaining;
    Ok(Bytes::copy_from_slice(&buffer[..len]))
}

fn serve(mut input: impl Read, mut output: impl Write) -> io::Result<()> {
    let mut worker = Worker::Empty;
    let mut codec = FrameCodec::with_max_frame_len(MAX_FRAME);
    let mut pending = BytesMut::new();
    let mut outgoing = BytesMut::new();
    let mut scratch = vec![0; MAX_FRAME - 1];
    let mut block = [0; 8192];
    loop {
        let Some(frame) = codec
            .decode(&mut pending)
            .map_err(|_| io::ErrorKind::InvalidData)?
        else {
            let count = input.read(&mut block)?;
            if count == 0 {
                return if pending.is_empty() {
                    Ok(())
                } else {
                    Err(io::ErrorKind::UnexpectedEof.into())
                };
            }
            pending.extend_from_slice(&block[..count]);
            continue;
        };
        // An array could also fill the two fields of the envelope.
        if frame.codec != Codec::Json || !frame.payload.starts_with(b"{") {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // Without an id there is no reply, so a bad envelope ends the stream.
        let Envelope { id, request } = serde_json::from_slice(&frame.payload)?;
        let result = serde_json::from_str(request.get())
            .map_err(|_| Failure::Protocol)
            .and_then(|request| worker.handle(request));
        let reply = result.unwrap_or_else(|error| Reply::Error { error });
        let payload = encode(id, &reply, &mut scratch, &mut worker)?;
        outgoing.clear();
        codec
            .encode(Frame::new(Codec::Json, payload), &mut outgoing)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        output.write_all(&outgoing)?;
        output.flush()?;
    }
}

/// No parent check exists here, so the worker refuses to start.
#[cfg(not(unix))]
fn parent_id() -> u32 {
    0
}

/// Ends this process when `parent` is no longer its parent. End of input does not
/// stop a compile or a call. The caller supplies the pid, so a parent that is
/// gone before the first check is also found.
fn watch_parent(parent: u32) -> io::Result<()> {
    if parent == 0 || parent_id() != parent {
        return Err(io::ErrorKind::NotConnected.into());
    }
    thread::Builder::new().spawn(move || {
        while parent_id() == parent {
            thread::sleep(Duration::from_millis(PARENT_CHECK_MS));
        }
        std::process::exit(1);
    })?;
    Ok(())
}

fn run() -> io::Result<()> {
    let parent = std::env::args().nth(1).and_then(|pid| pid.parse().ok());
    watch_parent(parent.ok_or(io::ErrorKind::InvalidInput)?)?;
    serve(io::stdin().lock(), io::stdout().lock())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

#[cfg(test)]
mod tests;
