//! JSON-RPC "lite" envelopes.
//!
//! `codex app-server` speaks JSON-RPC without the `"jsonrpc":"2.0"` member in
//! either direction (verified against the installed 0.164.0 binary and T3's
//! recorded fixtures): requests are `{id, method, params}`, notifications
//! `{method, params}`, responses `{id, result}` or `{id, error}`. Frames may
//! carry extra members (e.g. `emittedAtMs`), which are ignored.

use std::borrow::Cow;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// A JSON-RPC request id (string or integer).
///
/// We only mint integer ids; server-initiated requests use the server's own
/// counter (numeric in practice, but the schema allows strings).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    /// Integer id.
    Int(i64),
    /// String id.
    Str(String),
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(n) => write!(f, "{n}"),
            Self::Str(s) => f.write_str(s),
        }
    }
}

/// The `error` member of a failed response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcError {
    /// JSON-RPC error code.
    pub code: i64,
    /// Human-readable message.
    pub message: String,
    /// Optional structured detail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

impl RpcError {
    /// `-32601`: the method is not supported by this client.
    #[must_use]
    pub fn method_not_found(method: &str) -> Self {
        Self {
            code: -32601,
            message: format!("method not supported by this client: {method}"),
            data: None,
        }
    }

    /// `-32603`: internal error.
    #[must_use]
    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            code: -32603,
            message: message.into(),
            data: None,
        }
    }

    /// Whether the message looks like an authentication failure.
    #[must_use]
    pub fn is_auth(&self) -> bool {
        let m = self.message.to_ascii_lowercase();
        m.contains("not logged in") || m.contains("unauthorized") || m.contains("401")
    }
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (code {})", self.message, self.code)
    }
}

/// One decoded inbound line, borrowing from the line buffer.
#[derive(Debug)]
pub enum Frame<'a> {
    /// Answer to a request we sent.
    Response {
        /// Echoed request id.
        id: RequestId,
        /// `Ok(result)` (absent/`null` result is the raw text `null`) or the
        /// JSON-RPC error.
        outcome: Result<&'a RawValue, RpcError>,
    },
    /// Notification from the server.
    Notification {
        /// Method name.
        method: Cow<'a, str>,
        /// Parameters, if any.
        params: Option<&'a RawValue>,
    },
    /// Request from the server that expects a response.
    Request {
        /// Server-minted id to echo in the response.
        id: RequestId,
        /// Method name.
        method: Cow<'a, str>,
        /// Parameters, if any.
        params: Option<&'a RawValue>,
    },
}

/// Why a line could not be classified.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    /// Not valid JSON / not an object.
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// A JSON object that is none of request, notification or response.
    #[error("frame has neither `method` nor `id`")]
    Unclassifiable,
}

#[derive(Deserialize)]
struct RawFrame<'a> {
    #[serde(default)]
    id: Option<RequestId>,
    #[serde(default, borrow)]
    method: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    params: Option<&'a RawValue>,
    #[serde(default, borrow)]
    result: Option<&'a RawValue>,
    #[serde(default)]
    error: Option<RpcError>,
}

/// Parses one line (no trailing newline) into a [`Frame`].
pub fn parse_frame(line: &[u8]) -> Result<Frame<'_>, FrameError> {
    let raw: RawFrame<'_> = serde_json::from_slice(line)?;
    match (raw.id, raw.method) {
        (Some(id), Some(method)) => Ok(Frame::Request {
            id,
            method,
            params: raw.params,
        }),
        (None, Some(method)) => Ok(Frame::Notification {
            method,
            params: raw.params,
        }),
        (Some(id), None) => {
            let outcome = match (raw.error, raw.result) {
                (Some(err), _) => Err(err),
                (None, Some(result)) => Ok(result),
                // `{"id":1,"result":null}` deserializes `result` as `None`.
                (None, None) => Ok(RawValue::NULL),
            };
            Ok(Frame::Response { id, outcome })
        }
        (None, None) => Err(FrameError::Unclassifiable),
    }
}

/// Serialized request: `{"id":N,"method":"..","params":{..}}`.
#[derive(Serialize)]
pub(crate) struct OutRequest<'a, P: Serialize + ?Sized> {
    pub(crate) id: i64,
    pub(crate) method: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) params: Option<&'a P>,
}

/// Serialized notification: `{"method":"..","params":{..}}`.
#[derive(Serialize)]
pub(crate) struct OutNotification<'a, P: Serialize + ?Sized> {
    pub(crate) method: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) params: Option<&'a P>,
}

/// Serialized success response to a server request.
#[derive(Serialize)]
pub(crate) struct OutResponse<'a, R: Serialize + ?Sized> {
    pub(crate) id: &'a RequestId,
    pub(crate) result: &'a R,
}

/// Serialized error response to a server request.
#[derive(Serialize)]
pub(crate) struct OutError<'a> {
    pub(crate) id: &'a RequestId,
    pub(crate) error: &'a RpcError,
}

/// Serializes `value` as one LF-terminated line.
pub(crate) fn to_line<T: Serialize>(value: &T) -> Result<Vec<u8>, serde_json::Error> {
    let mut buf = serde_json::to_vec(value)?;
    buf.push(b'\n');
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_all_four_shapes() {
        let req = parse_frame(br#"{"id":0,"method":"item/tool/call","params":{"a":1}}"#).unwrap();
        assert!(matches!(
            req,
            Frame::Request {
                id: RequestId::Int(0),
                ..
            }
        ));
        let note =
            parse_frame(br#"{"method":"turn/started","params":{},"emittedAtMs":5}"#).unwrap();
        assert!(matches!(note, Frame::Notification { .. }));
        let ok = parse_frame(br#"{"id":"abc","result":{"x":1}}"#).unwrap();
        match ok {
            Frame::Response { id, outcome } => {
                assert_eq!(id, RequestId::Str("abc".into()));
                assert_eq!(outcome.unwrap().get(), r#"{"x":1}"#);
            }
            other => panic!("unexpected {other:?}"),
        }
        let err =
            parse_frame(br#"{"id":3,"error":{"code":-32600,"message":"Already initialized"}}"#)
                .unwrap();
        assert!(matches!(err, Frame::Response { outcome: Err(e), .. } if e.code == -32600));
    }

    #[test]
    fn null_result_is_a_success() {
        let f = parse_frame(br#"{"id":9,"result":null}"#).unwrap();
        match f {
            Frame::Response { outcome, .. } => assert_eq!(outcome.unwrap().get(), "null"),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn garbage_is_rejected() {
        assert!(parse_frame(b"not json").is_err());
        assert!(matches!(
            parse_frame(b"{}"),
            Err(FrameError::Unclassifiable)
        ));
        assert!(parse_frame(b"[1,2]").is_err());
    }

    #[test]
    fn no_jsonrpc_member_is_written() {
        let line = to_line(&OutRequest {
            id: 1,
            method: "x",
            params: Some(&serde_json::json!({"a":1})),
        })
        .unwrap();
        assert_eq!(line, b"{\"id\":1,\"method\":\"x\",\"params\":{\"a\":1}}\n");
        let n = to_line(&OutNotification::<()> {
            method: "initialized",
            params: None,
        })
        .unwrap();
        assert_eq!(n, b"{\"method\":\"initialized\"}\n");
    }
}
