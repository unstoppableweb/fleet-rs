//! A minimal in-process MCP server over the stream-json control channel.
//!
//! The CLI is the MCP *client*; each JSON-RPC message it emits for an SDK
//! server arrives as `control_request{subtype:"mcp_message"}` and must be
//! answered with `{"mcp_response": <JSON-RPC response>}` inside a successful
//! `control_response` (research §6). Notifications (no `id`) are answered with
//! an empty result. No second process or socket is involved.

use std::panic::AssertUnwindSafe;

use compact_str::CompactString;
use fleet_harness::{ToolCallCtx, ToolHost};
use futures::FutureExt;
use serde::Deserialize;
use serde_json::{Value, json};

/// MCP protocol version offered when the client does not state one.
const DEFAULT_PROTOCOL_VERSION: &str = "2025-06-18";

/// `params._meta` key carrying the model's `tool_use` id.
const TOOL_USE_ID_KEY: &str = "claudecode/toolUseId";

const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_REQUEST: i64 = -32600;
const INVALID_PARAMS: i64 = -32602;
const INTERNAL_ERROR: i64 = -32603;

#[derive(Debug, Deserialize)]
struct RpcMessage {
    #[serde(default)]
    id: Option<Value>,
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    params: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct CallParams {
    name: String,
    #[serde(default)]
    arguments: Option<Value>,
}

#[derive(Deserialize)]
struct CallMeta {
    #[serde(rename = "claudecode/toolUseId")]
    tool_use_id: Option<CompactString>,
}

#[derive(Deserialize)]
struct CallMetaParams {
    #[serde(rename = "_meta")]
    meta: Option<CallMeta>,
}

#[derive(Deserialize)]
struct CallPeek {
    method: Option<String>,
    params: Option<CallMetaParams>,
}

/// The `tool_use_id` the CLI attaches to a `tools/call` (`params._meta`), so
/// the call can be tied to the transcript item of the model's `tool_use`.
pub(crate) fn tool_use_id(message: &str) -> Option<CompactString> {
    // Cheap pre-check: every other message skips the parse.
    if !message.contains(TOOL_USE_ID_KEY) {
        return None;
    }
    let call: CallPeek = serde_json::from_str(message).ok()?;
    if call.method.as_deref() != Some("tools/call") {
        return None;
    }
    call.params?.meta?.tool_use_id.filter(|id| !id.is_empty())
}

/// The JSON-RPC error response for an unknown server name.
pub(crate) fn server_not_found(message: &str, server: &str) -> Value {
    let id = serde_json::from_str::<RpcMessage>(message)
        .ok()
        .and_then(|m| m.id);
    error_response(
        id,
        METHOD_NOT_FOUND,
        &format!("Server '{server}' not found"),
    )
}

/// Handles one raw JSON-RPC message from the CLI and returns the response
/// object to wrap in `mcp_response`. `call` is handed to the tool host for a
/// `tools/call`.
pub(crate) async fn handle(
    host: &dyn ToolHost,
    call: ToolCallCtx,
    server_name: &str,
    message: &str,
) -> Value {
    let rpc: RpcMessage = match serde_json::from_str(message) {
        Ok(rpc) => rpc,
        Err(e) => {
            return error_response(
                None,
                INVALID_REQUEST,
                &format!("invalid JSON-RPC message: {e}"),
            );
        }
    };
    let Some(method) = rpc.method.as_deref() else {
        return error_response(rpc.id, INVALID_REQUEST, "missing method");
    };
    // Notifications carry no id: acknowledge with an empty result.
    let Some(id) = rpc.id.clone() else {
        return json!({"jsonrpc": "2.0", "result": {}});
    };

    match method {
        "initialize" => {
            let version = rpc
                .params
                .as_ref()
                .and_then(|p| p.get("protocolVersion"))
                .and_then(Value::as_str)
                .unwrap_or(DEFAULT_PROTOCOL_VERSION);
            ok_response(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": server_name, "version": env!("CARGO_PKG_VERSION")},
                }),
            )
        }
        "ping" => ok_response(id, json!({})),
        "tools/list" => {
            let tools: Vec<Value> = host
                .tools()
                .into_iter()
                .map(|t| {
                    json!({
                        "name": t.name,
                        "description": t.description,
                        "inputSchema": t.input_schema,
                    })
                })
                .collect();
            ok_response(id, json!({"tools": tools}))
        }
        "tools/call" => {
            let params: CallParams = match rpc.params.map(serde_json::from_value) {
                Some(Ok(p)) => p,
                Some(Err(e)) => {
                    return error_response(
                        Some(id),
                        INVALID_PARAMS,
                        &format!("invalid params: {e}"),
                    );
                }
                None => return error_response(Some(id), INVALID_PARAMS, "missing params"),
            };
            let args = params.arguments.unwrap_or_else(|| json!({}));
            // A panicking tool must not leave the CLI waiting forever.
            match AssertUnwindSafe(host.call(call, &params.name, args))
                .catch_unwind()
                .await
            {
                Ok(out) => {
                    let mut result = json!({"content": [{"type": "text", "text": out.text}]});
                    if out.is_error {
                        result["isError"] = Value::Bool(true);
                    }
                    ok_response(id, result)
                }
                Err(_) => error_response(Some(id), INTERNAL_ERROR, "tool panicked"),
            }
        }
        other => error_response(
            Some(id),
            METHOD_NOT_FOUND,
            &format!("Method not found: {other}"),
        ),
    }
}

fn ok_response(id: Value, result: Value) -> Value {
    let mut m = serde_json::Map::with_capacity(3);
    m.insert("jsonrpc".into(), Value::from("2.0"));
    m.insert("id".into(), id);
    m.insert("result".into(), result);
    Value::Object(m)
}

pub(crate) fn error_response(id: Option<Value>, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id.unwrap_or(Value::Null),
        "error": {"code": code, "message": message},
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use fleet_harness::{ToolDef, ToolOutput};

    struct Host;

    #[async_trait]
    impl ToolHost for Host {
        fn tools(&self) -> Vec<ToolDef> {
            vec![ToolDef {
                name: "echo".into(),
                description: "Echo".into(),
                input_schema: json!({"type": "object"}),
            }]
        }

        async fn call(
            &self,
            _ctx: fleet_harness::ToolCallCtx,
            name: &str,
            args: Value,
        ) -> ToolOutput {
            match name {
                "echo" => ToolOutput::ok(format!("echo:{}", args["text"].as_str().unwrap_or(""))),
                "boom" => panic!("tool bug"),
                _ => ToolOutput::error("unknown tool"),
            }
        }
    }

    async fn rpc(message: Value) -> Value {
        handle(&Host, ToolCallCtx::default(), "fleet", &message.to_string()).await
    }

    #[tokio::test]
    async fn handshake_list_call_and_errors() {
        let init = rpc(json!({"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-11-25"}})).await;
        assert_eq!(init["result"]["protocolVersion"], "2025-11-25");
        assert_eq!(init["result"]["serverInfo"]["name"], "fleet");

        let note = rpc(json!({"jsonrpc":"2.0","method":"notifications/initialized"})).await;
        assert_eq!(note, json!({"jsonrpc":"2.0","result":{}}));

        let list = rpc(json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
        assert_eq!(list["result"]["tools"][0]["name"], "echo");
        assert_eq!(
            list["result"]["tools"][0]["inputSchema"],
            json!({"type":"object"})
        );

        let call = rpc(json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hi"}}})).await;
        assert_eq!(
            call,
            json!({"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"echo:hi"}]}})
        );

        let bad =
            rpc(json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nope"}}))
                .await;
        assert_eq!(bad["result"]["isError"], true);

        let no_params = rpc(json!({"jsonrpc":"2.0","id":4,"method":"tools/call"})).await;
        assert_eq!(no_params["error"]["code"], INVALID_PARAMS);

        let unknown = rpc(json!({"jsonrpc":"2.0","id":5,"method":"resources/list"})).await;
        assert_eq!(unknown["error"]["code"], METHOD_NOT_FOUND);
        assert_eq!(unknown["id"], 5);

        let boom =
            rpc(json!({"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"boom"}}))
                .await;
        assert_eq!(boom["error"]["code"], INTERNAL_ERROR);
    }

    #[tokio::test]
    async fn garbage_is_an_invalid_request_not_a_hang() {
        let r = handle(&Host, ToolCallCtx::default(), "fleet", "not json").await;
        assert_eq!(r["error"]["code"], INVALID_REQUEST);
    }

    #[test]
    fn tool_use_id_is_read_from_a_tools_call_meta_only() {
        let call = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
            "name":"echo","arguments":{},"_meta":{"claudecode/toolUseId":"toolu_01","progressToken":2}}});
        assert_eq!(tool_use_id(&call.to_string()).as_deref(), Some("toolu_01"));
        let list = json!({"jsonrpc":"2.0","id":1,"method":"tools/list",
            "params":{"_meta":{"claudecode/toolUseId":"toolu_01"}}});
        assert_eq!(tool_use_id(&list.to_string()), None);
        let bare = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo"}});
        assert_eq!(tool_use_id(&bare.to_string()), None);
        assert_eq!(tool_use_id("not json claudecode/toolUseId"), None);
    }

    #[test]
    fn unknown_server_echoes_the_request_id() {
        let r = server_not_found(r#"{"jsonrpc":"2.0","id":9,"method":"initialize"}"#, "other");
        assert_eq!(r["id"], 9);
        assert_eq!(r["error"]["code"], METHOD_NOT_FOUND);
        assert_eq!(r["error"]["message"], "Server 'other' not found");
    }
}
