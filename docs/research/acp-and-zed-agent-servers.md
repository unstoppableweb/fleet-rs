# ACP in depth: spec, Rust SDK, and how Zed acts as an ACP client

Research slice for fleet-rs (pure-Rust meta-harness daemon, tokio, hundreds to thousands of concurrent agent sessions).
Date of research: 2026-11-02. All reference trees are read-only; nothing under `references/` was modified.

## 0. Legend, sources, how to read citations
Every claim is tagged **[V]** (verified by reading source/docs/registry data cited on the line) or **[I]** (inferred; reasoning stated).

Path prefixes used below:

- `ACP/` = `references/agent-client-protocol` (spec repo, schema crate, JSON schemas, docs, RFDs).
- `ZED/` = `references/zed`.
- `SDK5/` = the **published** `agent-client-protocol` 5.0.0 crate (tarball from `static.crates.io`, extracted to
  `<scratch dir>/acpcrate/v500/agent-client-protocol-5.0.0/`).
- `NPM/` = npm tarballs of the Claude and Codex ACP adapters, extracted under `.../scratchpad/npm/{claude,codex}/package/`.
- `REG/` = the live ACP registry JSON fetched from `https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json` (`.../scratchpad/registry/registry.json`).

## 1. TL;DR
1. Official crate: `agent-client-protocol` **5.0.0** (published today, 2026-11-02, MSRV 1.88, edition 2024, Apache-2.0). It is **runtime-agnostic
   (futures only), and all handles/futures are `Send`** (compile-time asserted). It is NOT the old `?Send`/`LocalBoxFuture` trait design. [V]
2. Wire protocol is **JSON-RPC 2.0 over newline-delimited stdio**; protocol integer version **1** is stable, **2** is an unstable draft that
   changes the prompt lifecycle (response no longer ends the turn) and removes `fs/*`, `terminal/*`, `session/set_mode`, `session/load`. [V]
3. **One agent process hosts many sessions** (spec: "one Agent can run several independent sessions"; Zed keeps one process per agent per
   project; `claude-agent-acp` and `codex-acp` both keep a session map). Each Claude session still spawns its own `claude` CLI child. [V]
4. Zed's launch story changed: agents come from the **ACP Agent Registry** (CDN JSON), not hard-coded adapters. Claude = `npx`
   `@agentclientprotocol/claude-agent-acp@0.100.0`; Codex = `npx` `@agentclientprotocol/codex-acp@2.5.0` (now TypeScript wrapping `codex app-server`). [V]
5. Zed's `!Send` bridge: SDK handler closures are `Send` and only **enqueue boxed work items on an unbounded mpsc**; a foreground (GPUI) task
   drains and mutates `!Send` entities. The I/O future runs on a background executor. [V]
6. Recommendation (s10): depend on the official crate (no default features), spawn/own child processes ourselves with tokio and feed
   `Lines`/`ByteStreams`; keep ACP types behind an adapter boundary because the SDK has had ~5 majors in 4 months.

## 2. Repositories, crates, versions

### 2.1 `references/agent-client-protocol` (spec repo)
Workspace members (`ACP/Cargo.toml:1-13`) [V]:

| Crate (dir) | Version | Purpose | Evidence |
|---|---|---|---|
| `agent-client-protocol-schema` (`ACP/agent-client-protocol-schema`) | **1.15.1** | Serde types for the wire protocol (v1 stable, v2 behind `unstable_protocol_v2`). No async code. | `agent-client-protocol-schema/Cargo.toml:4` |
| `agent-client-protocol-json-schema-v1` (`ACP/schema/v1`) | 1.29.1 | Marker crate for JSON Schema release artifacts (`schema.json`, `schema.unstable.json`, `meta*.json`) | `schema/v1/Cargo.toml:3` |
| `agent-client-protocol-json-schema-v2` (`ACP/schema/v2`) | 2.0.0-alpha.13 | Same, for the v2 draft | `schema/v2/Cargo.toml:3` |

Version numbers are therefore three distinct things: Rust schema crate (1.15.1), JSON-Schema release tag (v1.29.1), wire `protocolVersion` integer (1). [V]
Latest changelog entry: 1.15.1, 2026-11-02 (`ACP/CHANGELOG.md:5-9`); 1.15.0 added unstable `session/archive`, `session/status`, `session/set_title`,
`auth/status`, `proxy/initialize` (`ACP/CHANGELOG.md:11-21`).

Schema crate features (`agent-client-protocol-schema/Cargo.toml:21-60`) [V]: `schemars` (default, optional JsonSchema impls; disable with
`default-features = false` for a serde-only build), `unstable` umbrella (= `unstable_auth_status`, `unstable_llm_providers`, `unstable_mcp_over_acp`,
`unstable_plan_operations`, `unstable_proxy_chains`, `unstable_session_archive`, `unstable_session_fork`, `unstable_session_status`,
`unstable_session_set_title`, `unstable_session_system_prompt`, `unstable_subagents`, `unstable_end_turn_token_usage`), and `unstable_protocol_v2`
(deliberately NOT in the umbrella, line 44-46). Deps: serde, serde_json (`preserve_order`, `raw_value`), serde_with, derive_more, strum, anyhow.

### 2.2 The main crate: `agent-client-protocol` (repo `agentclientprotocol/rust-sdk`)
Verified against crates.io API (`https://crates.io/api/v1/crates/agent-client-protocol`) on 2026-11-02 [V]:

| Version | Published | Notes |
|---|---|---|
| **5.0.0** | 2026-11-02 | current; depends on `agent-client-protocol-schema =1.15.1` (`SDK5/Cargo.toml` deps); `SDK5/CHANGELOG.md:5-48` |
| 3.6.0 | 2026-10-28 | **what Zed pins** (`ZED/Cargo.toml:535`: `version = "=3.6.0", features = ["schemars","unstable","unstable_protocol_v2"]`); resolves schema 1.13.0 (`ZED/Cargo.lock:331-368`) |
| 3.0.0 | 2026-10-06 | made native transports opt-in features (`SDK5/CHANGELOG.md:124-135`) |
| 0.12.0 | 2026-05-16 | "remove direct dependency on tokio" (`SDK5/CHANGELOG.md:588`) |

Sibling crates (all 5.0.0 except tokio): `agent-client-protocol-derive`, `-rmcp` (rmcp MCP-server integration), `-conductor` (proxy-chain
orchestrator), `-http` (HTTP + WebSocket transport; deps include axum 0.8, tokio 1.52, reqwest 0.13, async-tungstenite) and a **stale**
`agent-client-protocol-tokio` **0.11.1** (2026-04-21, depends on `agent-client-protocol ^0.11.1`, so incompatible with 5.x). [V: crates.io API]

Churn warning [V]: majors 1.0 (Jun) -> 2.0 (Jul) -> 3.0 (Oct 6) -> 5.0 (Nov 2) and the schema pin is an exact `=` requirement, so any direct
schema-crate dependency "must allow the exact version this crate pins" (`SDK5/src/lib.rs:144-150`).

## 3. Rust SDK runtime model (the important part for fleet-rs)

### 3.1 Runtime neutrality and Send-ness [V]
- Deps are `futures` (std, async-await), `futures-concurrency`, `serde`, `serde_json`, `tracing`, `uuid`, `rustc-hash` (`SDK5/Cargo.toml` deps).
  **No tokio in normal dependencies**; tokio appears only under `[dev-dependencies]` (`SDK5/Cargo.toml:408-419`).
- `No features are enabled by default` (`SDK5/src/lib.rs:111`). `process` (async-process + async-io + rustix) provides `AcpAgent`;
  `stdio` (blocking crate) provides `Stdio`; `schemars` is opt-in.
- `Handlers, transports, and connection futures must be Send on every target` (`SDK5/src/lib.rs:177-179`).
- Compile-time assertions in `SDK5/tests/auto_traits.rs:25-110`: `ConnectionTo<Agent|Client>` are `Send+Sync+'static`; `Builder`, `Responder`,
  `SentRequest`, `Dispatch`, `ActiveSession` are `Send+'static`; futures returned by `connect_with`, `send_request().block_task()`,
  `build_session_cwd().start_session()`, `load_session` are `Send` ("so they can run on a multi-threaded executor", line 133-134).
  The crate's own integration tests use `#[tokio::test]` (`SDK5/tests/connection_termination.rs:22`).
- Handler closure bounds: `F: AsyncFnMut(Notif, Connection) -> Result<T> + Send` (`SDK5/src/jsonrpc.rs:1433`); transports:
  `Lines::new(sink: Sink<String, Error=io::Error> + Send + 'static, stream: Stream<Item=io::Result<String>> + Send + 'static)`
  (`SDK5/src/jsonrpc.rs:7099-7110`); `ByteStreams::new(AsyncWrite + Send, AsyncRead + Send)` where these are **`futures::io`** traits, so tokio
  I/O needs `tokio_util::compat` (`SDK5/src/jsonrpc.rs:7250-7265`).

### 3.2 API shape (v5) [V]
```rust
// SDK5/src/lib.rs:62-90 (doc example, compiled as no_run)
Client.v1()                       // pick role + protocol version (Client.v2() with unstable_protocol_v2)
    .name("my-client")
    .on_receive_request(async |req: RequestPermissionRequest, responder, cx| { responder.respond(..) },
                        agent_client_protocol::on_receive_request!())   // macro = `Box::pin` hack for async-closure typing
    .on_receive_notification(async |n: SessionNotification, cx| { Ok(()) },
                             agent_client_protocol::on_receive_notification!())
    .connect_with(transport, async |cx: v1::ConnectionTo<Agent>| {
        cx.send_request(InitializeRequest::new(ProtocolVersion::V1)).block_task().await?;
        cx.build_session_cwd()?.block_task().run_until(async |SessionSetup { mut session, .. }| {
            session.send_prompt("What is 2 + 2?")?;
            let text = session.read_to_string().await?;      // v1::ActiveSession reads its own update stream
            Ok(())
        }).await
    }).await
```

- Roles: `Client`, `Agent`, `Proxy`, `Conductor` (`SDK5/src/lib.rs:123-132`). Version-specific modules `agent_client_protocol::v1` / `::v2`.
  v1 `ActiveSession` yields updates on its own stream (`SessionMessage::PromptResponse` arrives after the turn's updates);
  v2 `ActiveSession` is command-only and updates arrive via typed handlers (`SDK5/src/concepts/sessions.rs:1-14, 98-112`).
- `prepare_request(req).on_receiving_result(cb)` registers the response callback **and an ordering barrier before publishing**, so a fast
  response cannot be dispatched before ordering is chosen; `cancellation_handle()` lets the caller cancel (`SDK5/src/concepts/ordering.rs:26-34`).
- Transports implement `ConnectTo<Role>`: `AcpAgent` (spawn), `Stdio`, `Channel::duplex()`, `Lines`, `ByteStreams`, `DynConnectTo`
  (`SDK5/src/lib.rs:123-148`, `SDK5/tests/auto_traits.rs:94-103`).

### 3.3 Dispatch-loop semantics (scale-relevant) [V]
`SDK5/src/concepts/ordering.rs:5-60`: each connection has **one dispatch loop that processes incoming messages one at a time and waits for each
handler to finish**; handlers registered with `on_receive_*` hold the loop; calling `.block_task()` on a request inside a handler **deadlocks**.
Use `cx.spawn(...)` (requires `Send + 'static` futures, `SDK5/src/jsonrpc.rs:3724-3726`) or `on_receiving_result` instead.
Implication: one slow handler stalls every session multiplexed on that connection. Handlers should only enqueue (exactly what Zed does, s7).

Internals: `connect_with` builds `mpsc::unbounded` outgoing/new-task/dynamic-handler channels (`SDK5/src/jsonrpc.rs:1753-1755`) **[V]**;
so outbound queue depth is unbounded -> memory growth under a slow/stuck agent **[I]**. `connect_with` returns when `main_fn` finishes; on EOF
`incoming_closed()` resolves and is "not itself an error" (`SDK5/src/jsonrpc.rs:1714-1720`) **[V]**.

### 3.4 Process helper `AcpAgent` (feature `process`) [V]
`SDK5/src/acp_agent.rs`:
- Config only has `command`, `args`, `env` (`AcpAgentConfig`, lines 95-160); **no cwd, no rlimits, no stdio redirection**.
- Spawns with `async_process::Command` and `process_group(0)` so the whole tree (npx -> node) can be signalled (lines 296-322).
- Graceful shutdown: drain, close stdin, wait 1 s (`SHUTDOWN_GRACE_PERIOD`), then SIGTERM to the group, 2 s later SIGKILL (lines 24-36, 162-186).
  Dropping an active connection SIGKILLs the process group immediately (`ChildGuard`, lines 353-380).
- Uses `async-io`/`async-process` (not tokio): fine on a tokio runtime but adds async-io's reactor thread **[I]**.

## 4. Protocol surface (v1, stable; schema 1.15.1 / JSON schema 1.29.1)
Transport: stdio, UTF-8, messages newline-delimited and MUST NOT contain embedded newlines; agent stdout carries only ACP messages, stderr
is free-form logging (`ACP/docs/protocol/v1/transports.mdx:13-23`) [V]. No batching in v2; remote transport (Streamable HTTP + WebSocket, one
connection-scoped SSE stream + one per session, `Acp-Connection-Id`/`Acp-Session-Id` headers) is an RFD (`ACP/docs/rfds/streamable-http-websocket-transport.mdx:12-40, 360-386`) [V].

### 4.1 Method names (exact; from `ACP/schema/v1/meta.json` and `meta.unstable.json`) [V]
Client -> Agent requests: `initialize`, `authenticate`, `session/new`, `session/load`, `session/prompt`, `session/list`, `session/resume`,
`session/close`, `session/delete`, `session/set_mode`, `session/set_config_option`, `logout`.
Client -> Agent notifications: `session/cancel`.
Agent -> Client requests: `session/request_permission`, `fs/read_text_file`, `fs/write_text_file`, `terminal/create`, `terminal/output`,
`terminal/release`, `terminal/wait_for_exit`, `terminal/kill`, `elicitation/create`.
Agent -> Client notifications: `session/update`, `elicitation/complete`.
Either direction: `$/cancel_request` (notification; target responds with a result or error `-32800`) (`ACP/docs/protocol/v1/cancellation.mdx:10-22`).
Unstable additions (`meta.unstable.json`): `providers/list|set|disable`, `session/fork`, `session/archive`, `session/unarchive`, `session/status`,
`session/set_title`, `mcp/message`, `auth/status`, `auth/status_update` (notif), `proxy/initialize`, `proxy/successor`.
**`session/set_model` does not exist**: removed; models are config options with `category: "model"` (`ACP/docs/rfds/updates.mdx:343`).

Error codes (`ACP/agent-client-protocol-schema/src/v1/error.rs:157-195`): -32700 parse, -32600 invalid request, -32601 method not found,
-32602 invalid params, -32603 internal, **-32800 request cancelled, -32000 auth required, -32002 resource not found** [V].

### 4.2 Initialization and capabilities
```json
// -> initialize (ACP/docs/protocol/v1/initialization.mdx:28-48)
{"jsonrpc":"2.0","id":0,"method":"initialize","params":{
  "protocolVersion":1,
  "clientCapabilities":{"auth":{"terminal":true},"fs":{"readTextFile":true,"writeTextFile":true},"terminal":true},
  "clientInfo":{"name":"my-client","title":"My Client","version":"1.0.0"}}}
// <- 
{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":1,
  "agentCapabilities":{"loadSession":true,
     "promptCapabilities":{"image":true,"audio":true,"embeddedContext":true},
     "mcpCapabilities":{"http":true,"sse":true}},
  "agentInfo":{"name":"my-agent","title":"My Agent","version":"1.0.0"},"authMethods":[]}}
```

Shapes (field names from `ACP/schema/v1/schema.json`; Rust at `agent.rs`/`client.rs` in `agent-client-protocol-schema/src/v1/`) [V]:
- `ClientCapabilities` (`client.rs:3352`): `fs{readTextFile,writeTextFile}`, `terminal:bool`, `auth{terminal:bool}`, `elicitation{form,url}`,
  `session{configOptions{boolean}, compaction, notices}`, `_meta`.
- `AgentCapabilities` (`agent.rs:5040`): `loadSession:bool`, `promptCapabilities{image,audio,embeddedContext}` (`agent.rs:6089`),
  `mcpCapabilities{http,sse}` (`agent.rs:6170`), `sessionCapabilities{list,delete,additionalDirectories,resume,close}` (`agent.rs:5218`), `auth{logout}`.
- Rule: all capabilities optional; omitted = unsupported (`initialization.mdx:93-97`). Version negotiation: agent echoes the client's version if
  supported, else returns its latest; client disconnects if it can't speak it (`initialization.mdx:84-91`).
- `AuthMethod` (`agent.rs:984`): default type `agent` ({id,name,description}); `type:"terminal"` ({id,name,args,env}) means the client re-launches the
  same agent command interactively (`ACP/docs/protocol/v1/authentication.mdx:55-110`). `authenticate` request: `{"methodId":"agent-login"}`
  -> `{}`; `logout` gated by `agentCapabilities.auth.logout`.

### 4.3 Sessions
```json
// session/new (ACP/docs/protocol/v1/session-setup.mdx:51-66)
{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/home/user/project",
  "mcpServers":[{"name":"filesystem","command":"/path/to/mcp-server","args":["--stdio"],"env":[]}]}}
// <- {"jsonrpc":"2.0","id":1,"result":{"sessionId":"sess_abc123def456"}}   (plus optional "modes", "configOptions")
```

- `NewSessionRequest {cwd, additionalDirectories?, mcpServers[], _meta}` (`agent.rs:1224`); `NewSessionResponse {sessionId, modes?, configOptions?}` (`agent.rs:1326`).
  `cwd` MUST be absolute and MUST be used "regardless of where the Agent subprocess was spawned" (`session-setup.mdx:296-303`) [V].
- `McpServer` (`agent.rs:3749`): stdio `{name,command,args,env:[{name,value}]}` (all agents MUST support); `{"type":"http","name","url","headers":[{name,value}]}` if
  `mcpCapabilities.http`; `{"type":"sse",...}` if `.sse`; unstable `{"type":"acp","id"}` (MCP over ACP) [V].
- `session/load {sessionId,cwd,mcpServers,additionalDirectories?}` only if `loadSession`; agent MUST replay full history as `session/update`
  (`user_message_chunk` / `agent_message_chunk` ...) and then answer `{}` (`session-setup.mdx:75-150`). `session/resume` (capability
  `sessionCapabilities.resume`) restores without replay; `session/close` frees resources; `session/list` paginates with `cursor`; `session/delete` optional.
- `additionalDirectories` must be absolute and only sent if `sessionCapabilities.additionalDirectories` (`session-setup.mdx:352-363`).
- Modes and models: `session/set_mode {sessionId, modeId}` (legacy; v1 still has `modes` on new/load) and `session/set_config_option`:

```json
// ACP/docs/protocol/v1/session-config-options.mdx:262-271, 294-300
{"method":"session/set_config_option","params":{"sessionId":"sess_abc123def456","configId":"mode","value":"code"}}
{"method":"session/set_config_option","params":{"sessionId":"sess_abc123def456","configId":"brave_mode","type":"boolean","value":true}}
// response: complete list of all options with current values; options look like
{"id":"model","name":"Model","category":"model","type":"select","currentValue":"model-1",
 "options":[{"value":"model-1","name":"Model 1"},{"value":"model-2","name":"Model 2"}]}
```
  Categories: `mode`, `model`, `model_config`, ... (clients must tolerate unknown). Unknown-type options are ignored by clients (`ACP/CHANGELOG.md`, 1.14.0 "Clients ignore config options of unknown type").

### 4.4 Prompt turn
```json
// ACP/docs/protocol/v1/prompt-turn.mdx:85-109
{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"sess_abc123def456","prompt":[
  {"type":"text","text":"Can you analyze this code for potential issues?"},
  {"type":"resource","resource":{"uri":"file:///home/user/project/main.py","mimeType":"text/x-python","text":"def process_data..."}}]}}
// <- {"jsonrpc":"2.0","id":2,"result":{"stopReason":"end_turn"}}
```
- `ContentBlock` (`content.rs:32`): `text | image{data,mimeType,uri?} | audio | resource_link{uri,name,...} | resource{resource}`; clients MUST restrict to
  `promptCapabilities` (`prompt-turn.mdx:113-118`).
- `StopReason` (`agent.rs:4409`): `end_turn | max_tokens | max_turn_requests | refusal | cancelled`.
- Cancel: notification `{"method":"session/cancel","params":{"sessionId":"..."}}`. Client SHOULD mark non-finished tool calls cancelled locally
  and MUST answer all pending `session/request_permission` with `outcome: cancelled`; agent MUST finish with `stopReason: "cancelled"`
  (not an error) after flushing updates (`prompt-turn.mdx:547-575`) [V].
- Whether a session accepts a second `session/prompt` while one is in flight is **not stated in v1 docs** (searched; v2 defines "prompts not yet
  inserted get -32800", `ACP/docs/protocol/v2/migration.mdx` method table) -> **[I]** treat v1 as one active turn per session. The Claude adapter
  keeps a per-session `turnQueue` (`NPM/claude/package/dist/acp-agent.js:2347`) [V].

### 4.5 `session/update` notification variants (v1 stable, `client.rs:105`; discriminator `sessionUpdate`) [V]
`user_message_chunk`, `agent_message_chunk`, `agent_thought_chunk` (all `{content: ContentBlock, messageId?}`), `tool_call`, `tool_call_update`, `plan`,
`available_commands_update`, `current_mode_update`, `config_option_update`, `session_info_update` ({title?, updatedAt?}), `usage_update`,
`notice` ({severity,title,description?}, needs client `session.notices`), `compaction_update`, `compaction_summary_chunk` (needs `session.compaction`).
Unstable adds: `plan_update`, `plan_removed`, `subagent_update`, `session_message`, `session_message_chunk` (`schema.unstable.json`).

```json
// agent_message_chunk  (ACP/docs/protocol/v1/session-setup.mdx:131-143 shape)
{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess_789xyz","update":{
  "sessionUpdate":"agent_message_chunk","messageId":"msg_agent_c42b9","content":{"type":"text","text":"The capital of France is Paris."}}}}
// tool_call  (ACP/docs/protocol/v1/tool-calls.mdx:19-33)
{"method":"session/update","params":{"sessionId":"sess_abc123def456","update":{
  "sessionUpdate":"tool_call","toolCallId":"call_001","title":"Reading configuration file","name":"read_file","kind":"read","status":"pending"}}}
// tool_call_update (partial patch; only toolCallId required) (tool-calls.mdx:109-125)
{"method":"session/update","params":{"sessionId":"sess_abc123def456","update":{
  "sessionUpdate":"tool_call_update","toolCallId":"call_001","status":"in_progress",
  "content":[{"type":"content","content":{"type":"text","text":"Found 3 configuration files..."}}]}}}
// plan (agent-plan.mdx:16-47, full replacement) / available_commands_update (slash-commands.mdx:14-45) / usage_update (prompt-turn.mdx:430-446)
{"sessionUpdate":"plan","entries":[{"content":"Analyze the codebase","priority":"high","status":"pending"}]}
{"sessionUpdate":"available_commands_update","availableCommands":[{"name":"web","description":"Search the web","input":{"hint":"query"}}]}
{"sessionUpdate":"usage_update","used":53000,"size":200000,"cost":{"amount":0.045,"currency":"USD"}}
```

- `ToolCall` (`tool_call.rs:29`): `{toolCallId, title, name?, kind?, status?, content[], locations[{path,line?}], rawInput?, rawOutput?}`.
  `ToolKind` (`tool_call.rs:473`): `read edit delete move search execute think fetch switch_mode other`. `ToolCallStatus` (`tool_call.rs:514`):
  `pending in_progress completed failed`. `ToolCallContent` (`tool_call.rs:546`): `{type:"content",content}`, `{type:"diff",path,oldText?,newText}`,
  `{type:"terminal",terminalId}`.
- `Plan {entries[{content, priority: high|medium|low, status: pending|in_progress|completed}]}` (`plan.rs:33, 455`).
- v1 chunk updates have optional `messageId`; Zed notes "Some ACP servers echo user chunks back" (`ZED/crates/acp_thread/src/acp_thread.rs:4885-4896`) [V].

### 4.6 Permission, fs, terminals
```json
// agent -> client (tool-calls.mdx:143-168), client response (tool-calls.mdx:176-184), cancelled form (:197-205)
{"jsonrpc":"2.0","id":5,"method":"session/request_permission","params":{"sessionId":"sess_abc123def456",
  "toolCall":{"toolCallId":"call_001"},
  "options":[{"optionId":"allow-once","name":"Allow once","kind":"allow_once"},{"optionId":"reject-once","name":"Reject","kind":"reject_once"}]}}
{"jsonrpc":"2.0","id":5,"result":{"outcome":{"outcome":"selected","optionId":"allow-once"}}}
{"jsonrpc":"2.0","id":5,"result":{"outcome":{"outcome":"cancelled"}}}
```
`PermissionOptionKind`: `allow_once | allow_always | reject_once | reject_always` (`client.rs:2306`). `toolCall` is a `ToolCallUpdate` so the first sight of a
tool call may be the permission request itself.

```json
{"method":"fs/read_text_file","params":{"sessionId":"s","path":"/abs/path","line":10,"limit":50}}   -> {"content":"..."}   (file-system.mdx:30-55)
{"method":"fs/write_text_file","params":{"sessionId":"s","path":"/abs/path","content":"..."}}      -> {}
{"method":"terminal/create","params":{"sessionId":"s","command":"npm","args":["test"],"env":[{"name":"NODE_ENV","value":"test"}],
   "cwd":"/abs","outputByteLimit":1048576}}                                                         -> {"terminalId":"term_xyz789"}   (terminals.mdx:40-65)
```
`terminal/output -> {output, truncated, exitStatus?{exitCode?,signal?}}` (`client.rs:2946`), `terminal/wait_for_exit`, `terminal/kill`,
`terminal/release` (agent MUST release). Agents MUST NOT call fs/terminal methods unless the client advertised them (`file-system.mdx:25`, `terminals.mdx:25`) [V].
The `sessionId` in fs requests determines which roots are in scope.

### 4.7 Unstable / draft features to note
- Unstable v1 features (schema feature-gated; methods in `meta.unstable.json`): fork/archive/status/set_title, `providers/*`, MCP-over-ACP, `plan_update`, subagents, proxy chains [V].
- **v2 draft** (`ACP/docs/protocol/v2/migration.mdx:1-120`) [V]: `session/prompt` response now only acknowledges acceptance; progress and the stop reason
  arrive as `state_update` (`running | idle | requires_action`); updates are upserts with omit/null/value patch semantics; `tool_call` removed (first
  `tool_call_update` creates); `plan` -> `plan_update` with `planId`; `session/load` removed (use `session/resume` + `replayFrom`); `session/set_mode`
  removed (modes are config options); **`fs/*` and `terminal/*` removed** (use client-provided MCP servers); `authenticate` -> `auth/login`;
  `info`/`capabilities` field names symmetric; unknown enum values tolerated; error `-32022` for version mismatch (`migration.mdx:30`).
  Adapters already speak it: Claude adapter `CLAUDE_AGENT_ACP_PROTOCOL=v1|v2|auto` (`NPM/claude/package/README.md` "Experimental ACP v2", `dist/index.js:82`).

## 5. Zed `crates/agent_servers`: how external agents are launched

### 5.1 Layering [V]
- `trait AgentServer` (`ZED/crates/agent_servers/src/agent_servers.rs:51-105`): `connect(delegate, project, cx) -> Task<Result<Rc<dyn AgentConnection>>>`,
  plus default mode/config persistence. Only one production impl: `CustomAgentServer` (`custom.rs:23`). Ids: `GEMINI_ID="gemini"`,
  `CLAUDE_AGENT_ID="claude-acp"`, `CODEX_ID="codex-acp"`, `CURSOR_ID="cursor"` (`custom.rs:17-20`).
- `trait AgentConnection` (`ZED/crates/acp_thread/src/connection.rs:95-300`, provider-neutral!): `new_session`, `load_session`, `resume_session`,
  `close_session`, `prompt`, `cancel`, `authenticate`, `auth_methods`, `session_modes`, `session_config_options`, `session_list`, `supports_*` probes.
  Implemented by `AcpConnection` (v1, `acp/v1.rs:73`) and `AcpV2Connection` (`acp/v2.rs`), plus Zed's native agent. This is the closest existing precedent
  for fleet-rs's provider-neutral abstraction.

### 5.2 Three resolution strategies [V]
1. **User-defined custom agent** (settings `agent_servers.<name> = {type:"custom", command, args, env}`): `LocalCustomAgent::get_command` merges
   `ProjectEnvironment` default env, then command env, then per-call extra env, then appends extra args (`agent_server_store.rs:1564-1595`).
2. **Registry `npx`** (Claude, Codex, Gemini, ...): `LocalRegistryNpxAgent` (`:1342-1456`): per-agent install dir
   `paths::external_agents_dir()/registry/npx/<id>`; a process-wide async mutex per dir serializes `npm install <pkg> --save-exact` ("concurrent installs
   in the same directory can leave packages half-extracted", `:1396-1400, 1459-1485`); repairs incomplete `node_modules` (missing package.json,
   `:1487-1548`); reads the package's bin via `read_package_executable`; runs it with Zed's **bundled/managed node** (`node_runtime.binary_path()`),
   not `npx` itself: `path = node, args = [<bin.js>, ...registry args, ...extra]`. Version is bounded as an npm range `pkg@0.0.0 - <ver>`
   (ceiling, not pin) to survive users' `min-release-age` policies (`:1550-1562`).
3. **Registry `binary`** (Codex was a binary earlier; Cursor, Goose, OpenCode...): `LocalRegistryArchiveAgent` (`:1118-1331`): key `"{darwin|linux|windows}-{aarch64|x86_64}"`,
   download archive/raw binary to `external_agents_dir()/registry/<id>/<versioned dir>`, verify sha256 (from registry or GitHub release asset digest),
   `cmd` must start with `./` and contain no `..` (or equal `node`), delete stale version dirs in background (`:1152-1331`). Loading status and
   "new version available" are surfaced through `watch` channels (`:1129-1130`, `agent_connection_store.rs:247-263`).

### 5.3 The registry [V]
- URL `https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json`, refresh throttled to 1 h, 30 s fetch timeout, cached on disk
  (`ZED/crates/project/src/agent_registry_store.rs:20-24, 625-630`). Entry schema `{id,name,version,description,repository?,website?,license_url?,icon?,
  distribution:{binary:{<os-arch>:{archive,cmd,args?,sha256?,env?}} | npx:{package,args?,env?} | uvx}}` (`:636-685`); spec RFD `ACP/docs/rfds/acp-agent-registry.mdx`.
- Live registry (version "1.0.0", 44 agents, fetched today) [V: REG]: `claude-acp 0.100.0 -> npx @agentclientprotocol/claude-agent-acp@0.100.0`;
  `codex-acp 2.5.0 -> npx @agentclientprotocol/codex-acp@2.5.0`; `gemini 0.66.0 -> npx @google/gemini-cli@0.66.0 --acp`; `opencode` binary `./opencode acp`;
  `cursor` binary `./dist-package/cursor-agent acp`; `goose` binary `./goose acp`; `github-copilot-cli` npx `@github/copilot --acp`;
  `kimi`, `kiro`, `qwen-code`, `junie`, `amp-acp`, etc. Note: `ZED/crates/agent_ui/src/conversation_view.rs:10033` still mentions the older
  `zed-industries/codex-acp` GitHub binary release (v0.9.4); the registry moved Codex to the npm package.
- The npm packages are the **official ACP-org adapters** [V: NPM]: `@agentclientprotocol/claude-agent-acp@0.100.0` (deps: `@anthropic-ai/claude-agent-sdk 0.3.316`,
  `@agentclientprotocol/sdk 2.4.0`, node >= 22; bin `claude-agent-acp`), `@agentclientprotocol/codex-acp@2.5.0` (deps `@openai/codex ^0.165.0`,
  `vscode-jsonrpc`, `@agentclientprotocol/sdk ~2.1.0`; bin `codex-acp`). Repos: `github.com/agentclientprotocol/{claude-agent-acp,codex-acp}`.
  The pre-registry name `@zed-industries/claude-code-acp` does not appear anywhere in this Zed tree (grep) [V].

### 5.4 Environment and args Zed injects (`custom.rs:230-252`) [V]
- All: proxy env (`HTTPS_PROXY`/`HTTP_PROXY`, `NO_PROXY=localhost,127.0.0.1` when proxy set, `agent_servers.rs:114-135`); `NO_BROWSER=1` when configured.
- Claude: `ANTHROPIC_API_KEY=""` (force subscription/OAuth path rather than inheriting a stray key). The e2e test also sets `CLAUDE_CONFIG_DIR`,
  `CLAUDE_CODE_OAUTH_TOKEN=""`, `CLAUDE_AGENT_ACP_EXPERIMENTAL_V2` (`acp.rs:1416-1431`).
- Codex: forwards `CODEX_API_KEY`, `OPEN_AI_API_KEY` from Zed's env. Gemini: `SURFACE=zed`, `GEMINI_API_KEY` from env or keychain.
- Client capabilities advertised (`v1.rs:484-519`): `fs.read/write`, `terminal:true`, `auth.terminal`, `elicitation{form,url}`, `session{configOptions.boolean,
  compaction,notices}`, optional `subagents`, and **`_meta: {"terminal_output": true, "terminal-auth": true}`** (+ `parameterizedModelPicker` for Cursor).

### 5.5 Claude/Codex adapter `_meta` extensions Zed consumes [V]
`handle_session_notification` (`acp/v1.rs:10208-10395`) reads non-standard keys: on `tool_call` `_meta.terminal_info {terminal_id, cwd}` creates a
display-only terminal; on `tool_call_update` `_meta.terminal_output {terminal_id, data}` streams bytes and `_meta.terminal_exit {terminal_id, exit_code, signal}`
finishes it (lines 10296, 10347, 10364). This is how Claude's own `Bash` tool output is shown without the agent using `terminal/*` client methods.
The Claude adapter also accepts `_meta.claudeCode.options` (SDK option pass-through, `NPM/claude/.../acp-agent.js:503, 523`) on `session/new|load`, and the
legacy `_meta.additionalRoots`.

## 6. `crates/acp_thread`: the client-side thread model
(all `ZED/crates/acp_thread/src/acp_thread.rs` unless noted; the file is 25,770 lines, heavily UI-coupled with `Entity<Markdown>`, `Entity<Diff>`, etc.) [V]

- `AgentThreadEntry` (`:565`): `UserMessage | AssistantMessage | SessionMessage | ToolCall | Elicitation | ContextCompaction`. Assistant messages are
  vectors of `AssistantMessageChunk` (message vs thought, `:451`).
- `AcpThread` (`:3630`) per session: entries, notices (live-only, never history), `permission_requests: IndexMap<PermissionRequestId, PermissionRequest>`,
  `plans`, token usage and cost, `available_commands`, `terminals: HashMap<TerminalId, Entity<Terminal>>`, buffered terminal output/exit for events
  arriving before the terminal is registered (`pending_terminal_output/exit`), `running_turn`, `submissions`.
- `handle_session_update` (`:4873-5050`) is a plain `match` over all SessionUpdate variants into entry mutations (chunks append to last message of the
  same kind; `tool_call` upserts; `tool_call_update` patches; `plan` replaces).
- **Tool call state machine.** Wire status is only `pending|in_progress|completed|failed`; Zed layers a local status
  (`ToolCallStatus`, `:2002`): `Pending, WaitingForConfirmation, InProgress, Completed, Failed, Rejected, Canceled`. `ToolCall` stores both
  `reported_status` and `local_status` (`:1181-1207`) so a user-side decision (Rejected/Canceled/WaitingForConfirmation) overrides the agent-reported
  state until the agent reports again. Transitions: permission request installs `WaitingForConfirmation` (`install_tool_call_authorization`, `:6728`);
  `authorize_permission_request` maps `allow_*` -> status-after-grant (`InProgress`) and `reject_*` -> `Rejected` (`:6830-6890`); cancel marks pending as `Canceled`.
- **Permission handling.** `request_tool_call_authorization_with_id` (`:6684`) upserts the tool call from the request's `toolCall`, creates a `oneshot` per request
  keyed by a fresh `PermissionRequestId` (UUID), emits `ToolAuthorizationRequested`, and returns a `Task` that resolves with `Selected | Cancelled`.
  A second request for the same tool call cancels the first (`:6735-6741`). The v1 request handler (`acp/v1.rs:10031-10092`) races the user decision against the SDK's
  request cancellation (`responder.cancellation().run_until_cancelled`) and on `-32800` calls `cancel_permission_request`.
  `AuthorizationKind::{PermissionGrant, ActionChoice}` (`:1987`) distinguishes grant/deny prompts from "choose an action" prompts.
- **Cancel** (`:7511-7580`): sends `session/cancel` via `connection.cancel`, cancels outstanding elicitations, marks pending entries `Canceled` with
  `Cancelled` permission outcome, and awaits the prompt task. Connection layer sets `suppress_abort_err` so Gemini-style `"This operation was aborted"`
  internal errors become `StopReason::Cancelled` (`v1.rs:1650-1706`; workaround for google-gemini/gemini-cli#6656) [V].
- **Terminals.** Two kinds: (a) client-executed `terminal/create` (`handle_create_terminal`, `v1.rs:10397-10456`): Zed spawns the process through
  `create_terminal_entity`, optionally OS-sandboxed (`SandboxWrap`, macOS Seatbelt / Linux Bubblewrap, `acp_thread/src/terminal.rs:35-90`), registers it in the thread
  under a fresh UUID `TerminalId`, handles `output/wait_for_exit/kill/release`; (b) agent-owned *display* terminals fed from `_meta` (s5.5) and in v2 from
  `terminal_update`/`terminal_output_chunk`. `Terminal::current_output` truncates at `outputByteLimit`.
- `crates/acp_tools/src/acp_tools.rs` (844 lines) is the ACP **log viewer** (`dev: open acp logs`) over `AcpDebugLog` (`agent_servers/src/acp/debug_log.rs`): raw JSON lines in/out + stderr per
  connection, request-id->method pairing, `subscribe()` = backlog + `async_channel`. The log also recovers an `initialize` response from an agent that exited right after answering (`acp.rs:183-221`) [V].

## 7. `!Send` -> GPUI bridge, framing, lifecycle

### 7.1 Threading pattern [V]
```
 agent process stdout --(smol/futures lines stream)--> SDK dispatch loop  (background executor, `Send` future)
                                                        | handler closure: just `enqueue_request/enqueue_notification(dispatch_tx, req, responder, fn_ptr)`
                                                        v   mpsc::UnboundedSender<Box<dyn ForegroundWorkItem: Send>>
 foreground (GPUI) task:  while let Some(work) = rx.next().await { work.run(cx, &ClientContext) }   // touches Rc/Entity/RefCell, !Send
```
- `client_builder` (`ZED/crates/agent_servers/src/acp/v1.rs:405-482`): comment "Each handler forwards its inputs onto the foreground dispatch queue. The SDK requires
  the closure to be `Send`" - macros `on_request!`/`on_notification!` wrap `enqueue_*` and return `Ok(())` immediately, so the dispatch loop never blocks (this is exactly
  the discipline `SDK5/src/concepts/ordering.rs` demands).
- `ForegroundWorkItem: Send` with `run(self, cx: &mut AsyncApp, ctx: &ClientContext)` and `reject()` (called if the queue is closed so the `Responder` still answers with an error,
  `acp.rs:257-282, 360-380`). `ClientContext` holds `Rc<RefCell<HashMap<SessionId, AcpSession>>>` - the `!Send` state (`acp.rs:245-255`).
- Pre-response race: a `session/update` can arrive *before* the `session/new` response is applied (session id unknown yet). Zed stages them in
  `PendingSessionUpdates` bounded to **1024 updates / 16 MiB** and flushes after registration (`acp/session_updates.rs:9-70`); `new_session_registers_before_immediate_update` test (`v1.rs:8502`).
  The v1 handler logs and drops notifications for unknown sessions (`v1.rs:10216-10224`).

### 7.2 Stdio framing [V]
`acp/transport.rs:31-145`: spawn via Zed's `ShellBuilder` (non-interactive, literal args; or an SSH/remote wrapper for remote projects), set env and cwd (= first project root),
pipe stdin/stdout/stderr. Incoming: `BufReader(stdout).lines()` stream boxed as `BoxStream<io::Result<String>>`; outgoing: `futures::sink::unfold` writing `line + '\n'`; both recorded in the debug log.
Passed to the SDK as `Lines::new(outgoing, incoming)` (`v1.rs:569`). Stderr is read line-by-line, logged at `warn` and recorded (`:120-136`). The SDK handles JSON-RPC
(de)serialization; Zed never frames bytes itself.

### 7.3 Process lifecycle [V]
- Child is `util::process::Child` (wraps `smol::process::Child`, new session via `setsid` on unix / job object on Windows, `ZED/crates/util/src/process.rs:1-60`).
  `OwnedChild` kills on `Drop` (`transport.rs:14-20`; test `shared_runtime_child_guard_kills_an_abandoned_process` asserts SIGKILL, `runtime.rs:336-361`).
- Startup race: `race_startup` selects between "initialize completed" and "process exited"; if the process exits first or `initialize` fails, it waits up to
  `EXIT_DRAIN_TIMEOUT = 250 ms` for the process status then returns `LoadError::Exited{status, stderr tail}` (`runtime.rs:132-162`, `acp.rs:42, 84-100`).
  Descendants can hold stdout/stderr open after the direct child exits, hence the bounded drain (`acp.rs:85`).
- `watch_process` (`runtime.rs:176-190`) awaits exit and calls `emit_load_error_to_all_sessions` so every thread on that connection surfaces the crash.
- Connection loss: SDK `on_close` + transport-error path both funnel into one shared `disconnect_cleanup` future (`runtime.rs:94-124`) that runs `ClientDisconnectWork` on the
  foreground: clears pending state, `cancel_outstanding_elicitations` + `handle_connection_lost` on every live thread (`acp.rs:285-323`).
- **Restart is manual / event-driven, not supervised**: `AgentConnectionStore::restart_connection` removes the entry and reconnects (`agent_connection_store.rs:170-182`);
  registry version bumps fire `new_version_available` and drop the entry (`:247-263`); settings changes retain only still-configured agents (`:300-310`). There is no
  automatic crash-restart loop. Sessions are rebuilt by `session/load`/`resume` when the user reopens (`supports_load_session` etc.).
- Cooperative shutdown: `AcpConnection::shutdown` flips the `ClientRuntime` shutdown oneshot; SDK `on_close` then settles foreground owners **before** the dispatch task exits (`runtime.rs:79-92`).

### 7.4 Version negotiation in Zed [V]
`acp::connect` (`acp.rs:123-163`): if feature flag `AcpBetaFeatureFlag` is on, try `AcpV2Connection::stdio` first; on `UnsupportedVersion` (agent answered v1, or error `-32022` with
`requested: 2`, `supported` lacking 2; `v1_only_mismatch`, `:165-181`) **reconnect from scratch** with a fresh process using v1. `MINIMUM_SUPPORTED_VERSION = V1` (`v1.rs:379`).
Costs a second process spawn for v1-only agents; fleet-rs should cache the negotiated version per agent+version.

## 8. Multiple sessions per process

### 8.1 Spec [V]
- "Each session has its own context, conversation history, and state, so **one Agent can run several independent sessions**" (`ACP/docs/protocol/v1/session-setup.mdx:6`).
- Every session-scoped method carries `sessionId` (`session/prompt`, `session/cancel`, `session/update`, `fs/*`, `terminal/*`, `session/request_permission`). The HTTP transport RFD states
  "A single connection may host multiple sessions" and gives each its own SSE stream (`rfds/streamable-http-websocket-transport.mdx:127, 386`).
- `cwd` is per session, independent of the process cwd (`session-setup.mdx:296-303`); MCP servers are per session (`session/new.mcpServers`); one session may be active on multiple connections only if the agent
  allows (v2: `ACP/docs/protocol/v2/session-setup.mdx:54`). Concurrency across sessions is implicit (no ordering rules between sessions) **[I]**.

### 8.2 Zed [V]
One `AcpConnection` (= one child process) per `(agent, project)` in `AgentConnectionStore` (`agent_connection_store.rs:96-240`, entries keyed by `Agent`), holding
`sessions: Rc<RefCell<HashMap<SessionId, AcpSession>>>` (`v1.rs:78`). Each new thread calls `session/new` on the shared connection; releasing a thread calls `session/close` if
`sessionCapabilities.close` exists (`v1.rs:858-905`); pending/abandoned opens are reference-managed (`pending_sessions`, shared tasks) so a late `session/new` response for a dropped
caller is auto-closed (`v1.rs:1334-1372, 8569`).

### 8.3 Official adapters [V]
- `claude-agent-acp`: `this.sessions = {}` map keyed by session id (`NPM/claude/package/dist/acp-agent.js:1266`); `prompt()` looks up the session and throws `sessionNotFound` otherwise (`:2198-2203`).
  `createSession()` calls the Claude Agent SDK `query({prompt, options})` per session, with a code comment "`query()` spawns the CLI at once" (`:9416-9440`) => **N sessions = N `claude` CLI processes
  under one node adapter process**, and one Node event loop multiplexing all N streams. Subagents become child sessions inside the same adapter (README "Subagent sessions").
- `codex-acp`: spawns a single `codex app-server` child (`startCodexConnection`, `NPM/codex/package/dist/index.js:28097-28105`) and multiplexes ACP sessions as app-server threads
  (`thread/start`, `thread/resume`, `thread/fork` strings, a `sessions` Map at `:40721-40739`); has a supervisor that respawns the app-server on crash (`:44245-44290`, "[APP-SERVER RESTART]") [V].
  README: "starts the Codex App Server, translates ACP requests into Codex operations" [V]. `loadSession` is advertised by the adapter (code path `loadSession(request` present) [I: capability value not traced].
- Scaling consequences [I]: the adapter process is a **shared blast radius** (crash of the node process or of the app-server kills all of its sessions; Zed handles this by erroring every thread,
  `emit_load_error_to_all_sessions`), and per-session heavy children (Claude CLI) dominate memory. A single-threaded Node adapter will become a CPU/GC bottleneck well before thousands of sessions.

## 9. Pitfalls, gaps, and workarounds Zed hit (with citations)
1. **Ordering vs. response races.** Notifications can precede the corresponding response; Zed needs `ordered_response`, `PendingSessionUpdates` (bounded), `drain_foreground_queue` barriers after failed loads so replay
   from a failed `session/load` cannot leak into its replacement (`v1.rs:187-210, 1000-1010`, `acp/session_updates.rs`). `session/load` replay vs response boundary matters for subagents (`v1.rs:182-186`).
2. **SDK dispatch-loop deadlock** if a handler awaits a request (`SDK5/src/concepts/ordering.rs:48-70`); Zed's enqueue-only handlers avoid it.
3. **Cancellation errors from agents.** Gemini returned internal errors with `details: "This operation was aborted"`; Zed maps them to `Cancelled` when it just sent cancel (`v1.rs:1650-1706`, marked "Temporary workaround").
   Spec requires agents to return `stopReason: cancelled` (`prompt-turn.mdx:567-575`).
4. **Auth quirks.** Gemini's auth methods are overridden with a hand-built `terminal-auth` method "TODO: Remove this override once Google team releases their official auth methods" (`v1.rs:696-713`).
   Legacy terminal-auth is communicated via `_meta["terminal-auth"]` (`v1.rs:1271`) before the spec's first-class `type:"terminal"` (`authentication.mdx:55-100`).
   `ANTHROPIC_API_KEY=""` to stop inheriting keys (`custom.rs:236`).
5. **npm hazards.** Concurrent `npm install` in one dir half-extracts packages (global lock, `agent_server_store.rs:1396-1400`); `npm install` trusting its hidden lockfile leaves packages without `package.json` -> `ERR_MODULE_NOT_FOUND`
   (repair routine `:1487-1500`); users' `min-release-age` makes exact pins uninstallable (range workaround, `:1530-1562`; test uses real error string `ETARGET ... before 4/28/2026`, `v1.rs:7091`);
   Windows `npm.cmd` quoting bug with `<=` ranges (hyphen range chosen, issue zed#55921, `:1546-1549`).
6. **Process-tree cleanup.** Wrappers (npx/uvx) leave orphans if only the child is killed; both Zed (setsid / job objects) and the SDK (`process_group(0)` + SIGTERM->SIGKILL group) handle it explicitly (`SDK5/src/acp_agent.rs:296-310`).
   Descendants holding pipes open after exit require the 250 ms bounded drain (`acp.rs:85`).
7. **Startup failure diagnostics.** If the agent dies right after answering `initialize`, the in-band response is lost; Zed recovers it from the raw-line debug log (`acp.rs:183-221`).
8. **Protocol churn.** Zed keeps parallel v1/v2 implementations (`acp/v1.rs` 10.6k lines, `acp/v2.rs` 7.9k lines) and converts into an internal v2-shaped model (`acp_thread::content::from_v1` etc.). Unstable features
   (subagents, compaction, notices) are only advertised behind the `acp-beta` flag (`v1.rs:571, 7141`). Lesson: normalize to an internal model at the edge.
9. **Capability gating discipline.** Zed ignores a subagents update if it did not advertise the capability (`v1.rs:10261-10275`); the schema rule is "treat omitted capabilities as unsupported."

## 10. Recommendations for fleet-rs
1. **Depend on the official crate, not hand-rolled serde types.** Use `agent-client-protocol = "5"` with **default features off** (the default is already none), add only `unstable_*` features we actually
   consume. Reasons: (a) it is runtime-agnostic and every future is `Send`, verified by compile-time tests and `#[tokio::test]` suites, so it composes with `tokio::spawn` on a multi-thread runtime [V];
   (b) it owns the hard parts: request-id management, `$/cancel_request`, response ordering barriers, dropped-responder errors, session routing,
   v1/v2 negotiation, graceful shutdown semantics [V]; (c) the schema crate's routing enums are `#[serde(untagged)]` and documented as internal-only (`agent.rs:6405-6416`), so method-keyed dispatch must be hand-written anyway [V].
   Fallback if the SDK's unbounded queues or single dispatch loop become a measured bottleneck: keep `agent-client-protocol-schema` (serde-only with `default-features = false`) for types and
   write a small tokio JSON-RPC mux (method switch + id->oneshot map). That is ~500 lines [I]; defer until profiling says so.
2. **Isolate the SDK behind a `fleet-acp` adapter crate** and expose only fleet-rs-owned normalized types (as Zed does with `acp_v2`-shaped internal model). The SDK moved 1.0 -> 5.0 in ~4.5 months with an
   `=` pin on the schema; the adapter lets us bump without touching the core. Pin `agent-client-protocol = "=5.0.x"` in the lockfile and review each release's migration notes (`SDK5/CHANGELOG.md`).
3. **Own process spawning with tokio; do not use `AcpAgent`.** `AcpAgent` gives no cwd/rlimit/cgroup/sandbox/stdio-redirect hooks and pulls async-process/async-io (extra reactor thread) [V/I].
   Spawn with `tokio::process::Command` (`process_group(0)`/`setsid`, `kill_on_drop`, stderr captured to a ring buffer), wrap stdin/stdout with `tokio_util::compat` into `ByteStreams`, or build `Lines`
   from `FramedRead/FramedWrite` + `LinesCodec` (with a max line length). Replicate `AcpAgent`'s shutdown ladder (close stdin -> 1 s -> SIGTERM group -> 2 s -> SIGKILL group) and Zed's 250 ms drain after exit.
4. **Topology: sharded pools, not 1 process per session and not unlimited sessions per process.** Both official adapters multiplex sessions per process [V], and each Claude session is a separate `claude`
   child anyway, so per-session isolation of the *adapter* buys little memory but costs a Node runtime (~tens of MB, >= node 22 required). Suggested: `K` sessions per adapter process (start with 8-16, tune),
   adapters keyed by `(harness, version, env/credential-set, sandbox-profile)`; spread across processes to cap blast radius and Node event-loop contention; one writer task and bounded channels per connection. [I]
5. **Headless capability profile.** Advertise **no** `fs` and **no** `terminal` client capabilities (and no `auth.terminal`) from the daemon: agents then use their built-in tools in the session `cwd`
   inside the agent's sandbox, removing a whole class of cross-session routing bugs and matching ACP v2's removal of those methods [V rationale; I decision]. Handle `session/request_permission` with a
   policy engine (auto-allow rules per harness/session, queue for humans otherwise); always answer `cancelled` on `session/cancel` as the spec requires.
   Advertise `session.notices`/`compaction` only if we render them.
6. **Per-session cwd + MCP injection via `session/new`**, never process cwd (spec forbids relying on it, `session-setup.mdx:296`). Use stdio MCP servers (mandatory) and http where `mcpCapabilities.http`.
   For Claude-specific tuning use `_meta.claudeCode.options` pass-through (adapter-specific, treat as an extension point behind the harness trait) [V: NPM].
7. **Agent acquisition.** Do not shell out to `npx` at session time. Pre-provision adapters at daemon start/deploy: pin `@agentclientprotocol/claude-agent-acp@0.100.0` and
   `@agentclientprotocol/codex-acp@2.5.0` with a lockfile into a managed prefix, run `node <bin.js>` directly (Zed's approach), serialize installs with a per-dir lock, and fetch the registry JSON only as an
   optional catalog (`registry/v1/latest/registry.json`, 1 h cache). Require node >= 22 for Claude's adapter [V]. Support `binary` entries with sha256 verification for non-Node agents.
8. **Negotiate protocol version per (agent, version) and cache it.** Start with v1 (stable, universally supported); treat v2 as a second `HarnessConnection` implementation behind the same trait because its turn
   lifecycle differs fundamentally (`session/prompt` response = acceptance only; completion via `state_update`) [V]. Never rely on the v1 prompt response as the only idle signal in shared code.
9. **Robustness checklist drawn from Zed's bugs (s9):** enqueue-only handlers (never `block_task` inside a handler); stage `session/update` that arrives before `session/new` returns (bounded);
   drop/log updates for unknown session ids; bounded drain after process exit; treat EOF/crash as "all sessions on this connection lost" and surface a typed error to each; persist session ids so
   `session/load`/`resume` can recover (check `loadSession`/`sessionCapabilities.resume` first); cancel mapped to `cancelled` stop reason; defensive handling of echoed `user_message_chunk`.

## 11. Open questions / not verified
- Whether the Claude/Codex adapters accept concurrent `session/prompt` calls on different sessions without head-of-line blocking beyond the Node event loop: structure suggests yes (`this.sessions` + per-session `turnQueue`),
  not load-tested. **[I]**
- Practical per-adapter session ceiling and memory per `claude` child at scale: not measured. **[I]**
- Exact framing limits (max line size) in the SDK `Lines`/`ByteStreams` implementation: not checked. **[I]**
