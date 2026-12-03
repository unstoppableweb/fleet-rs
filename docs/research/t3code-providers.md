# T3 Code: provider abstraction, ACP, Codex app-server, server architecture

Source: `references/t3code` at commit `ac8dce0cc3abd8a337f2d806b5082a6834b9b81a` (read-only).
All paths are relative to that checkout. Tags: **[V]** verified in source/fixtures/network,
**[I]** inferred (reasoned from code, or from knowledge of a dependency not vendored here).

TL;DR: T3 is an event-sourced orchestrator (SQLite, WAL) with one normalized `ProviderAdapterV2`
interface. Codex = `codex app-server` JSON-RPC-lite over stdio. Claude = the TypeScript Claude
Agent SDK (which spawns `claude` in stream-json mode), not ACP. Everything else = ACP v1/v2 over
NDJSON stdio, discovered from the public ACP registry. Web/desktop/mobile talk to the server
over one Effect-RPC WebSocket (`/ws`) with snapshot-plus-cursor subscriptions.

---

## 1. provider-core: the normalized model

### 1.1 Layering [V]
- `docs/internals/providers.md:1-9`: "Orchestration records intent and state without knowing which provider runs a thread." Provider-specific behaviour lives only at the adapter boundary.
- Two-level identity: **driver kind** (integration, e.g. `codex`) vs **instance** (one account / config). "Route work by instance" (`docs/internals/providers.md:6-9`). `ProviderInstance` bundles `{instanceId, driverKind, orchestrationAdapter, textGeneration, auth, snapshot...}` (`packages/provider-core/src/server/driver.ts:25-72`). `ProviderAdapterDriver<Config>` is `{driverKind, configSchema, defaultConfig, create}` (`adapterDriver.ts:24-37`).
- Built-in drivers list: Codex, Claude, Cursor, Grok, Fx, OpenCode, Antigravity, Pi, Muse, and the generic `AcpRegistryDriver` (`apps/server/src/provider/builtInDrivers.ts:35-46`).
- Rule: "ACP agents start as registry entries ... Never add agent-id checks to the generic registry adapter"; "Orchestration and clients read capabilities, never the driver kind" (`docs/internals/adding-a-provider.md:6-17`).

### 1.2 The adapter interface [V]
`packages/provider-core/src/server/ProviderAdapter.ts:664-680`:

```ts
class ProviderAdapterV2 extends Context.Service<ProviderAdapterV2, {
  instanceId; driver;
  getCapabilities(): Effect<OrchestrationV2ProviderCapabilities>;
  planSelectionTransition(input): Effect<ProviderSelectionTransitionPlan>;
  openSession(input: ProviderAdapterV2OpenSessionInput):
      Effect<ProviderAdapterV2SessionRuntime, ProviderAdapterV2Error, Scope>;   // scoped = process lifetime
}>
```

Open input (`ProviderAdapter.ts:427-435`): `{threadId, providerSessionId, modelSelection,
runtimePolicy, resumeFromSession?, initialNativeThreadId?}`. Runtime policy (`:48-59`):
`{runtimeMode, interactionMode, cwd, approvalPolicy?, sandboxPolicy?, maxRuntimeMode?}`.

The live session object (`ProviderAdapterV2SessionRuntime`, `:574-662`):

| Member | Meaning |
|---|---|
| `events: Stream<ProviderAdapterV2Event>` | single-consumer normalized event stream (`subscribeEvents?` for broadcast) |
| `ensureThread(input)` | create native thread (Codex `thread/start`, ACP `session/new`) |
| `resumeThread({providerThread,...})` | re-attach a persisted native thread/session |
| `startTurn(ProviderAdapterV2TurnInput)` | fire-and-forget; progress arrives on `events` |
| `steerTurn`, `interruptTurn` | active-run steering / stop |
| `respondToRuntimeRequest({requestId, decision?, feedback?, answers?})` | approvals + questions |
| `readThreadSnapshot`, `rollbackThread`, `forkThread`, `compactThread?`, `injectHistory?`, `unloadThread?` | thread ops (gated by capabilities) |
| `hasPendingBackgroundWork?`, `backgroundTasksEndWithProcess?`, `stopTask?`, `stopSubagent?` | background work / subagent control |
| `mcpApps?`, `uploadFeedback?`, `getModelContextWindow?` | optional extras |

Turn input (`:447-462`): `{appThread, threadId, runId, runOrdinal, attemptId, rootNodeId,
providerThread, message{messageId,text,attachments,...}, modelSelection, runtimePolicy,
appContext?}`. Interrupt input: `{providerThread, providerTurnId, requestRuntimeRestart?}` (`:472`).

### 1.3 Normalized event union [V]
`ProviderAdapterV2Event` (`ProviderAdapter.ts:83-181`) is a tagged union, all carrying `driver`:
`app_thread.created`, `provider_session.updated`, `provider_thread.updated`,
`provider_turn.updated`, `node.updated`, `subagent.updated`, `message.updated`,
`turn_item.updated`, `background_work.updated`, `command_output.delta` (unpersisted),
`runtime_request.updated`, `plan.updated`, and `turn.terminal`.
`turn.terminal` has two shapes: `status: completed|interrupted|cancelled` with `failure: null`,
or `status: "failed"` with `failure: OrchestrationV2ProviderFailure` + optional `retry`; both carry
`threadDisposition: "reusable"|"broken"` (`:154-179`).

Design note [V]: adapters emit full-entity upserts (`*.updated`), not deltas. The one exception is
`command_output.delta`, which is deliberately kept off the event store
(`ProviderAdapter.ts:135`, `docs/internals/performance-regressions.md:48-55`).

### 1.4 Entity shapes (`packages/contracts/src/orchestrationV2.ts`) [V]
- `ProviderSession` (`:944`): `{id, driver, providerInstanceId, status: starting|ready|running|waiting|stopped|error, cwd, model, capabilities, lastError}`.
- `ProviderThread` (`:1072`): native conversation handle `{id, providerSessionId, appThreadId, nativeThreadRef, status: not_loaded|idle|active|archived|closed|error, forkedFrom, pendingBackgroundTasks[], contextUsage, goal}`.
- `ProviderTurn` (`:1166`): `{id, providerThreadId, nodeId, runAttemptId, nativeTurnRef, ordinal, status: pending|running|completed|interrupted|failed|cancelled, tokenUsage?}`.
- `ExecutionNode` (`:758`): tree (`parentNodeId/rootNodeId`), `kind` = `root_turn|assistant_message|reasoning|plan|todo_list|tool_call|approval_request|user_input_request|subagent|hook|system`.
- `RuntimeRequest` (`:1203`): `{kind: command|file-read|file-change|mcp-elicitation|permission|dynamic_tool_call|user_input|auth_refresh, status: pending|resolved|expired|cancelled, responseCapability: {live,providerSessionId}|{message}|{not_resumable,reason}}`.
- `TurnItem` union (`:1593`, UI rows): `user_message, assistant_message{streaming}, reasoning, proposed_plan, todo_list, user_input_request, file_change, command_execution{input,output,exitCode}, file_search, web_search, approval_request{options[]}, checkpoint, error{failure,retry}, compaction, handoff, ...`.
- `ProviderFailure` (`:1461`): `{class: usage_limit|provider_error|transport_error|permission_error|validation_error|unknown, message, code, retryable, resetAt?}`.
- Identity: `NativeRefStrength = strong|weak|none` (`:142`); weak providers get deterministic app-allocated ids (`IdAllocator.ts`). "App ids are primary. Provider ids are refs" (`docs/orchestration-v2/README.md`).

### 1.5 Policy enums [V] (`packages/contracts/src/providerPolicy.ts`)
- `RuntimeMode`: `approval-required | auto-accept-edits | auto | full-access` (`:25-30`; default `full-access`).
- `ProviderInteractionMode`: `default | plan` (`:45`).
- `ProviderRequestKind`: `command|file-read|file-change|mcp-elicitation|permission` (`:52`).
- `ProviderApprovalDecision`: `accept | acceptForSession | acceptAlways | decline | cancel` (`:58`).
- Adapters map these to native: Codex -> `approvalPolicy`/`sandboxPolicy`/`approvalsReviewer` (`CodexAdapterV2.ts:699-738`); Claude -> SDK `permissionMode` (`ClaudeAdapterV2.ts:2512-2560`); ACP -> client-side disposition `allow|ask|deny` computed from policy (`provider-acp/.../clientPolicy.ts:80-160`). "Offer only modes the provider enforces natively" (`adding-a-provider.md:25-30`).

### 1.6 Capability flags [V]
`OrchestrationV2ProviderCapabilities` (`orchestrationV2.ts:260-396`): 11 groups of booleans, published per adapter as a constant
(`ClaudeProviderCapabilitiesV2` `ClaudeAdapterV2.ts:377-470`; `AcpProviderCapabilitiesV2` `provider-acp/.../adapter.ts:555-640`; Codex `CodexAdapterV2.ts:239`).
- `sessions`: multipleProviderThreadsPerSession, modelSwitchInSession, providerSwitchingViaHandoff, runtimeModeSwitchInSession, pendingRequestsSurviveRestart
- `threads`: canCreateEmptyThread, canReadThreadSnapshot, canRollbackThread, canForkThread, canForkFromTurn, canForkFromSubagentThread, exposesNativeThreadId
- `turns`: exposesNativeTurnId, emitsTurnStarted/Completed, supportsInterrupt, supportsActiveSteering, supportsSteeringByInterruptRestart, supportsQueuedMessages, `terminalStatusQuality: strong|weak|none`
- `streaming`: assistantText, reasoning, toolOutput, planText, emitsMessageCompleted
- `tools`: exposesToolItemIds, emitsToolStarted/Completed/Output, supportsMcpTools, supportsDynamicToolCallbacks
- `approvals`: command / fileRead / fileChange / applyPatch support, approvalsHaveNativeRequestIds, approvalCallbacksAreLiveOnly, approvalsCanOriginateFromSubagents
- `planning`, `subagents` (lifecycle, wait, close, fork), `context` (system/developer/synthetic-user context, handoff summaries, `maxRecommendedHandoffChars`), `checkpointing` (appCanCheckpointFilesystem, providerCanRollbackConversation, providerRollbackReturnsSnapshot), `identity` (native thread/turn/item/request id strength)
- `runtimePolicy.enforcement: native | client-boundary` (who enforces permissions).

Consequences [V]: a flag left on that fails at runtime "is a bug"; no native fork -> portable context handoff (`adding-a-provider.md:19-24`);
rollback is refused before touching files if the provider cannot roll back (`docs/internals/overview.md`). Examples: Claude `supportsActiveSteering:true, enforcement:"native"`;
generic ACP `supportsActiveSteering:false, supportsSteeringByInterruptRestart:true, canForkThread:false, approvalsHaveNativeRequestIds:false`; Codex `supportsMultipleProviderThreadsPerSession:true`.

### 1.7 Lifecycle as driven by T3 [V]
`ProviderSessionManagerV2` (`apps/server/src/orchestration-v2/ProviderSessionManager.ts:154-211`) owns live runtimes keyed by `providerSessionId`:
`open, get, isLive, close, closeInstance, release(reason), detach, releaseUnlessBusy, otherWorkingThreads`. `open` is serialized per session
(`:2118`), refuses a missing cwd, and rejects attaching a second app thread when `supportsMultipleProviderThreadsPerSession` is false (`:2141-2149`).
Idle release 30 min, pinned-idle cap 4 h (`:57-58`), interrupt timeout 15 s (`:61`). Flow: open -> ensure/resumeThread -> startTurn -> events ->
`turn.terminal` -> idle timer -> release. Approvals: `runtime_request.updated` event, answered by the `runtime-request.respond` command.

---

## 2. ACP: effect-acp, provider-acp, provider-acp-registry

### 2.1 Wire / framing [V]
- **NDJSON JSON-RPC 2.0 over child stdio**: `RpcSerialization.ndJsonRpc()` plus a strict wrapper so a malformed line terminates the session instead of being skipped (`packages/effect-acp/src/protocol.ts:163-187`). Outgoing frames get `\n` appended. No Content-Length framing.
- Client ids for typed requests start at `2**30` to avoid SDKs that decode ids as int32 and to stay clear of extension ids (`RPC_REQUEST_ID_START`, `protocol.ts:215`, used at `client.ts:1064`).
- Schemas are generated from upstream release assets `agent-client-protocol/releases/download/<tag>/...` with pinned tags `schema-v2.0.0-alpha.3` and `schema-v1.21.0` (`effect-acp/scripts/generate.ts:15-16,95`). `PROTOCOL_VERSION = 2` (`_generated/meta.gen.ts:40`).
- Method tables (`_generated/meta.gen.ts:1-37`, `src/rpc.ts:10-30`):
  - agent methods: `initialize, auth/login, auth/logout, providers/list|set|disable, session/new, session/set_config_option, session/prompt, session/cancel, session/list, session/delete, session/fork, session/resume, session/close, mcp/message, nes/*, document/*`; v1-only: `authenticate, logout, session/load, session/set_model, session/set_mode` (`rpc.ts:10-16`).
  - client methods: `session/request_permission, session/update, mcp/connect|message|disconnect, elicitation/create|complete`; v1 adds `fs/read_text_file, fs/write_text_file, terminal/create|output|release|wait_for_exit|kill, session/elicitation` (`rpc.ts:18-30`).

### 2.2 Dual v1/v2 negotiation [V]
T3 sends **one** initialize payload that is valid for both generations: v2 fields (`protocolVersion:2,
info, capabilities`) merged with v1 fields (`clientCapabilities`, `clientInfo`)
(`effect-acp/src/client.ts:~684-720`, `toNegotiatingInitializeRequest`; runtime payload at
`provider-acp/.../AcpSessionRuntime.ts:2050-2056`). The response is classified by shape, not by the
`protocolVersion` number, because "ACP v1 protocolVersion values were not generation identifiers
in every shipped agent. Antigravity ... reports version 2 with the v1 response shape"
(`client.ts:1082-1086`). After that, `createSession/loadSession/authenticate/logout` dispatch to v1
or v2 method names (`client.ts:1100-1120`); v2 `session/resume` backs the compat name `loadSession`
(`client.ts:~108-112`). Docs: T3 "prefers the current ACP v2 preview ... also negotiates ACP v1"
(`docs/user/providers-acp.md:9-12`).

### 2.3 Client capabilities advertised [V]
`AcpSessionRuntime.ts:1776-1790`:
```ts
{ fs: { readTextFile: false, writeTextFile: false, ...flavor },
  terminal: false | true,
  session: { notices: {} },                  // v1 agents only send notices to clients that opt in
  elicitation: { form: {}, url?: {} },       // set in adapter.ts:2153-2161
  auth?, _meta? }
```
- Default generic ACP agents get **fs=false, terminal=false**: the agent does its own file and shell work; T3 just watches `tool_call` updates. Only exceptions: Devin gets client terminals with `shellCommands:true` (`provider-acp-registry/.../adapter.ts:297-305`); Antigravity gets a read-only `fs/read_text_file` confined to allowed roots (`apps/server/.../AntigravityAdapterV2.ts:252-260`).
- When terminals are enabled, T3 implements `terminal/*` with limits: 16 live, 64 unreleased, 32 retained, 16 MiB retained output, 4 MiB default / 8 MiB max per-terminal byte limit, tail-truncation at UTF-8 boundaries (`provider-acp/.../clientTerminals.ts:13-19,60-80`).
- `clientInfo: { name: "t3-code", version: "0.0.0" }` (`adapter.ts:2161`).
- MCP: T3 can inject its own MCP server via `session/new.mcpServers`, preferring `acp` transport (MCP-over-ACP bridge, 16 conns, 8 MiB msgs, `mcpOverAcpBridge.ts:8-9`), then `http`, else stdio (`AcpSessionRuntime.ts:2100-2112` `sessionMcpServers`).

### 2.4 Session setup / resume / prompt / cancel [V]
`AcpSessionRuntime.ts:2175-2230` (`setupSession`):
- new: `session/new {cwd, mcpServers, additionalDirectories?, _meta?}` -> `{sessionId, configOptions|modes|models}`
- resume: if `agentCapabilities.loadSession===true` -> `session/load {sessionId, cwd, mcpServers}`, else if `sessionCapabilities.resume` -> `session/resume`, else error `-32601`. `session/load` replays history as `session/update`s; T3 has **no end-of-replay signal**, so it gates on an idle gap (`runLoadSessionWithReplayIdle`, `:1930-2000`, `waitForSessionLoadReplayIdle` in `runtimeModel.ts:~1290`, 25 ms poll) and returns a synthetic load response.
- auth: `authenticateEagerly` / on `AUTH_REQUIRED`, then retry setup (`:2232-2255`).
- config writes: `session/set_config_option`; v1 modes use `session/set_mode` (v2 removed it) (`:~2650-2690`). T3 waits for an option to be *advertised* before writing it (`adding-a-provider.md` "Settings applied before the provider advertises them").
- prompt: `session/prompt {sessionId, prompt:[ContentBlock...]}` forked as a fiber; response `{stopReason, usage?, error?}`; serialized by a semaphore (`:2575-2625`). v2 reports failure as `stopReason:"error"` rather than an RPC error (`adapter.ts:7916`).
- cancel: `session/cancel` notification. Two modes: default "interrupt" (interrupt the prompt fiber, write cancel, report `stopReason:"cancelled"`) and `cancelBehavior:"wait-for-prompt"` (send cancel, await the agent's real response; if interrupted before it confirms, kill the process) (`:2336-2362,2596-2625`).
- Process teardown: `child.kill({forceKillAfter:"1 second"})` (`:2326`); optional Linux cgroup lease or systemd scope for descendant reaping (`:1380-1440`, section 5).

### 2.5 session/update -> normalized events [V]
`parseSessionUpdateEvent` (`provider-acp/.../runtimeModel.ts:1351-1600`), projected in `adapter.ts`:
- `agent_message_chunk{messageId?,content}` -> `ContentDelta` -> streaming `assistant_message` item (`adapter.ts:5102`); `agent_thought_chunk` -> `reasoning` (`:5121`); `user_message_chunk` only on replay (`:5184`).
- `tool_call` / `tool_call_update` -> `ToolCallUpdated` -> `tool_call` node plus `command_execution`/`file_change`/... item; status pending|in_progress|completed|failed (`adapter.ts:1090-1105`).
- `plan{entries[]}`, v2 `plan_update{planId,type:items|markdown|file}`, `plan_removed` -> `plan.updated`/`todo_list`.
- `current_mode_update`, `config_option_update`, `available_commands_update`, `usage_update{used,size,cost}`, `session_info_update{title}`, `notice{severity,title}` (post-schema, decoded ad hoc `client.ts:35-44`), v2 `compaction_update`.
- Unknown update types and content blocks are kept as `_t3_unknown{originalType,raw}` instead of failing (`client.ts:394-420`). Tool raw payloads are size-bounded.
- The turn terminal is the `session/prompt` response `stopReason`, not a notification.

### 2.6 Permission requests [V]
`session/request_permission` (client handler at `adapter.ts:6169-6310`):
1. Apply policy -> `allow | ask | deny` from runtime mode + sandbox (`clientPolicy.ts`, symlink-aware path containment via `realpath`; reads never ask).
2. `allow` -> pick the `allow_once` option (prefers once over `allow_always`, `adapter.ts:1140-1150`); `deny` -> `reject_once`; else create a `RuntimeRequest` + `approval_request` item and await a `Deferred<ProviderApprovalDecision>`.
3. Reply `{outcome:{outcome:"selected", optionId}}` or `{outcome:{outcome:"cancelled"}}` (decision->kind map: `acceptForSession`->`allow_always`, `accept`->`allow_once`, else `reject_once`, `adapter.ts:1127-1138`). If no matching option exists, `cancelled`.
4. Agent-specific "question via permission" flavors can turn the request into a user-input question (`flavor.extractPermissionQuestion`, `:6177`).
Native response acknowledgements are tracked so a turn is not finalized while a reply is still
being written (`registerNativeResponseAcknowledgement`, `:6240-6290`).

### 2.7 The registry [V - fetched live 2026-11-02]
- **URL** `https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json` (`provider-acp-registry/.../AcpRegistrySupport.ts:50`); icons `.../registry/v1/latest/<id>.svg` (`contracts/src/acpRegistry.ts:22`). Limits: 1 MiB body, 512 agents, 30 s timeout, search cache 5 min, `prepare` always refetches (`:52,62`).
- **Live document** (64 KB): `{"version":"1.0.0","agents":[44],"extensions":[]}`. Distribution mix: 20 binary-only, 20 npx-only, 2 uvx, 2 binary+npx. 37 binary targets lack `sha256`. Includes `claude-acp` (`npx @agentclientprotocol/claude-agent-acp@0.100.0`), `codex-acp` (`npx @agentclientprotocol/codex-acp@2.5.0`), `gemini`, `github-copilot-cli`, `goose`, `kiro`, `cursor`, `opencode`, `grok-build`, `junie`, `cline`.
- **Agent schema** (`AcpRegistrySupport.ts:133-176`, matches live data):
  ```json
  { "id":"amp-acp","name":"Amp","version":"0.12.0","description":"...","repository":"...","website":"...","authors":["..."],"license":"Apache-2.0","license_url":"...","icon":"https://cdn.agentclientprotocol.com/registry/v1/latest/amp-acp.svg",
    "distribution":{
      "binary":{"darwin-aarch64":{"archive":"https://github.com/.../amp-acp-darwin-aarch64.tar.gz","cmd":"./amp-acp","sha256":"<64 hex>","args":[],"env":{}}, "linux-x86_64":{}, "windows-x86_64":{}},
      "npx":{"package":"@agentclientprotocol/claude-agent-acp@0.100.0","args":[],"env":{}},
      "uvx":{"package":"fast-agent-acp==0.10.1","args":[],"env":{}} } }
  ```
- **Validation** [V] (`:75-130,178-188`): id `^[a-z0-9][a-z0-9._-]*$`; version regex excludes `.`/`..` (becomes a dir name); npx/uvx must be exact-version; https URLs without credentials; args <=64; each agent decoded independently (`decodeUnknownOption`), bad ones dropped.
- **Selection/install**: target key `{darwin|linux|windows}-{aarch64|x86_64}` (Windows ARM falls back to x86_64, `:239-262`); `auto` = binary -> npx -> uvx (`:422-455`). Binary: download (1 GiB cap, 20 min), verify sha256 (`:1519`), extract to `<T3 home>/tools/<id>/<version>/`. npx/uvx: install into T3-owned npm prefix / uv tool dir at the exact version, write an install receipt (`:166-176`), resolve the `bin` from the manifest; the agent is exec'd from there, not via `npx -y` at spawn. Local custom commands (`dsh --profile acp`) are first-class (`docs/user/providers-acp.md`).
- **Auth**: `initialize.authMethods` of type `agent | env_var | terminal` (`contracts/acpRegistry.ts`); URL auth via `elicitation/create` (user must click), terminal auth in a PTY (`AcpRegistryRuntimeCoordinator.ts`, `auth.ts`). Probes avoid `session/new` to avoid triggering MCP/hooks (`docs/internals/providers.md`).
- Claude is also reachable as an ACP agent (`claudeAcp.ts`; `CLAUDE_AGENT_ACP_EXPERIMENTAL_V2=0` forces v1, `docs/user/providers-acp.md:14-16`), but the first-class Claude provider is the Agent SDK (3.8).

---

## 3. Codex app-server and Claude

### 3.1 Launch + framing [V]
- Command: `<binaryPath || "codex"> app-server [user launch args]` (`apps/server/src/provider/codexLaunchArgs.ts:12-15`; spawn at `CodexAdapterV2.ts:1523-1560`). Env: `CODEX_HOME` if configured (expanded; a literal `~` is rejected by Codex, `CodexProvider.ts:476`). Wrapped in `AgentScope.wrap({name:"codex", shared:true})` (`CodexAdapterV2.ts:1409-1432`).
- **JSON-RPC "lite": the `jsonrpc:"2.0"` field is omitted both ways.** Requests `{id, method, params}`, notifications `{method, params}`, responses `{id, result}` | `{id, error:{code,message,data?}}` (`effect-codex-app-server/src/protocol.ts:110,148-160,~310-345`); fixtures confirm (`apps/server/src/orchestration-v2/testkit/fixtures/tool_call_restricted_granular/codex_transcript.ndjson` lines 2-9).
- Framing: newline-delimited JSON on stdin/stdout, CRLF tolerated, 128 MiB max line (`protocol.ts:21,~420-445`). stderr is captured as an 8 KiB tail for diagnostics (`_internal/stdio.ts`).
- Server-initiated requests (approvals) carry an `id` from the server's own counter (fixture shows `id:0`) and are answered with `{id, result}`; handlers run in a `FiberMap` keyed by request id and are cancelled when `serverRequest/resolved` arrives (`protocol.ts:360-366`) because Codex can settle a request itself (turn ended).
- Schemas are code-generated from `openai/codex` `codex-rs/app-server-protocol` at pinned ref `687a119f0fcaace47e1f1abcc77cec6c813fd6da` (`scripts/generate.ts:15-17`), 57k lines in `_generated/schema.gen.ts`. Notifications that fail decode are dropped with one warning per distinct failure (`client.ts:~126-145`) -> tolerate schema drift.

### 3.2 Method inventory [V] (`_generated/meta.gen.ts`)
Client requests the adapter uses: `initialize, thread/start, thread/resume, thread/fork, thread/unsubscribe, thread/read, thread/revert, thread/compact/start, thread/inject_items, thread/unarchive, thread/goal/set, turn/start, turn/steer, turn/interrupt, review/start, model/list, account/*, mcpServer/tool/call` (100+ total incl. `fs/*`, `command/exec*`, `plugin/*`, `skills/*`: `meta.gen.ts:3-110`). Client notification: `initialized`.
Server requests (client must answer, `:114-125`): `item/commandExecution/requestApproval, item/fileChange/requestApproval, item/permissions/requestApproval, item/tool/requestUserInput, item/tool/call, mcpServer/elicitation/request, account/chatgptAuthTokens/refresh, attestation/generate`, legacy `applyPatchApproval, execCommandApproval`.

### 3.3 Handshake [V]
```jsonc
// -> (CodexAdapterV2.ts:233-237, 1745-1750; fixture line 2)
{"id":1,"method":"initialize","params":{
  "capabilities":{"experimentalApi":true,"optOutNotificationMethods":["turn/diff/updated"],
                  "extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}}},
  "clientInfo":{"name":"T3 Code","title":"T3 Code","version":"0.0.44"}}}
// <-
{"id":1,"result":{"userAgent":"t3code_desktop/0.156.1 (...)","codexHome":"/home/u/.codex","platformFamily":"unix","platformOs":"linux"}}
// ->
{"method":"initialized"}
```
A second `initialize` on a shared process fails with `-32600 "Already initialized"`; T3 serializes with a semaphore and
treats that error as success (`CodexAdapterV2.ts:1737-1755`). The `userAgent` version is checked against a compatibility
advisory that can mark a Codex build "broken" (`:1758-1770`). T3 opts out of `turn/diff/updated` because it derives diffs
from its own git checkpoints (`docs/internals/providers.md` "Provider diagnostics").

### 3.4 Thread + turn [V]
```jsonc
// thread/start (fixture; CodexAdapterV2.ts:1342-1385, 7019)
{"id":2,"method":"thread/start","params":{
  "cwd":"/work/repo","model":"gpt-5.6-terra",
  "config":{"tools.update_plan.enabled":true,"mcp_optional_startup_grace_ms":10000,
            "mcp_servers.t3-code":{"url":"http://127.0.0.1:.../mcp","http_headers":{"Authorization":"Bearer ..."},"tool_timeout_sec":...},
            "shell_environment_policy.set.<AGENT_THREAD_ENV>":"<threadId>"}}}
// -> notification  thread/started {thread:{id,sessionId,cwd,model,status,...}}  (and result {thread:{...}})

// turn/start (CodexAdapterV2.ts:740-815; fixture)
{"id":3,"method":"turn/start","params":{
  "threadId":"01a0d604-...","cwd":"/work/repo","model":"gpt-5.6-terra","summary":"detailed",
  "input":[{"type":"text","text":"..."}],                       // also image/localImage/skill/mention/audio
  "approvalPolicy":"on-request",                                // or "untrusted"|"never"|{"granular":{sandbox_approval,rules,mcp_elicitations,request_permissions,skill_approval}}
  "approvalsReviewer":"user",                                   // "auto_review" for T3 "auto" mode
  "sandboxPolicy":{"type":"workspaceWrite"},                    // readOnly{networkAccess}|workspaceWrite|dangerFullAccess|externalSandbox
  "effort":"high",
  "collaborationMode":{"mode":"default","settings":{"model":"...","reasoning_effort":"high"}}, // mode "plan" for plan mode
  "additionalContext":{"key":{"kind":"untrusted"|"developer","value":"..."}}}}
// <- {"id":3,"result":{"turn":{"id":"01a0d604-...","status":"inProgress","startedAt":..., "items":[]}}}
```
T3 runtime mode -> Codex defaults (`CodexAdapterV2.ts:699-738`): `approval-required` = `untrusted` + `readOnly`;
`auto-accept-edits` = `on-request` + `workspaceWrite`; `auto` = `on-request` + `workspaceWrite` + `approvalsReviewer:"auto_review"`;
`full-access` = `never` + `dangerFullAccess`. Policy is sent **per turn** (Codex applies it "to this turn and subsequent turns").
`turn/start` can be followed by `turn/started` notification already having raced; T3 handles both orders (`:6734-6760`).
Mid-turn input: `turn/steer {threadId, expectedTurnId, input[]}` -> `{turnId}` (fails if `expectedTurnId` is stale; `V2TurnSteerParams`, `:7222`).

### 3.5 Notifications -> items [V] (recorded fixtures)
- Lifecycle: `thread/started`, `thread/status/changed{status:{type:"active"}}`, `turn/started{threadId,turn:{id,status:"inProgress"}}`, `turn/completed{threadId,turn:{id,status:completed|interrupted|failed,error,durationMs}}`. **`turn/completed` is the only authoritative terminal**; status->idle can precede it (`docs/orchestration-v2/README.md`).
- Items: `item/started{item,threadId,turnId,startedAtMs}` / `item/completed{...,completedAtMs}`; `item.type` in `userMessage, agentMessage{text,phase:commentary|final_answer}, plan, reasoning{summary[],content[]}, commandExecution{command,cwd,status,commandActions[],aggregatedOutput,exitCode,source}, fileChange{changes[],status}, mcpToolCall, dynamicToolCall, collabAgentToolCall, subAgentActivity, webSearch, imageView, imageGeneration, contextCompaction, ...` (`schema.gen.ts:34500-34630`); command/patch status `inProgress|completed|failed|declined`.
- Deltas: `item/agentMessage/delta{delta,itemId}`, `item/reasoning/summaryTextDelta|summaryPartAdded|textDelta`, `item/plan/delta`, `item/commandExecution/outputDelta`, `item/fileChange/outputDelta|patchUpdated`, `item/mcpToolCall/progress`.
- Misc: `thread/tokenUsage/updated{tokenUsage:{total,last,modelContextWindow}}`, `turn/plan/updated`, `account/rateLimits/updated`, `serverRequest/resolved{requestId}`, `configWarning`, `mcpServer/startupStatus/updated`, `model/rerouted`, `thread/compacted`.

### 3.6 Approvals [V]
```jsonc
// server -> client request (fixture tool_call_read_only_on_request)
{"id":0,"method":"item/commandExecution/requestApproval","params":{
  "kind":"command","threadId":"...","turnId":"...","itemId":"exec-02c3...","startedAtMs":...,
  "reason":"May I create ...?","command":"/bin/bash -lc \"printf ...\"","cwd":"/work","commandActions":[...],
  "proposedExecpolicyAmendment":["/bin/bash","-lc","..."]}}
// client -> server
{"id":0,"result":{"decision":"accept"}}
```
- Command decisions: `"accept" | "acceptForSession" | {"acceptWithExecpolicyAmendment":{"execpolicy_amendment":[...]}} | {"applyNetworkPolicyAmendment":{...}} | "decline" | "cancel"`; `cancel` also interrupts the turn (`schema.gen.ts:29358-29395`).
- File change: `item/fileChange/requestApproval {threadId,turnId,itemId,reason?,grantRoot?}` -> `{decision: accept|acceptForSession|decline|cancel}` (`:1870-1884`, fixture `tool_call_restricted_granular`).
- `item/permissions/requestApproval` (profile expansions), legacy `execCommandApproval`/`applyPatchApproval` use `ReviewDecision` (`approved`, `approved_execpolicy_amendment`...).
- Questions: `item/tool/requestUserInput`, and async "questions" that arrive as *notifications* and are answered with a **new user message**, not an RPC response (`docs/internals/providers.md` "Protocol traps"). T3 models that as `responseCapability:{type:"message"}`.
- Adapter keeps `pendingRuntimeRequests` map -> `Deferred<ProviderApprovalDecision>`; `acceptForSession` short-circuits later prompts via `sessionAllowance` (`CodexAdapterV2.ts:5251-5330`). Pending approvals do **not** survive a server restart (`pendingRequestsSurviveRestart:false`).

### 3.7 Interrupt, resume, fork, rollback [V]
- Interrupt: `{"id":4,"method":"turn/interrupt","params":{"threadId","turnId"}}` -> `{}`; the stop completes later via `turn/completed` with `status:"interrupted"` (fixture `turn_interrupt_mid_tool`; `CodexAdapterV2.ts:4602,7425`).
- Resume (after process restart): `thread/resume {threadId, excludeTurns:true, cwd, model, config:{...}}` (fixture `provider_thread_resume`; `:7051-7062`). If Codex answers "session ... is archived", T3 calls `thread/unarchive` and retries (`:7066-7080`).
- Release without killing process: `thread/unsubscribe {threadId}` (`:7247`); one `codex app-server` hosts many threads (subagent threads are real Codex threads), hence `supportsMultipleProviderThreadsPerSession:true`.
- Fork `thread/fork`, rollback `thread/revert` (needs thread loaded in this process; resume first, `:7835-7850`), `thread/read {includeTurns:true}` for snapshots.
- Goals: Codex auto-starts a follow-up turn after a `/goal` turn, so one T3 run can own several native turns (`docs/internals/providers.md` "Native /goal").

### 3.8 Claude Code: Agent SDK (spawns `claude` stream-json), not ACP [V + I]
- **[V]** Dependency `@anthropic-ai/claude-agent-sdk ^0.3.276` (`apps/server/package.json:36`; pinned `pnpm-workspace.yaml:174`). Adapter: `apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.ts` (11.7k lines). The long-lived interactive session never builds the `claude` argv itself: the SDK does (SDK source is not vendored; `grep -r stream-json` only hits an unrelated npm parser and the one-shot path below).
- **[V]** Entry: `query({prompt: AsyncIterable<SDKUserMessage>, options})` (`ClaudeAdapterV2.ts:1054-1057`) in streaming-input mode: a `Queue<SDKUserMessage>` -> `Stream.toAsyncIterable` is the prompt (`:972-979`). User frame shape from the recorded transcript: `{"type":"user","message":{"role":"user","content":"..."},"parent_tool_use_id":null}` (`testkit/fixtures/tool_call_read_only/claude_transcript.ndjson` line 3).
- **[V]** Options T3 sets (`:1520-1610`): `model`, `tools`, `permissionMode` (`default|acceptEdits|auto|plan|dontAsk|bypassPermissions`, mapping at `:2512-2560`), `includePartialMessages:true`, `sessionId` (new) **or** `resume` (existing native thread) (`:1519-1521`), `resumeSessionAt`, `allowedTools/disallowedTools`, `canUseTool` callback, `allowDangerouslySkipPermissions` when bypass, `thinking:{type:"adaptive",display:"summarized"}`, `settings`, `pathToClaudeCodeExecutable` (user binary path), `env` (incl. `CLAUDE_CONFIG_DIR` for multi-account, `docs/user/providers-claude.md`), `mcpServers` (registered after start via `queryRuntime.setMcpServers`, with a timeout, `:1063-1090`), `systemPrompt:{type:"preset",preset:"claude_code",append}`, `settingSources:["user","project","local"]` (`:4591`), `extraArgs` for pass-through CLI flags (user "launch arguments"). Fork: SDK `forkSession` helper (`:37,1279`).
- **[V]** Process control: T3 overrides `spawnClaudeCodeProcess` to put the CLI in its own process group (or systemd scope) and track exit (`:1015-1060`).
- **[V]** Permissions: SDK `canUseTool(toolName, input, {suggestions,toolUseID,signal})` returns `{behavior:"allow", updatedInput, updatedPermissions?:[{type:"addRules",rules:[{toolName}],behavior:"allow",destination:"session"}]}` or `{behavior:"deny", message, interrupt?:true}` (`permissionResultFromDecision`, `:3440-3480`). The callback is only installed when policy needs asking (`installPermissionCallback`, `:2680-2710`). Callbacks are live-only (`approvalCallbacksAreLiveOnly:true`).
- **[V]** Inbound `SDKMessage` types handled: `system` (`init`, `hook_started/response`, `status`, `compact_boundary`, `task_started`, `task_progress`, `task_notification`), `assistant` (content blocks incl. `thinking`, `tool_use`), `user`, `stream_event` (`content_block_delta` with `text_delta|thinking_delta|input_json_delta`), `result` (`subtype:"success"` + `is_error`, `api_error_status` 429/529 -> usage-limit / overload classification, `:3599-3850`). Fixture `system/init` frame carries `claude_code_version, cwd, tools, mcp_servers, model, permissionMode, slash_commands, session_id`.
- **[V]** Interrupt: `query.interrupt()` with a 10 s timeout, then `query.close()`, then wait for the process-closed deferred (`CLAUDE_STOP_CONFIRM_TIMEOUT_MS`); on timeout raises `ProviderAdapterInterruptTimeoutError` so the UI offers "Force stop" (`:10848-10900`).
- **[V, protocol seen in test fakes]** The SDK<->CLI channel is NDJSON on the CLI's stdio with a control sub-protocol: requests `{"type":"control_request","request_id":"..","request":{"subtype":"mcp_set_servers"|"get_usage"|...}}`, replies `{"type":"control_response","response":{"subtype":"success"|"error","request_id":"..","response":{...}|"error":".."}}` (fake CLI in `ClaudeAdapterV2.test.ts:2545-2580` and `apps/server/src/provider/testing/ProviderInstanceRegistryLive.fixture.mjs:15-60`; `mcp_set_servers` reply `{added:[],removed:[],errors:{}}`). User turns are `{"type":"user","message":{...},"parent_tool_use_id":null}` frames; output frames are `system|assistant|user|stream_event|result` (fixture above).
- **[V]** One-shot Claude calls (titles, commit messages) bypass the SDK and run the CLI directly: `claude -p --output-format json --json-schema <schema> --model <id> [--effort <e>] --settings <json> --tools "" --disable-slash-commands [--no-session-persistence] --strict-mcp-config --permission-mode dontAsk`, prompt on **stdin**, cwd a temp dir (`apps/server/src/textGeneration/ClaudeTextGeneration.ts:203-232`).
- **[I]** The interactive launch flags the SDK adds (not vendored): `--output-format stream-json --input-format stream-json --verbose`, `--permission-prompt-tool stdio` when a `canUseTool` callback is set, `--include-partial-messages`, `--resume <id>` / `--session-id <id>`, `--permission-mode`, `--model`, `--allowedTools`, `--mcp-config`; control subtypes `initialize`, `interrupt`, `can_use_tool`, `set_permission_mode`. Consistent with adapter calls `setMcpServers/setPermissionMode/interrupt` (`ClaudeAdapterV2.ts:1198-1241`) but must be confirmed against `claude --help` and SDK source before fleet-rs relies on them.
- Per-turn prompt is injected, and "wake turns" (background tasks that finish after the root turn) arrive on the *same* query stream with no active turn; T3 buffers them (`lastTurnRouteByNativeThread`, `ClaudeAdapterV2.ts:~4850`).

---

## 4. apps/server: architecture

### 4.1 Transport [V]
- One WebSocket at `/ws`, **Effect RPC over JSON** (`RpcServer.makeProtocolWithHttpEffectWebsocket` + `RpcSerialization.layerJson`, `apps/server/src/ws.ts:3349-3410`). Upgrade is rejected with HTTP 426 unless the client sends a compatible `ORCHESTRATION_PROTOCOL_VERSION` (currently `2`, `packages/contracts/src/environment.ts:13`). Auth: per-session credential, scopes enforced per RPC method (`RpcAuthorization.layer(session.scopes, ...)`, `CLIENT_GUARDED_RPC_SCOPES`).
- Methods are typed in `packages/contracts/src/rpc.ts` (`WS_METHODS`, `:408-`). Orchestration set (`orchestrationV2.ts:3572-3593`): `orchestration.dispatchCommand`, `.subscribeShell`, `.subscribeThread`, `.subscribeCommandOutput`, `.getThreadProjection`, `.getTurnItem`, `.launchThread`, `.searchThreads`, `.getTurnDiff`, `.forceStopThread`, ...
- Writes: **one** RPC `dispatchCommand(OrchestrationV2Command)` with ~60 command types (`thread.create|stop|fork|archive`, `message.dispatch`, `run.interrupt`, `runtime-request.respond`, `provider.switch`, `thread.runtime-mode.set`, `queued-run.*`, `checkpoint.rollback`, ...). Commands carry `commandId`; the result is the last committed event sequence (`orchestrationV2.ts:2893-`, `docs/orchestration-v2/README.md` "V2 command dispatch returns the last committed stored-event sequence").
- Reads/streams: `subscribeShell` (sidebar: active thread shells only, deltas on resume) and `subscribeThread {threadId, afterSequence?, acceptBoundedSnapshot, ...}` yielding `{kind:"synchronized"}|{kind:"snapshot",snapshotSequence,projection,historyCursor,hasMoreHistory}|{kind:"event",sequence,event}` (`orchestrationV2.ts:3771-3946`). Client opts in to wire compression features (`acceptDedupedBodies`, `acceptCompactIds`, ID tables).
- Also HTTP for large/binary: attachments upload URLs, bounded older-history pages, diffs. MCP server hosted per thread for agents (`McpProviderSessions`, `T3_CODE_ORCHESTRATION_INSTRUCTIONS`).
- Clients: web (React/Vite), desktop (Electron bundling the server), mobile (React Native), all via `packages/client-runtime`'s connection supervisor: jittered exponential reconnect capped at 5 min, liveness probes 500 ms/3 s/15 s, per-environment registry (`docs/internals/connection-runtime.md`). Remote: Tailscale, "T3 Connect" relay, SSH (`docs/internals/remote.md`, packages/ssh, packages/tailscale).

### 4.2 Event sourcing / command pipeline [V]
`AGENTS.md` "How it works": clients -> typed WS requests -> commands -> `Orchestrator` (pure; serializes commands **per thread** via
`threadDispatch.withLock(threadId, ...)`, `Orchestrator.ts:2393,13612-13680`) -> events -> `EventSink` commits **in one DB
transaction**: events + projections + command receipt + outbox effects (`EventSink.ts`, `docs/internals/overview.md` "Durable intent and side effects")
-> post-commit pub/sub to subscribers -> `EffectWorker` claims outbox rows and performs I/O (`provider-turn.start`,
`provider-turn.interrupt`, `provider-turn.steer`, `provider-session.detach`, `delegated-tasks.stop`, checkpoint capture, ...;
`EffectOutbox.ts:~25-120`) and feeds results back as commands. Idempotency: duplicate `commandId` returns the stored receipt without
re-running provider side effects. An ack means "intent committed", not "provider done". Effects bound to a dead provider process are
retired, not replayed. Provider events enter via `ProviderEventIngestor` -> same sink.
Worker: lease-based claim (`lease_owner`), default concurrency 4, "a running effect blocks later work on its thread"
(`EffectWorker.ts:580,884`), 30 s liveness poll, per-effect timeouts (`delegated-tasks.stop` 30 s).

### 4.3 Persistence [V]
SQLite via a `nodeSqliteClient` wrapper in `@t3tools/shared` [I: node:sqlite], file `~/.t3/userdata/statev2.sqlite`
(`AGENTS.md` "Test data"; v1 `state.sqlite` copied only if v2 missing). Pragmas: `busy_timeout=5000`, `foreign_keys=ON`,
`journal_mode=WAL`, `synchronous=NORMAL`, `checkpoint_fullfsync=ON`, `temp_store=MEMORY`, `journal_size_limit=32 MiB`,
`auto_vacuum=INCREMENTAL` on fresh DBs (`apps/server/src/persistence/Sqlite.ts:12-35`). 77 numbered migrations
(`persistence/Migrations/`). Tables of note: event store with global sequence + per-thread sequence indexes, projections,
`orchestration_command_receipts`, effect outbox, auth sessions. Persisted events must stay decodable across versions
(schemas use `withDecodingDefault`, `kindUnionWithFallback`, `orchestrationV2.ts:~970-1000`). Raw provider frames are **not** in the
DB: rotating NDJSON logs, 64 KiB per payload with structural summarisation (`docs/internals/providers.md` "Provider diagnostics",
`provider/EventNdjsonLogger.ts`).

### 4.4 Workspaces, worktrees, checkpoints [V]
- Thread launch strategy: `root{branch?} | existing_worktree{worktreePath} | worktree{baseRef, branch?, startFromOrigin?}` (`orchestrationV2.ts:652-672`). Worktrees are created with `git worktree add` (`vcs/GitVcsDriverCore.ts:4118-4160`) under a configurable directory (`worktreesDirectory.ts`), with option-like-ref refusal. `cwd` of the provider session = the thread's workspace.
- **Checkpoints = hidden git refs** per turn so the app can diff/restore without adding commits (`checkpointing/CheckpointStore.ts`, `docs/internals/overview.md` "Turn completion and checkpoints"). Rollback coordinates workspace restore with provider conversation rollback and is refused up-front if the provider can't roll back. Revert for ACP = restore checkpoint + start a *fresh* agent session (`adapter.ts:~620` comment).

### 4.5 Testing model [V]
Replay fixtures: recorded provider transcripts (`transcript_start` / `expect_outbound` / `emit_inbound` NDJSON) replayed through the real
orchestrator + adapter + projections, replacing only the child-process transport (`packages/provider-testing/src/replayTranscript.ts`,
`apps/server/src/orchestration-v2/testkit/fixtures/*/{codex,claude,acp}_transcript.ndjson`; ~85 scenarios incl. `turn_interrupt`,
`tool_call_*`, `provider_thread_resume`, `message_steering`, `thread_rollback`). Recorder scripts: `apps/server/scripts/record-*-replay-fixture.ts`.
Rule: no sleeps; drain the effect worker (`AGENTS.md` "Verifying").

---

## 5. Performance, scale, backpressure, process management

What T3 does (all [V] unless flagged; the cgroup path in `AcpSessionRuntime.ts` is opt-in via `ownDescendantProcessGroups`, so it may not be on by default [I]):
- **Process isolation per agent on Linux**: `AgentScope.wrap` runs each agent under a transient systemd `--user` scope inside a T3-owned slice with `CPUWeight=10, IOWeight=10, TasksMax=25%`, `MemoryHigh = max(total-6GiB, total/2)`, `MemoryMax = max(total-4GiB, 0.75*total)`, `Delegate=yes`, `TimeoutStopSec=10s`; tracks up to 500 threads; on OOM-kill classifies the failure; on server start it stops leftover agent scopes so two copies of a session never edit one worktree (`apps/server/src/process/AgentScope.ts:22-120`, `packages/shared/src/AgentScope.ts:1-45`). ACP runtime has an alternative raw cgroup-controller path (`AcpSessionRuntime.ts:1380-1440`, "lifecycle containment ... not a security boundary") and Windows `taskkill /T /F` (`:1027-1035`).
- **Codex process sharing**: `shared:true` scope + `supportsMultipleProviderThreadsPerSession` mean one `codex app-server` serves many native threads (subagents) so an OOM-killed tool does not take the whole server down. ACP and Claude are 1 process per session [I: from per-session spawn in `AcpSessionRuntime.ts:1446` and per-query spawn in `ClaudeAdapterV2.ts:1054`]. OpenCode 1.x: one server per thread; 2.x: one per instance (`docs/internals/providers.md:11-25`).
- **Idle eviction**: provider sessions idle-released after 30 min (pin cap 4 h); per-thread unload for shared processes (`ProviderSessionManager.ts:57-58,1500-1640`). `thread/unsubscribe` on Codex.
- **Bounded live buffers**: live subscription buffer 1,000 items / 8 MiB serialized; overflow fails the stream with "Resume from the last received sequence" (client reconnects with `afterSequence`) (`LiveStreamBudget.ts:12-14,75-85`). Resume replay capped at 128 thread events / 1 MiB else falls back to snapshot (`performance-regressions.md:37-41`).
- **Wire budgets**: cold open snapshots ~1 MiB of rows, 10 user turns / 500 rows / 75 rows windows; bodies of command output, dynamic tool results, file changes are omitted from the wire and fetched lazily; reasoning/commands ship when a work group is expanded (`performance-regressions.md:9-35`). Command output is a separate bounded hub: tail per command, max 64 live + 16 finished, 16 KiB append coalescing, per-subscriber throttle, sliding(1) wake queue (`CommandOutputHub.ts:36-41,173`). **Output deltas never enter the event store**.
- **Persistence backpressure**: single writer per DB; events committed with projections atomically; WAL size capped; `synchronous=NORMAL` explicitly chosen to avoid fsync-per-event on the main thread (`Sqlite.ts:25-28`).
- **Protocol hardening**: 128 MiB max Codex line, strict ACP framing, 16 MiB retained terminal output, 64 KiB log payload, 512-agent registry cap, 1 MiB registry body, 1 GiB archive cap, bounded stderr tails (8 KiB) and tool-call raw payload bounding.
- **Resource telemetry**: native Rust `native/resource-monitor` (cargo) + `docs/internals/resource-telemetry.md` [I: sampling per-agent CPU/RSS].
- **Not present [V by absence]**: no pre-warmed process pool, no global session cap / admission control, no per-provider concurrency limiter beyond worker concurrency=4 for effects and the systemd slice. Process-per-session with idle reaping is the model; it targets tens of agents on one machine, not thousands. EventSink/SQLite is a single-node single-writer design; the `Queue.unbounded` used for adapter event queues (`AcpSessionRuntime.ts:1244`, Codex `CodexAdapterV2.ts:~1790`) has no backpressure toward the child process. These are the gaps fleet-rs must address.

---

## 6. Recommendations for fleet-rs

1. **Adopt T3's three-layer identity and the "capabilities not names" rule.** Use `driver kind` / `instance` / `session` / `thread` / `turn` / `item` with app-owned ids and `NativeRef{id, strength}`; never let orchestration branch on harness name. Port the capability groups (section 1.6) as a Rust struct with `#[serde(default)]` so old events decode; keep `terminal_status_quality` and `runtime_policy.enforcement`.
2. **Trait shape.** Rust equivalent of `ProviderAdapterV2`: `capabilities()`, `open_session(input) -> SessionHandle` where the handle owns the child (RAII/`kill_on_drop`+process group), exposes `events: Stream<NormalizedEvent>`, and methods `ensure_thread / resume_thread / start_turn / steer / interrupt / respond_to_request / read_snapshot / rollback / fork / unload`. Make `start_turn` fire-and-forget; all progress via the event stream (T3 learned this the hard way, see `turn.terminal` races).
3. **Normalized events as full-entity upserts + a separate lossy side channel** for token/output deltas (T3's `command_output.delta` rule). Keep a small closed set: session/thread/turn/node/item/runtime_request/plan/terminal. Persist only upserts; never persist raw deltas.
4. **Codex (primary, richest protocol).** Spawn `codex app-server` (stdio JSONL, **no `jsonrpc` field**), `initialize{clientInfo,capabilities:{experimentalApi:true,optOutNotificationMethods:["turn/diff/updated"]}}` -> `initialized`, then `thread/start|resume`, `turn/start|steer|interrupt`. Treat `turn/completed` as the only terminal; answer `item/*/requestApproval` server requests and drop their futures on `serverRequest/resolved`. Generate serde types from `openai/codex/codex-rs/app-server-protocol` JSON schema at a pinned commit and **decode notifications leniently** (drop+warn once). One process can host many threads: model sessions as `Process(1) -> Thread(n)`. Send approval/sandbox policy on every `turn/start`.
5. **Claude Code.** Two viable paths: (a) shell out to the TypeScript SDK via a sidecar (what T3 does), or (b) drive the `claude` binary directly with stream-json in/out and its control protocol, which fleet-rs's pure-Rust goal implies. For (b), **verify the exact flags and control_request schema against the installed CLI/SDK first** (this report's flag list is [I]); T3's adapter shows which capabilities must be supported (session id/resume, `canUseTool` permission callback, `interrupt`, `setPermissionMode`, `setMcpServers`, partial messages, fork, wake-turns for background tasks). A hedge: use `@agentclientprotocol/claude-agent-acp` through the ACP path for MVP (it is in the live registry as `claude-acp`), and add a native path later.
6. **ACP client.** NDJSON JSON-RPC 2.0 over stdio. Implement the **dual-shape initialize** (v1 `clientCapabilities/clientInfo` + v2 `info/capabilities` in one object) and classify the response by shape, not `protocolVersion`. Advertise **fs:false, terminal:false** by default (agents run their own tools), implement `session/request_permission` with `optionId` echo-back (`allow_once` preferred over `allow_always`; fall back to `cancelled`), and treat the `session/prompt` response `stopReason` (including v2's `"error"`) as the turn terminal. Handle `session/load` replay without an end marker via an idle-gap gate. Keep unknown `sessionUpdate`/content types as opaque values. Pin schema tags `schema-v1.21.0` / `schema-v2.0.0-alpha.3` for codegen.
7. **Registry.** Fetch `https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json`, validate each agent independently (drop bad entries), require exact versions for `npx`/`uvx`, https+sha256 for `binary`, select `{os}-{arch}` targets, install into `tools/<id>/<version>/`, spawn with `args`/`env` from the entry, cache the index ~5 min. Do not run `npx` at session start; install once and exec the resolved bin.
8. **Scale (the area where fleet-rs must beat T3).** T3 is single-writer SQLite + process-per-session + `Queue.unbounded` adapter queues. For 100s-1000s of sessions: use bounded `mpsc` channels from each child reader with explicit overflow policy (coalesce deltas, never block the reader so the child's stdout pipe does not wedge); add a global admission controller (max live children, max starting, per-provider semaphores) and a session pool/idle reaper like T3's 30 min release; put children in cgroup v2 scopes (or `systemd-run --user --scope`) with `MemoryHigh/Max`, `TasksMax`, low `CPUWeight` and reap descendants on exit (copy T3's AgentScope numbers as a starting point); use `kill_on_drop` + process groups + a startup sweep for orphans. Persist with batched WAL commits (one transaction per event batch) or a log-structured store, keep commands idempotent by `command_id` receipts, and expose `subscribe(afterSequence)` with bounded replay and snapshot fallback exactly as T3 does.
9. **Keep T3's operational lessons as requirements:** per-thread command serialization; effect outbox so provider I/O happens after the intent commits; interrupt is a request-then-wait-for-terminal with a timeout and "force kill" escalation; a Stop sent before the provider registered the turn must be handled; failed/stopped turns must settle all open tools/approvals; classify usage-limit errors with a reset time; test with a symlinked workspace (macOS `/tmp`); strip ambient credentials per instance.
10. **Test strategy:** build the recorded-transcript replay harness first (`expect_outbound`/`emit_inbound` NDJSON), record from real Codex/Claude/ACP agents, and replay through the real orchestrator. T3 considers hand-written frames "a guess about the protocol" (`adding-a-provider.md` "Tests").
