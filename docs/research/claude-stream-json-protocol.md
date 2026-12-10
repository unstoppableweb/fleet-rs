# Claude Code stream-json control protocol (what the Agent SDKs speak to `claude`)

Scope: exact wire protocol between the Claude Agent SDK and the `claude` CLI subprocess, for a pure-Rust reimplementation (serde).
Target: CLI **2.1.316** (installed, verified live), TS SDK **0.3.316**, Python SDK (this checkout).

## 0. Conventions

Provenance tags on every claim:
- **[LIVE]** captured from the installed `claude` 2.1.316 in this repo's spike (section 9).
- **[PY]** read from the Python SDK source. **[TS]** read from the TS package (`sdk.d.ts` typed, or `sdk.mjs` minified).
- **[INFER]** inference; not verified.

Path shorthands (all under `references/`):
- `PY` = `claude-agent-sdk-python/src/claude_agent_sdk`
- `TS` = `claude-agent-sdk-ts/package` (`sdk.mjs` is a single minified line, so cite it by function/string, not line)
- `SPIKE` = `spikes/claude-stream` (raw captures `runN_*.stdout.ndjson` / `.stdin.ndjson` / `.io.log`; driver `drive.py`)

### TL;DR

1. One long-lived `claude` child per session. stdin/stdout are NDJSON, one JSON object per line, both directions. **No `-p/--print` flag is passed**; the combination `--output-format stream-json --input-format stream-json --verbose` is enough [PY subprocess_cli.py:574,793; TS sdk.mjs "--output-format","stream-json","--verbose","--input-format"; LIVE all runs].
2. Control plane rides the same pipes: `control_request` / `control_response` / `control_cancel_request`. Either side may initiate. `request_id` is chosen by the initiator (SDK: `req_<n>_<8hex>`; CLI: UUIDv4) [LIVE].
3. `initialize` is **optional** at the wire level (a bare user message works) but required to register hooks, agents, SDK-MCP servers [LIVE run2_noinit].
4. Multi-turn works: many user messages over one stdin; each yields one `result`. Messages sent mid-turn are queued as a separate later turn [LIVE run17_queue].
5. In-process (SDK) MCP servers need **no extra process**: the CLI tunnels MCP JSON-RPC through `control_request{subtype:"mcp_message"}`. Verified end to end, both the TS-style and Python-style registration [LIVE run10/run11].
6. Permission callbacks: `--permission-prompt-tool stdio` makes the CLI emit `control_request{subtype:"can_use_tool"}` [LIVE run9].
7. Idle `claude` process RSS is ~200-290 MB (measured) and Anthropic documents ~230-260 MB for a parked spare [TS sdk.d.ts:2842-2870; LIVE run12]. This, not the wire protocol, is the scale constraint (section 10).
8. JSON key order in CLI output is **not stable** (`"type"` can appear mid-object) [LIVE run1 result line]. Never rely on tag-first parsing.

---

## 1. Spawn: argv, env, cwd, stdio

### 1.1 Argv order the SDKs build

Python builds in this order [PY _internal/transport/subprocess_cli.py:570-793]:

```
claude --output-format stream-json --verbose
  [--system-prompt "" | --system-prompt <s> | --system-prompt-file <p> | --append-system-prompt <s>]   :574-590
  [--tools a,b | --tools "" | --tools default]  :593-601
  [--allowedTools a,b]  :608   [--max-turns N] :611   [--max-budget-usd X] :614   [--disallowedTools a,b] :617
  [--task-budget N] :620  [--model M] :623  [--fallback-model M] :626  [--betas a,b] :629
  [--permission-prompt-tool stdio|<mcp tool>] :633   [--permission-mode M] :637
  [--continue] :640   [--resume=<id>] :649   [--session-id=<uuid>] :655
  [--settings <json|path>] :660   [--add-dir D]* :665
  [--mcp-config '{"mcpServers":{...}}'] :686   [--include-partial-messages] :695   [--include-hook-events] :698
  [--strict-mcp-config] :701  [--fork-session] :704  [--resume-session-at=<uuid>] :712  [--resume-drops-turn=<uuid>]
  [--session-mirror] :724   [--setting-sources=user,project,local] :730   [--plugin-dir P]* :736
  [--<extra_args>...] :741   [--thinking adaptive|disabled | --max-thinking-tokens N] :762-766  [--thinking-display X]
  [--effort L] :778   [--json-schema '<json>'] :789
  --input-format stream-json   :793   (always last)
```

TS builds a different order: `--output-format stream-json --verbose --input-format stream-json` **first**, then `--thinking=adaptive|disabled` / `--max-thinking-tokens`, `--effort`, `--max-turns`, `--max-budget-usd`, `--task-budget`, `--model`, `--agent`, `--betas`, `--json-schema`, `--debug-file`, `--permission-prompt-tool=stdio` (equals form, only when `canUseTool` is set), `--permission-prompts`, `--continue`, `--resume`, `--allowedTools`, `--disallowedTools`, `--tools`, `--mcp-config`, `--setting-sources`, `--strict-mcp-config`, `--permission-mode`, `--allow-dangerously-skip-permissions`, `--fallback-model`, `--include-hook-events`, `--include-partial-messages`, `--session-mirror`, `--project-config-root`, `--add-dir`, `--await-initialize` | `--plugin-dir`/`--plugin-dir-no-mcp`, `--fork-session`, `--resume-session-at`, `--resume-drops-turn`, `--session-id`, `--no-session-persistence`, `--managed-settings`, then `extraArgs`/`--settings` [TS sdk.mjs, string `Unsupported plugin type`, in the `initialize()` of the process-transport class]. Order is irrelevant to the CLI (commander-style parser) [INFER; both orders work live].

Notable behaviours:
- **Default system prompt is EMPTY.** Python with `system_prompt=None` passes `--system-prompt ""` [PY :576-577]; TS passes `""` via `initialize.systemPrompt` [TS sdk.mjs buildInitializeRequest]. To get Claude Code's stock prompt, pass nothing (CLI default) or use the preset+`--append-system-prompt`. Live runs used `--system-prompt ""` [LIVE].
- `--resume=<id>`, `--session-id=<id>`, `--resume-session-at=`, `--resume-drops-turn=` use **equals form** so a dash-leading value can't be parsed as a flag [PY :643-649, :706-712].
- Python never passes `--agents`; agents go in `initialize.agents` [PY :726-727]. TS: same, plus `--agent <name>` to pick the main-thread agent [TS]. Both forms accepted live: `--agents '{...}'` and `initialize.agents` both showed up in `init.agents` [LIVE run16_flags].
- `can_use_tool` set => SDK forces `permission_prompt_tool_name="stdio"` and rejects combining with an explicit one [PY types.py:2281-2304; TS `--permission-prompt-tool=stdio`].
- `Skill` allow-rules are injected into `--allowedTools` and `--setting-sources` defaults to `user,project` when `skills` is set [PY :528-566].
- SDK MCP servers: **Python** puts them in `--mcp-config` as `{"type":"sdk","name":"x"}` (instance stripped) [PY :671-692]; **TS** strips them out of `--mcp-config` and names them in `initialize.sdkMcpServers` [TS sdk.mjs: `In.type==="sdk"&&In.instance`]. Both verified [LIVE run10/run11].

Flags verified accepted by 2.1.316 [LIVE]: `--output-format stream-json --verbose --input-format stream-json --system-prompt "" --setting-sources= --model haiku --max-turns --session-id= --resume= --fork-session --include-partial-messages --replay-user-messages --no-session-persistence --tools "" --tools WebFetch --allowedTools --permission-prompt-tool stdio --permission-mode default --mcp-config --append-system-prompt --add-dir --include-hook-events --thinking disabled --effort low --strict-mcp-config --agents --plugin-dir --disallowedTools --max-budget-usd --fallback-model --json-schema`. Several are **hidden from `--help`** (`--permission-prompt-tool`, `--max-turns`, `--thinking`, `--session-mirror`, `--await-initialize`, `--resume-session-at`) yet accepted [cli-help/claude-2.1.316.txt vs LIVE]. A bad plugin dir does not fail: `init.plugin_errors:[{"plugin":"inline[0]","type":"path-not-found",...}]` [LIVE run16].

Minimal argv recommended for fleet-rs (all verified):
```
claude --output-format stream-json --verbose --input-format stream-json \
  --permission-prompt-tool stdio --include-partial-messages? --session-id=<uuid> | --resume=<id> [--fork-session] \
  --model <m> --setting-sources=<...> [--mcp-config ...] [--strict-mcp-config]
```

### 1.2 Environment

Both SDKs copy the parent env, then overlay [PY subprocess_cli.py:814-868; TS sdk.mjs, string `CLAUDE_CODE_ENTRYPOINT="sdk-ts"`]:

| Var | Value | Who | Purpose |
|---|---|---|---|
| `CLAUDE_CODE_ENTRYPOINT` | `sdk-py` / `sdk-ts` (caller env may override) | both | recorded as `entrypoint` in transcripts [LIVE: jsonl shows `"entrypoint":"sdk-py"`] |
| `CLAUDE_AGENT_SDK_VERSION` | SDK version | both | telemetry |
| `CLAUDE_CODE_SDK_READS_SESSION_STATE` | `1` (unless caller set it) | both | makes CLI emit `system/session_state_changed` with `sdk_host_only:true` [PY :44,:849-855; LIVE] |
| `CLAUDE_CODE_ENABLE_SDK_FILE_CHECKPOINTING` | `true` | if checkpointing | enables `rewind_files` |
| `CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS` | read, default 600000 | both read | bounds wait for background agents after result [PY query.py:56-57] |
| `CLAUDE_CODE_STREAM_CLOSE_TIMEOUT` | ms; init timeout = max(v, 60000) | SDK reads | `initialize` request timeout [PY client.py:176-181] |
| `PWD` | = cwd | Python | [PY :867-868] |
| `TRACEPARENT`/`TRACESTATE` | OTEL ctx | both | optional |
| `CLAUDECODE` | **removed** | Python | SDK children must not think they're inside Claude Code [PY :817-819] |
| `NODE_OPTIONS`, `DEBUG` | removed (DEBUG set to 1 only if `DEBUG_CLAUDE_AGENT_SDK`) | TS | |
| `CLAUDE_CONFIG_DIR` | per-session override | TS (resume-from-store) | relocates `~/.claude` [TS] |

Fleet note: `CLAUDE_CONFIG_DIR` is the lever for per-tenant isolation of settings/transcripts/credentials [PY sessions.py:121-141].

### 1.3 cwd

`subprocess` is spawned with `cwd=options.cwd` and `PWD` set to match [PY :868-876]. The CLI reports it as `init.cwd` and `init.original_cwd` [LIVE]. cwd determines the transcript directory (section 8.1) and CLAUDE.md/settings discovery. A nonexistent cwd => spawn `FileNotFoundError` (SDK distinguishes cwd vs binary) [PY :902-913].

### 1.4 stdio

stdin=pipe, stdout=pipe. stderr: Python pipes it only if the caller supplied a callback, otherwise inherits [PY :871]; TS always pipes and keeps a tail for error messages [TS sdk.mjs `stderrTail`]. In all 17 live runs stderr was empty except the bad-`--resume` case (`No conversation found with session ID: <id>`) [LIVE run13]. Treat stderr as diagnostics only, never protocol.

---

## 2. Framing, limits, lifecycle

- **NDJSON, `\n` terminated**; each stdout line is exactly one `StdoutMessage` JSON object [TS sdk.d.ts:10000-10003 doc comment]. Lines are written with a trailing `\n`; Python tolerates a final unterminated line [PY :1140-1148].
- Python reads chunks (64 KiB) and re-frames on `\n`, never stripping chunk boundaries; max line **1 MiB** (`_DEFAULT_MAX_BUFFER_SIZE`, configurable) else `CLIJSONDecodeError` [PY :36,:163-196,:1107-1130]. The initialize response alone was **21,361 bytes** with 55 commands/13 models [LIVE run1 line 1]; large `tool_result`s (Read/Bash output) can exceed 1 MiB, so don't copy that default.
- Python skips non-JSON lines (anything not starting with `{`, e.g. `[SandboxDebug] ...`) [PY :199-222]. Rust reader should do the same.
- `keep_alive` frames (`{"type":"keep_alive"}`, optionally with `startup_mark`) may be sent by either side; ignore [TS sdk.d.ts:5537-5545].
- Write side: serialise writes with a lock; one `json + "\n"` per message [PY :1063-1087].
- **EOF semantics** [LIVE run4_close_early]: closing stdin right after the user message still runs the whole turn, emits `result`, then the process exits 0. With idle stdin, EOF => exit 0 in ~0.3 s. Exit code is **1 if the last `result` had `is_error:true`** (run13 bad resume, run15 interrupted-last) [LIVE; matches PY query.py:481,:520-540 comment].
- Python waits for `session_state_changed:idle` (or the result) before closing stdin when hooks/SDK-MCP/can_use_tool exist, else tool callbacks would fail with "Stream closed" [PY query.py:1053-1090].
- Shutdown: close stdin, wait 5 s, SIGTERM, wait 5 s, SIGKILL [PY :962-1060]. Don't SIGTERM early: the transcript flush happens after EOF (issue #625) [PY :1019-1024].
- Startup failures: a zeroed `result{subtype:"error_during_execution", is_error:true, errors:[...]}` is emitted, then exit 1 [LIVE run13; TS sdk.d.ts `startup_failure_reason`].

---

## 3. stdin messages (SDK -> CLI)

Two top-level shapes: `user` and `control_request` (plus `control_response` answering CLI requests, section 3.4).

### 3.1 User message [PY client.py:249-253,290-294; _internal/client.py:185; TS sdk.d.ts:6576 SDKUserMessage; LIVE]

```json
{"type":"user","session_id":"","message":{"role":"user","content":"Reply with just the word pong"},"parent_tool_use_id":null}
```
- `message` = Anthropic `MessageParam` (`role:"user"`, `content` string **or** block array incl. `image`/`document`) [TS :6576-6580].
- `session_id`: `""` is fine; the CLI assigns/uses its own and stamps every output frame [LIVE run1/run2]. Python's `ClaudeSDKClient` uses `"default"`.
- `parent_tool_use_id`: `null` for main-thread prompts.
- Optional (typed, TS) : `uuid` (client id; echoed in `command_lifecycle`, `isReplay`, `user_message_uuid` [LIVE run5/run17]), `priority:"now"|"next"|"later"`, `isSynthetic`, `shouldQuery:false` (append without triggering a turn), `timestamp`, `origin`, `client_composed:true` (no `@path` expansion / slash dispatch; CLI >= 2.1.248; Python `verbatim_prompts`) [PY query.py:132-146], `pasted_content[]`, `inline_pastes[]`.

### 3.2 Control request envelope [TS sdk.d.ts:5248-5258; PY query.py:706-740; LIVE]

```json
{"type":"control_request","request_id":"req_1_deadbeef","request":{"subtype":"initialize","hooks":null}}
```
Reply (always exactly one) from the CLI: section 3.5. SDK ids: `req_{counter}_{8 hex}`; any unique string works [LIVE: `req_1_m`, `req_1_aaaa0001` accepted].

### 3.3 Request subtypes the SDK sends (client -> CLI) [TS sdk.d.ts:5259 SDKControlRequestInner; PY types.py:2797-2884]

| subtype | fields | success `response` | Verified |
|---|---|---|---|
| `initialize` | see 3.4 | big object (commands, agents, models, account, ...) | LIVE |
| `interrupt` | `cancel_queued?:bool` | `{"still_queued":[uuid..]}` (+`cancelled?`) | LIVE `{"still_queued":[]}` |
| `set_permission_mode` | `mode: default\|acceptEdits\|bypassPermissions\|plan\|dontAsk\|auto` | `{"mode":"acceptEdits"}` | LIVE |
| `set_model` | `model?: string\|null` (`null`/`"default"` resets) | `{"model":"claude-haiku-5-5"}` (resolved id) | LIVE |
| `set_max_thinking_tokens` | `max_thinking_tokens?`, `thinking_display?` | ack | TS |
| `mcp_status` | `liveReply?` | server list + status | TS/PY query.py:784 |
| `mcp_reconnect` | `serverName` (camelCase!) | ack | PY :829 |
| `mcp_toggle` | `serverName`, `enabled` | ack | PY :842 |
| `mcp_set_servers` | `servers:{name:McpServerConfig}` (replaces dynamic set; may include `{type:"sdk",name}`) | ack | TS :5007 |
| `mcp_message` | `server_name`, `message` (JSON-RPC) — client->CLI direction delivers a server-originated message; CLI acks with empty success | ack | TS :4953 |
| `mcp_call` | invoke an MCP tool without a model turn (rejects `sdk` servers) | result | TS :4899 |
| `get_context_usage`, `get_session_cost`, `get_usage`, `list_models`, `get_settings`, `get_hooks_listing`, `list_permission_rules`, `get_binary_version`, `file_suggestions`, `read_file` | various | varies | TS |
| `rewind_files` | `user_message_id`, `dry_run?` (needs checkpointing env) | | PY :814, TS :5310 |
| `stop_task` | `task_id` | | PY :857, TS :5371 |
| `background_tasks` | `tool_use_id?` (Ctrl+B) | | TS :3988 |
| `cancel_async_message` | `message_uuid` | | TS :3999 |
| `apply_flag_settings`, `update_settings`, `rename_session`, `set_color`, `reload_plugins`, `reload_skills`, `reload_output_styles`, `register_repo_root`, `seed_read_state` | | | TS only |

Unknown subtype => `{"subtype":"error","request_id":..,"error":"Unsupported control request subtype: bogus_subtype"}` and the session keeps running [LIVE run5 req_4_m].

### 3.4 `initialize` request [TS sdk.d.ts:4690-4840; PY query.py:309-371; LIVE]

```json
{"type":"control_request","request_id":"req_1_x","request":{
  "subtype":"initialize",
  "hooks": {"PreToolUse":[{"matcher":"mcp__fleet__echo","hookCallbackIds":["hook_0"],"timeout":10}],
            "Stop":[{"matcher":null,"hookCallbackIds":["hook_1"]}]},
  "sdkMcpServers": ["fleet"],
  "agents": {"fromInit":{"description":"agent via initialize","prompt":"hi"}},
  "appendSystemPrompt": "Be terse."
}}
```
- `hooks`: `{EventName:[{matcher?, hookCallbackIds:[opaque ids], timeout?}]}`. Ids are SDK-chosen (`hook_0`, `hook_1`...). Python sends `"hooks":null` when none [PY :338-343]. Verified round trip [LIVE run14].
- `sdkMcpServers: string[]` (TS style), `sdkMcpServerConfigs{name:{timeout,tools[]}}`, `sdkMcpServerManifests{name:{initializeResult,toolsListResult}}` (pre-supplied handshake so N servers cost no round trips; CLI advertises `sdk_mcp_manifests`) [TS :4695-4720, init capability list LIVE].
- `agents`: `{name: AgentDefinition}`; `AgentDefinition` = `description, prompt, tools?, disallowedTools?, model?, mcpServers?, skills?, initialPrompt?, maxTurns?, background?, memory?, effort?, permissionMode?, omitClaudeMd?...` [TS sdk.d.ts:38-60; PY types.py:107-127]. Accepted live; shows in `init.agents` [LIVE run16].
- Other fields: `systemPrompt: string[]`, `appendSystemPrompt`, `systemPromptSnapshot`, `excludeDynamicSections`, `jsonSchema`, `planModeInstructions`, `toolAliases`, `title`, `skills[]`, `promptSuggestions`, `agentProgressSummaries`, `forwardSubagentText`, `supportedDialogKinds[]`, `perTaskStopAffordance`, `plugins[]` (needs `--await-initialize`), `workspaceTrust` [TS buildInitializeRequest]. Effect of `appendSystemPrompt` on the model is **not verified** (only acceptance).

**Fleet append transport [UNVERIFIED with the real CLI].** Fake peers check
that Fleet sends `appendSystemPrompt` over stdin on open. Fleet does not add
the appended instructions to command-line arguments or the environment. Fleet omits
`systemPrompt` and `systemPromptSnapshot`. A successful handshake does not
show that Claude used the append. The owner must approve a live check of
new, resumed, forked, and handoff sessions, including after compaction.
With an append, Fleet discards stderr. A failure reported only on stderr cannot produce a typed auth error.

During startup, the Claude CLI can include the appended instructions in a diagnostic. Fleet tracks this limit as follow-up work. Live validation that the Claude CLI applies the appended instructions is pending.

Initialize **response** keys (success `response`) [LIVE run1 line 1]:
`account{email,organization,subscriptionType,apiProvider}, agents[{name,description}], analytics_disabled, available_output_styles, capabilities, claude_code_version, commands[{name,description,argumentHint,builtin}], current_permission_mode, fast_mode_state, fast_mode_disabled_reason, feedback_mode, models[{value,resolvedModel,displayName,description,supportsEffort,supportedEffortLevels,supportsAdaptiveThinking,supportsFastMode,supportsAutoMode,supportsThinkingOff}], output_style, pid, session_state, user_output_styles_dir, remote_control_*`; the envelope also carries `pending_permission_requests` / `pending_user_dialog_requests` (null on a fresh session). **Contains account email/org: never log it raw.** With `sdkMcpServers`, the CLI performs the MCP `initialize` handshake *before* answering `initialize`; the SDK must keep reading and answering `mcp_message` while it waits [LIVE run10: mcp_message at 346 ms, init response at 350 ms].

### 3.5 control_response envelope (both directions) [TS sdk.d.ts:403-453,5299; PY types.py:2887-2901; LIVE]

```json
{"type":"control_response","response":{"subtype":"success","request_id":"<echo>","response":{ ...payload... }}}
{"type":"control_response","response":{"subtype":"error","request_id":"<echo>","error":"human readable string"}}
```
`response` payload is omitted/`{}` for pure acks. `control_cancel_request` (either side, no reply): `{"type":"control_cancel_request","request_id":"<id>"}` [TS :4007-4013; LIVE run15].

---

## 4. stdout messages (CLI -> SDK)

### 4.1 Taxonomy

Union is `StdoutMessage = SDKMessage | SDKControlResponse | SDKControlRequest | SDKControlCancelRequest | SDKKeepAliveMessage` [TS sdk.d.ts:10003]. Top-level `type` values: `system` (many `subtype`s), `assistant`, `user`, `result`, `stream_event`, `rate_limit_event`, `control_request`, `control_response`, `control_cancel_request`, `keep_alive`, `conversation_reset`, `tool_progress`, `tool_use_summary`, `prompt_suggestion`, `auth_status`, `active_goal`, and `transcript_mirror` (only with `--session-mirror`; Python peels it off) [PY query.py:428-434; TS sdk.d.ts:5604]. **`command_lifecycle` was observed live but is not in the typed `SDKMessage` union** [LIVE run5/run17] — always keep an `Unknown(Value)` arm.

`system` subtypes (TS union + live): `init`, `session_state_changed`, `status`, `thinking_tokens` [LIVE], `task_started|task_progress|task_notification|task_updated`, `background_tasks_changed`, `hook_started|hook_progress|hook_response`, `compact_boundary`, `api_retry`, `informational`, `local_command_output`, `permission_denied`, `files_persisted`, `memory_recall`, `plugin_install`, `commands_changed`, `elicitation_complete`, `notification`, `model_refusal_*`, `control_request_progress`, `worker_shutting_down`, `mirror_error` (SDK-synthesised, never from CLI) [PY message_parser.py:226-306; TS sdk.d.ts subtype list].

### 4.2 Representative lines (trimmed; `…` = elided)

`system/init` — emitted at the **start of every turn** (after the user message arrives, not after `initialize`) [LIVE run1 line 3, run5 shows it twice]:
```json
{"type":"system","subtype":"init","cwd":"/…/spikes/claude-stream","session_id":"b68de486-02ee-4dd1-a5d6-80ba9cfe2d36",
 "tools":["Task","Bash","Edit","Read","Skill","ToolSearch","WebFetch","Write","…"],
 "mcp_servers":[{"name":"fleet","status":"connected","source":"sdk"}],
 "model":"claude-haiku-5-5","permissionMode":"default","apiKeySource":"none","claude_code_version":"2.1.316",
 "output_style":"default","agents":["claude","Explore","general-purpose","Plan"],"slash_commands":["…"],"skills":["…"],
 "plugins":[{"name":"cc-plugin-agents-md","path":"builtin","source":"cc-plugin-agents-md@builtin"}],
 "capabilities":["interrupt_receipt_v1","interrupt_cancel_queued_v1","interrupt_send_now_v1","msg_lifecycle_v1","sdk_mcp_tools_list_changed","sdk_mcp_manifests","mcp_read_resource_v1","…"],
 "uuid":"4e8c4c1a-…","memory_paths":{"auto":"/…/memory/"},"original_cwd":"/…/claude-stream","fast_mode_state":"off","view_mode":"default"}
```
Fields beyond the typed list: `original_cwd, memory_paths, messaging_socket_path, analytics_disabled, per_turn_effort_active, ultrathink_available` [LIVE]. Typed: [TS sdk.d.ts:6234-6330; PY types.py:1461-1514].

`system/session_state_changed` (host-only; Python strips it from the user stream) [PY query.py:451; LIVE]:
```json
{"type":"system","subtype":"session_state_changed","state":"running","sdk_host_only":true,"uuid":"b6b7e31d-…","session_id":"b68de486-…"}
```
`state` in `running | idle | requires_action`. `idle` is the authoritative turn-over signal (fires after the held-back `result` and background agents) [TS sdk.d.ts:6180-6190]. `requires_action` = CLI is blocked on a `can_use_tool`/dialog [LIVE run9].

`assistant` — **one frame per completed content block**; `message.stop_reason` is `null` and `usage` not final; the turn's totals are on `result` [TS sdk.d.ts:3705-3715; LIVE]:
```json
{"type":"assistant","message":{"model":"claude-haiku-5-5","id":"msg_011CgeM4n…","type":"message","role":"assistant",
  "content":[{"type":"text","text":"pong"}],"stop_reason":null,"stop_sequence":null,
  "usage":{"input_tokens":2,"cache_creation_input_tokens":15040,"cache_read_input_tokens":0,"output_tokens":1,"service_tier":"standard"}},
 "parent_tool_use_id":null,"session_id":"b68de486-…","uuid":"7d7a95c9-…","timestamp":"2026-11-02T15:35:01.011Z","request_id":"req_011CgeM4n2…"}
```
tool_use block (+ non-standard `wire_tool_inputs` sibling) [LIVE run9]:
```json
{"type":"assistant","message":{…,"content":[{"type":"tool_use","id":"toolu_012Xqt…","name":"WebFetch","input":{"url":"https://example.com","prompt":"…"},"caller":{"type":"direct"}}],…},
 "parent_tool_use_id":null,"session_id":"abbeb024-…","uuid":"f35d2cf3-…","wire_tool_inputs":{"toolu_012Xqt…":{"url":"https://example.com","prompt":"…"}}}
```
`thinking` blocks arrive with an empty `thinking` string and a long `signature` (display "updates"/omitted) [LIVE run5]. That is the default for Opus 4.7+ (the Python SDK: "Opus 4.7+ defaults to "omitted" (signature-only); pass "summarized" to receive text", `types.py` `ThinkingDisplay`). The hidden flag `--thinking-display summarized|omitted` (what the SDKs send for `thinking.display`; `=` form works too) changes it: `message_start.thinking_display` becomes `"summarized"`, the summary streams as `thinking_delta`s and the final `assistant` block carries the whole text [LIVE 2026-11-05, claude-opus-5-5 and haiku, 2.1.316: default run 67 output tokens with `thinking:""`, summarized run 72 with text]. The display can also change mid-session through `set_max_thinking_tokens{thinking_display}` (`"highlights"` only for Anthropic-hosted sessions). The setting `showThinkingSummaries` is the interactive equivalent. Error assistant frames carry top-level `error` [PY message_parser.py:216].

`user` (tool_result produced by the CLI) [LIVE run9]:
```json
{"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_01EUcf…","type":"tool_result","content":"Example Domain"}]},
 "parent_tool_use_id":null,"session_id":"abbeb024-…","uuid":"89a83148-…","timestamp":"…",
 "tool_use_result":{"bytes":577,"code":200,"codeText":"OK","result":"Example Domain","durationMs":1428,"url":"https://example.com"},
 "tool_result_meta":[{"id":"toolu_01EUcf…","permission_decision":{"decision":"accept","source":"user_temporary"}}]}
```
`tool_use_result` shape is per tool; `content` may be a string or block array (MCP result passes through as `[{"type":"text","text":"echo:hello-fleet"}]`) [LIVE run10]. A denied call yields `{"type":"tool_result","content":"<deny message>","is_error":true,...}` with `tool_use_result:"Error: <message>"` and `tool_result_meta[0].non_execution_kind:"permission-rule"` [LIVE run9]. With `--replay-user-messages` the CLI also echoes the SDK's own prompt as `type:"user"` plus `"isReplay":true` [LIVE run5].

`stream_event` (only with `--include-partial-messages`): wraps the raw Anthropic SSE event [LIVE run3]:
```json
{"type":"stream_event","event":{"type":"message_start","message":{"model":"claude-haiku-5-5","id":"msg_…","content":[],"usage":{…}}},"session_id":"a7507e9a-…","parent_tool_use_id":null,"uuid":"912662e6-…","ttft_ms":1103,"thinking_display":"updates","api_message_id":"msg_…"}
{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"pong"}},"session_id":"…","parent_tool_use_id":null,"uuid":"64d1e0fe-…"}
```
Order for one block: `message_start, content_block_start, content_block_delta*, [assistant frame], content_block_stop, message_delta(stop_reason,usage), message_stop`. Note the complete `assistant` frame is interleaved *before* `content_block_stop` [LIVE run3]. `parent_tool_use_id != null` marks subagent traffic [PY query.py:498].

`result` — exactly one per turn [TS sdk.d.ts:6023; LIVE run1]:
```json
{"type":"result","subtype":"success","is_error":false,"result":"pong","stop_reason":"end_turn","terminal_reason":"completed",
 "session_id":"b68de486-…","uuid":"e8a6daea-…","num_turns":1,"duration_ms":1487,"duration_api_ms":2017,"ttft_ms":1457,
 "total_cost_usd":0.003135,"result_index":0,"queued_turn_count":0,"permission_denials":[],"api_error_status":null,
 "usage":{"input_tokens":2,"cache_creation_input_tokens":15040,"cache_read_input_tokens":0,"output_tokens":4,"service_tier":"standard",
          "server_tool_use":{"web_search_requests":0,"web_fetch_requests":0},"iterations":[…]},
 "modelUsage":{"claude-haiku-5-5":{"inputTokens":1175,"outputTokens":19,"cacheReadInputTokens":0,"cacheCreationInputTokens":15040,
   "webSearchRequests":0,"costUSD":0.003135,"contextWindow":1000000,"maxOutputTokens":128000,"canonicalModel":"claude-haiku-5-5","provider":"firstParty"}},
 "model_usage_since_last_result":{"…":"…"},"fast_mode_state":"off","subagent_stats":{"spawned":0,"…":"…"}}
```
- `subtype`: `success | error_during_execution | error_max_turns | error_max_budget_usd | error_max_structured_output_retries` [TS :5960,6023]. API failures arrive as `subtype:"success", is_error:true`, text in `result`, status in `api_error_status` [PY query.py:73-95].
- `total_cost_usd` and `modelUsage` are **cumulative per process/session** (read the latest, don't sum); `usage` is per-turn main loop only [TS :5967,6101; LIVE: resumed session started at 0.0028 not 0].
- Error shape (interrupt) [LIVE run8]: `subtype:"error_during_execution", is_error:true, terminal_reason:"aborted_streaming", errors:["[ede_diagnostic] …"], result:null`. Startup/resume failure [LIVE run13]: `errors:["No conversation found with session ID: …"], num_turns:0, modelUsage:{}`.
- `terminal_reason` values: `completed, max_turns, aborted_streaming, aborted_tools, budget_exhausted, prompt_too_long, api_error, model_error, hook_stopped, tool_deferred, …` [TS sdk.d.ts:10151].
- `structured_output` present with `--json-schema` (+ an injected `StructuredOutput` tool) [LIVE run16].

Other live frames:
```json
{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","resetsAt":1793703600,"rateLimitType":"seven_day","overageStatus":"rejected","isUsingOverage":false,"unifiedWindows":{…}},"uuid":"4f813648-…","session_id":"…"}
{"type":"command_lifecycle","command_uuid":"33fe18b5-…","state":"queued|started|completed","uuid":"d48db82b-…","session_id":"…"}   // only when the user msg had a uuid
{"type":"system","subtype":"status","status":"requesting"|null,"permissionMode":"acceptEdits","uuid":"…","session_id":"…"}
{"type":"system","subtype":"thinking_tokens","estimated_tokens":196,"estimated_tokens_delta":146,"user_message_uuid":"…","session_id":"…","uuid":"…"}
```

### 4.3 Order of a normal turn [LIVE run1/run9]

`session_state_changed(running)` -> `system/init` -> [`status`] -> `rate_limit_event` -> (`stream_event`* | `assistant`*) with `user` tool_results between tool calls -> `result` -> `session_state_changed(idle)`. With a `uuid` on the user message, `command_lifecycle queued/started` precede init and `completed` follows the result. `idle` can precede the next `running` back-to-back when the next prompt is already queued [LIVE run8/run9].

### 4.4 Requests the CLI originates (CLI -> SDK)

`can_use_tool`, `hook_callback`, `mcp_message` (verified live), plus `elicitation`, `request_user_dialog` (typed in TS only; require `onElicitation`/`supportedDialogKinds` opt-in). The SDK handler dispatches on `request.subtype` and must reply exactly once with a `control_response` (or an `error` response) [PY query.py:577-704]. Spawn a task per request: handlers can block for minutes (permission prompts) while the reader keeps draining [PY query.py:377-388]. If the CLI sends `control_cancel_request`, cancel the in-flight handler and **don't** reply [PY :420-426,:690-693; LIVE run15]. A late reply to a cancelled request is silently ignored [LIVE run15].

---

## 5. Permission flow (`--permission-prompt-tool stdio`) [LIVE run9; PY query.py:586-640; TS sdk.d.ts:5038-5118]

CLI -> SDK (note: CLI `request_id` is a bare UUID; optional fields absent unless relevant):
```json
{"type":"control_request","request_id":"da835c66-1295-445a-aa73-b922bd2481e0","request":{
  "subtype":"can_use_tool","tool_name":"WebFetch","display_name":"WebFetch",
  "input":{"url":"https://example.com","prompt":"…"},"description":"https://example.com",
  "permission_suggestions":[{"type":"addRules","destination":"localSettings","rules":[{"toolName":"WebFetch","ruleContent":"domain:example.com"}],"behavior":"allow"}],
  "tool_use_id":"toolu_012XqtRPiefe5zRcYstgEbt2"}}
```
Other optional fields: `blocked_path, decision_reason, decision_reason_type, classifier_approvable, title, agent_id, mcp_server{name,source}, matched_ask_rule, default_to_no, suppress_always_allow_rule, requires_user_interaction` [TS :5038-5118]. Immediately before it: `session_state_changed{state:"requires_action"}`; after the answer: `running` [LIVE].

SDK -> CLI allow:
```json
{"type":"control_response","response":{"subtype":"success","request_id":"76f8e76c-…","response":{"behavior":"allow","updatedInput":{"url":"https://example.com","prompt":"…"}}}}
```
- `updatedInput` is the (possibly rewritten) tool input. Python **always** echoes the original input when the callback gave none [PY :614-617]; omission is typed-optional in TS but unverified live — echo it.
- Optional `updatedPermissions: PermissionUpdate[]` persists rules (usually echo back `permission_suggestions`). Shapes: `{type:"addRules"|"replaceRules"|"removeRules",rules:[{toolName,ruleContent?}],behavior:"allow"|"deny"|"ask",destination}`, `{type:"setMode",mode,destination}`, `{type:"addDirectories"|"removeDirectories",directories,destination}`; `destination` in `userSettings|projectSettings|localSettings|session|cliArg` [TS :2613-2650; PY types.py:145-215].

SDK -> CLI deny:
```json
{"type":"control_response","response":{"subtype":"success","request_id":"da835c66-…","response":{"behavior":"deny","message":"Denied by spike driver","interrupt":false}}}
```
Live effect: the model sees `tool_result{is_error:true,content:"Denied by spike driver"}` and the turn continues [LIVE run9]. `interrupt:true` is documented to abort the turn [PY types.py:267-273] (not exercised live).

Callback failure => reply `{"subtype":"error","request_id":..,"error":"..."}` [PY :696-704]. The SDK `PermissionResult` may also carry `toolUseID`, `decisionClassification` [TS :2594-2605].
Not every tool prompts: read-only Bash like `echo` was auto-approved with no `can_use_tool` even in `default` mode (`permission_decision.source:"config", reason_type:"subcommandResults"`) [LIVE run9_perm_bash_autoapproved.io.log]. `WebFetch` to a new domain does prompt.

---

## 6. SDK (in-process) MCP servers via `mcp_message` [LIVE run10, run11; PY sdk_mcp_bridge.py, query.py:656-675,753-782; TS sdk.d.ts:4953-4963]

**The CLI acts as MCP client; the SDK host is the MCP server, with JSON-RPC 2.0 messages wrapped in control_request/control_response.** No second process, socket, or stdio server.

Registration (either; both verified identical downstream):
- TS style: `initialize.sdkMcpServers:["fleet"]` (and nothing in `--mcp-config`).
- Python style: `--mcp-config '{"mcpServers":{"fleet":{"type":"sdk","name":"fleet"}}}'`, no `sdkMcpServers`.
Tools then appear as `mcp__fleet__<tool>`; use `--allowedTools mcp__fleet__echo` to skip prompts. `system/init.mcp_servers` shows `{"name":"fleet","status":"connected","source":"sdk"}` [LIVE both].

Full captured exchange (TS style, `run10_mcp_ts`):
```json
<< {"type":"control_request","request_id":"4ffacad0-fb7f-4420-8053-168211a0797c","request":{"subtype":"mcp_message","server_name":"fleet","message":{"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"claude-code","title":"Claude Code","version":"2.1.316"}},"jsonrpc":"2.0","id":0}}}
>> {"type":"control_response","response":{"subtype":"success","request_id":"4ffacad0-…","response":{"mcp_response":{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fleet","version":"0.0.1"}}}}}}
<< {"type":"control_request","request_id":"3622bf9b-…","request":{"subtype":"mcp_message","server_name":"fleet","message":{"jsonrpc":"2.0","method":"notifications/initialized"}}}
>> {"type":"control_response","response":{"subtype":"success","request_id":"3622bf9b-…","response":{"mcp_response":{"jsonrpc":"2.0","result":{}}}}}
<< …"message":{"method":"tools/list","jsonrpc":"2.0","id":1}…
>> …"mcp_response":{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"echo","description":"Echo back the given text","inputSchema":{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}}]}}…
<< …"message":{"method":"tools/call","params":{"name":"echo","arguments":{"text":"hello-fleet"},"_meta":{"claudecode/toolUseId":"toolu_011yUY…","progressToken":2}},"jsonrpc":"2.0","id":2}…
>> …"mcp_response":{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"echo:hello-fleet"}]}}…
```
Rules (from source + live):
- Every JSON-RPC message the CLI's MCP client emits (requests **and** notifications) arrives as its own `control_request`; the SDK must answer **every** one. Response envelope payload is `{"mcp_response": <JSON-RPC response>}`. For notifications (no `id`) reply `{"mcp_response":{"jsonrpc":"2.0","result":{}}}` (Python) / `…,"id":0}` (TS) — the content is ignored [PY query.py:664-674; TS sdk.mjs `mcp_response:{jsonrpc:"2.0",result:{},id:0}`; LIVE].
- Unknown server => JSON-RPC error `{code:-32601,"Server 'x' not found"}` inside `mcp_response`; internal failure => `-32603` [PY :765-782]. The SDK-level `control_response` error subtype is for malformed requests only.
- `tools/call` carries `params._meta["claudecode/toolUseId"]` (correlate to the `tool_use` block) and a `progressToken` [LIVE]. The reply `result` is a standard MCP `CallToolResult` (`content[]`, optional `isError`, `structuredContent`); it is surfaced to the model verbatim as `tool_result.content` [LIVE run10].
- Requests are concurrent: parallel tool calls produce interleaved `mcp_message`s with distinct `request_id`s and distinct JSON-RPC `id`s. Route by `request_id`/`id`; never serialize through one lock [INFER; PY bridge keys pending by JSON-RPC id, sdk_mcp_bridge.py:73-100].
- The initial handshake happens **during** `initialize` (TS style) or on first connect (Python style, still before the user message is processed in the live run) [LIVE]. Re-`initialize` may be sent again if the CLI considers a server failed [PY sdk_mcp_bridge.py docstring :1-25].
- Server->CLI traffic (notifications such as `tools/list_changed`) uses the same envelope in the *other* direction: SDK sends `control_request{subtype:"mcp_message",server_name,message}`; CLI acks with empty success. Capability `sdk_mcp_tools_list_changed` is advertised by 2.1.316 [TS :4953; LIVE init.capabilities]. Python does not forward server-initiated traffic (logging/progress/sampling/roots refused) [PY sdk_mcp_bridge.py:103-120,217-247].
- Optional optimisation: send `sdkMcpServerManifests` in `initialize` so the CLI answers its own `initialize` + first `tools/list` locally (zero handshake round trips); response field `sdk_mcp_manifests_parked` reports per-server result. You must still answer all `mcp_message`s [TS :4710-4720,4795]. Not exercised live.
- Per-server `timeout` and per-tool policy (`always_ask|always_deny`) via `sdkMcpServerConfigs`/`mcp_set_servers` [TS :4698-4712].

---

## 7. Hooks [LIVE run14; PY query.py:640-655; TS sdk.d.ts:5447-5470]

Register in `initialize.hooks`; CLI sends:
```json
{"type":"control_request","request_id":"5f1c2973-…","request":{"subtype":"hook_callback","callback_id":"hook_0",
 "input":{"session_id":"…","transcript_path":"/…/.claude/projects/…/<sid>.jsonl","cwd":"…","permission_mode":"default","hook_event_name":"PreToolUse","tool_name":"mcp__fleet__echo","tool_input":{"text":"hi"},"tool_use_id":"toolu_01Qxkm…","mcp_server":{"name":"fleet","source":"sdk"}},"tool_use_id":"toolu_01Qxkm…"}}
```
Reply payload (inside `response`) is the hook JSON output (`{"continue":true}`, `{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"allow"}}`, `async`...). Python renames `async_`->`async`, `continue_`->`continue` [PY query.py:98-113]. `Stop` hook input includes `last_assistant_message` [LIVE]. Events: PreToolUse, PostToolUse, PostToolUseFailure, UserPromptSubmit, Stop, SubagentStop, PreCompact, Notification, SubagentStart, PermissionRequest (+ more in TS) [PY types.py:284-296].

---

## 8. Sessions, multi-turn, interrupt

### 8.1 Session file location [LIVE; PY _internal/sessions.py:104-114,1425-1445]

`<CLAUDE_CONFIG_DIR or ~/.claude>/projects/<sanitized-cwd>/<session-id>.jsonl`. `sanitized-cwd` = every non-`[A-Za-z0-9]` char of the absolute cwd replaced by `-` (`/Users/x/a_b` -> `-Users-x-a-b`); if > 200 chars, truncate to 200 and append `-<base36 32-bit hash>` (CLI uses Bun.hash, SDK `simpleHash`: the SDK falls back to prefix matching; sessions.py:160-176). Observed: `~/.claude/projects/-Users-me-dev-spikes-claude-stream/b68de486-….jsonl`. Subagent transcripts: `<projectDir>/<sessionId>/subagents/agent-*.jsonl`. Entry types seen: `queue-operation, user, assistant, attachment, atis-latch, api-request-shape, api-request-blob, api-request, last-prompt, ai-title, cost-state`; user/assistant entries carry `uuid, parentUuid, sessionId, cwd, version, gitBranch, isSidechain, userType:"external", entrypoint:"sdk-py"`. A one-word chat is **125-180 KB** (the `api-request-blob` entries store the request) — budget disk accordingly. `--no-session-persistence` suppresses it [LIVE: runs 2,4,10-17 wrote none].

### 8.2 Resume / fork [LIVE run6, run7, run13]

- `--resume=<id>`: **same `session_id`**, appends to the same jsonl, cumulative cost continues (`total_cost_usd` 0.0028 on first turn after resume) [LIVE run6]. `system/init.session_id` equals the old id.
- `--resume=<id> --fork-session`: new `session_id` (init + result), new jsonl with the prior history copied (same entry `uuid`s), original untouched [LIVE run7].
- `--session-id=<uuid>` pins a new session's id; with `--resume`/`--continue` only valid together with `--fork-session` [PY types.py:2398-2402]. Unknown resume id: stderr `No conversation found with session ID: <id>`, an error `result`, exit 1 [LIVE run13].
- `--continue` = most recent session in cwd. `--resume-session-at=<entry-uuid>` truncates history at a transcript entry; `--resume-drops-turn=<prompt-uuid>` makes the CLI refuse if anything beyond that turn isn't attributable (error text `Resume rejected by --resume-drops-turn:`) [PY types.py:2605-2650].
- Hazard: two live processes on one session id both append to one file [INFER from live append behaviour]. Take a per-session lock in the daemon.

### 8.3 Multi-turn over one process [LIVE run5, run8, run17]

Yes. One process, N sequential `user` lines; each turn emits `init` ... `result`; context persists ("kumquat" recalled). Mid-turn sends are **queued, not merged**: two prompts sent 30 ms apart produced two turns and two results, in order, with `command_lifecycle` (queued -> started -> completed) per `uuid` [LIVE run17]. `set_model`/`set_permission_mode` apply to subsequent turns and emit `system/status{permissionMode}` [LIVE run5]. `--max-turns` is per turn-run, not per process lifetime [INFER: multi-turn run with `--max-turns 2` completed 2 turns; single-turn runs with 1 never tripped].

### 8.3a Steering a running turn

Does a `user` line written mid-turn reach the running turn? **Yes, by the CLI's own queue; whether it folds in or runs next depends on whether a tool boundary is left.**

- Live [run17_queue, no tools in the turn]: the second prompt gets `command_lifecycle queued` before the first `result`, `started` after it, its own `init`/`assistant`/`result`, and `completed`. The first `result` still said `queued_turn_count: 0` while the second was queued, so that field cannot be used to predict it. `user_message_uuids` of each `result` holds exactly its own message's uuid.
- Documented, not captured live [TS sdk.d.ts `SDKResultSuccess.user_message_uuids`, `SDKAssistantMessage.user_message_uuids`]: "any queued user message folded into the running turn between tool rounds, once taken off the queue"; the first reply frame after a fold carries the folded message's uuid; "several messages sent close together run as one turn". This is the interactive CLI's queued-message behaviour. Folded messages get no turn and no `result` of their own.
- `priority` (`'now' | 'next' | 'later'`) on `SDKUserMessage` is typed but not described beyond "`later` so a running turn cannot reorder them" [sdk.d.ts: the `fix.messages` doc]. Fleet leaves it out, so the CLI places the message as for any prompt.
- `interrupt` takes `cancel_queued: true` [sdk.d.ts `SDKControlInterruptRequest`]: queued uuid-stamped messages are cancelled with a terminal `command_lifecycle cancelled` and listed under `cancelled`; without it they survive the interrupt and run as the next turn.

Fleet's use of it is in ARCHITECTURE ("Steering Claude"). Not verified live: the wire shape of a fold (what frames announce it), and that a message sent while a `can_use_tool` is pending is folded after the tool runs.

### 8.4 Interrupt [LIVE run8, run15]

`{"subtype":"interrupt"}` -> immediate `control_response success {"still_queued":[]}`; the partial `assistant` frame is emitted, a synthetic `user` frame `[Request interrupted by user]`, trailing `stream_event`s (`message_delta.stop_reason:null`, `abandoned_blocks`), then `result{subtype:"error_during_execution",is_error:true,terminal_reason:"aborted_streaming"}`. **The process survives**; the next `user` message runs normally (`terminal_reason:"completed"`). Pending `can_use_tool` requests get a `control_cancel_request`, and the tool_result is the generic rejection text (`"The user doesn't want to proceed with this tool use…"`, `is_error:true`) [LIVE run15]. `cancel_queued:true` also drops queued prompts (capability `interrupt_cancel_queued_v1`). Background subagents are *killed* by interrupt unless `perTaskStopAffordance` was declared in `initialize` [TS :4790-4800].

---

## 9. Live spike index (`SPIKE`, all `--model haiku`, `--setting-sources=`, `--system-prompt ""`, cwd = SPIKE)

macOS has no `timeout(1)`; `drive.py` enforces its own 120 s hard kill (and `--max-turns` 1-3). No file-editing prompts were run; the only tools allowed were `Bash echo` (auto-approved), `WebFetch https://example.com`, and an in-driver MCP `echo`.

| Run | Scenario | Result |
|---|---|---|
| run1_basic | initialize -> user -> result, `--session-id` | OK. init response arrived 0.84 s; result `pong`, $0.003135, exit 0 |
| run2_noinit | user msg only | OK: initialize optional |
| run3_partial | `--include-partial-messages` | stream_event sequence captured |
| run4_close_early | stdin closed right after prompt | turn completes, exit 0 |
| run5_multiturn | 2 turns, `set_permission_mode`, `set_model`, bogus subtype, `--replay-user-messages` | context retained; error response for bogus subtype |
| run6_resume / run7_fork | `--resume=` / `--resume= --fork-session` | same id vs new id |
| run8_interrupt | interrupt mid-stream, then new prompt | process survives |
| run9_perm | `--permission-prompt-tool stdio`, deny then allow | can_use_tool shape captured |
| run10_mcp_ts / run11_mcp_py | in-process MCP echo tool | full handshake + tools/call |
| run12_rss | `ps` RSS | 198,784 KB after initialize; 288,304 KB after first turn; no child processes |
| run13_badresume | unknown resume id | stderr + error result, exit 1 |
| run14_hook | PreToolUse + Stop hook_callback | shapes captured |
| run15_cancel | interrupt with pending can_use_tool | `control_cancel_request` captured; exit 1 |
| run16_flags | hidden/other flags | all accepted |
| run17_queue | 2nd prompt mid-turn | 2 turns, `command_lifecycle` |

Raw captures (trimmed) beyond the samples in section 4/5/6:
```
# run1_basic  (>> = SDK stdin, << = CLI stdout; ms since spawn)
[    9ms] >> {"type":"control_request","request_id":"req_1_deadbeef","request":{"subtype":"initialize","hooks":null}}
[  841ms] << {"type":"control_response","response":{"subtype":"success","request_id":"req_1_deadbeef","response":{"commands":[{"name":"deep-research",…}],"agents":[…],"models":[…],"account":{…},"pid":…,…}}}   (21,361 bytes)
[  843ms] >> {"type":"user","session_id":"","message":{"role":"user","content":"Reply with just the word pong"},"parent_tool_use_id":null}
[  882ms] << {"type":"system","subtype":"session_state_changed","state":"running","sdk_host_only":true,…}
[  932ms] << {"type":"system","subtype":"init",…}            [ 1482ms] << {"type":"rate_limit_event",…}
[ 2349ms] << {"type":"assistant","message":{…"content":[{"type":"text","text":"pong"}]…},…}
[ 2430ms] << {"type":"result","subtype":"success",…"result":"pong"…}
[ 2434ms] << {"type":"system","subtype":"session_state_changed","state":"idle","sdk_host_only":true,…}      [ 2777ms] # exit code 0
# run5_multiturn  (set_*)
>> {"type":"control_request","request_id":"req_2_m","request":{"subtype":"set_permission_mode","mode":"acceptEdits"}}
<< {"type":"control_response","response":{"subtype":"success","request_id":"req_2_m","response":{"mode":"acceptEdits"}}}
>> {"type":"control_request","request_id":"req_3_m","request":{"subtype":"set_model","model":"haiku"}}
<< {"type":"control_response","response":{"subtype":"success","request_id":"req_3_m","response":{"model":"claude-haiku-5-5"}}}
>> {"type":"control_request","request_id":"req_4_m","request":{"subtype":"bogus_subtype"}}
<< {"type":"control_response","response":{"subtype":"error","request_id":"req_4_m","error":"Unsupported control request subtype: bogus_subtype"}}
# run5 replay echo
<< {"type":"user","message":{"role":"user","content":"Remember the secret word: kumquat. Reply with just OK"},"session_id":"69d2917c-…","parent_tool_use_id":null,"uuid":"3a113940-…","timestamp":"…","isReplay":true}
# run8_interrupt
>> {"type":"control_request","request_id":"req_2_i","request":{"subtype":"interrupt"}}
<< {"type":"control_response","response":{"subtype":"success","request_id":"req_2_i","response":{"still_queued":[]}}}
<< {"type":"user","message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]},"parent_tool_use_id":null,"session_id":"224d3263-…","uuid":"9de38b79-…"}
<< {"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming",…}
# run15_cancel
<< {"type":"control_request","request_id":"ffd23d22-1b85-4f17-b947-ca77f5cb3947","request":{"subtype":"can_use_tool",…}}
>> {"type":"control_request","request_id":"req_2_c","request":{"subtype":"interrupt"}}
<< {"type":"control_cancel_request","request_id":"ffd23d22-1b85-4f17-b947-ca77f5cb3947"}
# run14_hook (Stop)
<< {"type":"control_request","request_id":"f250833c-…","request":{"subtype":"hook_callback","callback_id":"hook_1","input":{…,"hook_event_name":"Stop","stop_hook_active":false,"last_assistant_message":"echo:hi","background_tasks":[],"session_crons":[]},"tool_use_id":"0aaf2588-…"}}
```
Caveat: `*.stdout.ndjson` contain the account email/org in the `initialize` response. Scrub before committing `SPIKE` anywhere shared.

---

## 10. Scale notes

- **Memory**: one `claude` = one ~310 MB single-file native binary (manifest.json size 310,114,176 B on darwin-arm64) running as one OS process, no helper children (`pgrep -P` empty) [LIVE run12]. RSS 199 MB at `initialize`, 288 MB after one turn (macOS `ps rss`, includes shared text). TS docs say a parked spare "holds roughly 230–260 MB" [TS sdk.d.ts:2842-2870]. 1,000 live sessions => ~250-300 GB. Plan for **process-per-active-turn**, not per-session: idle sessions should be evicted (close stdin => exit 0 in ~0.3 s) and re-hydrated with `--resume=<id>` (same session id, same jsonl) [LIVE]. Linux PSS should be measured (shared pages across processes of one binary will lower real cost) — not done here.
- **Startup latency**: spawn -> `initialize` response 0.35-0.9 s; first `system/init` ~40 ms after the first user message [LIVE]. The TS SDK hides this with `prewarm()`/`SpareProcess.claim()` (hidden `--await-claim`): a parked process that already did auth/tools/MCP and is bound to cwd/model later [TS sdk.d.ts:2842-2885; sdk.mjs `"await-claim":null`]. Worth a spike (not done).
- **Disk**: 125-180 KB transcript per trivial session; large for thousands of sessions. `--no-session-persistence` for throwaway work; otherwise plan retention.
- **Cost of re-hydration**: resumed context is re-sent; prompt-cache TTL (observed `ephemeral_1h` creation) decides whether a resume is cheap [LIVE usage fields].
- **Control-plane concurrency**: one task per inbound `control_request`; keep the stdout reader non-blocking [PY query.py:377-388].
- **Backpressure**: if you stop reading stdout the child blocks on write; Python uses a bounded 100-message queue [PY query.py:231]. Use a bounded per-session channel and a policy for slow consumers (drop `stream_event`, never drop `control_request`/`result`).

---

## 11. Recommendations for fleet-rs

1. **Process model**: `tokio::process::Command` per active session; `stdin`/`stdout` piped, `stderr` piped to a ring buffer (log tail on failure). Set `kill_on_drop(true)` and a process group so crashes don't orphan `claude`. Shutdown ladder identical to PY: drop stdin -> wait 5 s -> SIGTERM -> 5 s -> SIGKILL.
2. **Always pass**: `--output-format stream-json --verbose --input-format stream-json --permission-prompt-tool stdio` and env `CLAUDE_CODE_ENTRYPOINT=fleet-rs` (or `sdk-ts` if entrypoint gating is a concern — untested), `CLAUDE_CODE_SDK_READS_SESSION_STATE=1`, remove `CLAUDECODE`. Choose `--session-id=<uuid>` (new) or `--resume=<uuid>` (+`--fork-session`). Pass `--include-partial-messages` only for UIs that need token streaming (it multiplies line volume).
3. **Decide the system-prompt policy explicitly**: SDK default is the *empty* prompt. Omit `--system-prompt` for Claude Code's stock behaviour.
4. **Reader**: `LinesCodec::new()` is unbounded (a hostile or runaway line can OOM the daemon) and `new_with_max_length` turns an oversize line into a hard error; prefer `BufReader::read_until(b'\n')` into a reusable `Vec<u8>` with an explicit, generous cap (>= 64 MiB, configurable; the 1 MiB Python default is too small), treat overflow as session-fatal, skip lines not starting with `{`, tolerate `\r`.
5. **Parsing at scale**: do a cheap 2-field peek (`#[derive(Deserialize)] struct Peek<'a>{ r#type:&'a str, subtype:Option<&'a str>, request_id:Option<&'a str> }`, ignoring other fields; key order is not stable) then deserialize into a typed variant. Keep volatile/huge parts (`message`, `usage`, `modelUsage`, `tool_use_result`, `init.slash_commands`, `commands`) as `Box<serde_json::value::RawValue>` or `Value`, and add `#[serde(flatten)] extra: Map` / `#[serde(default)]` everywhere: the CLI adds fields almost weekly (e.g. `command_lifecycle` isn't in the typed union). Never `deny_unknown_fields` on stdout types.
6. **Typed outbound** (strict, `skip_serializing_if = "Option::is_none"`): `UserMessage{type:"user",session_id:String,message:{role,content},parent_tool_use_id:Option<String>,uuid:Option<Uuid>,priority:Option<..>}`, `ControlRequest{type,request_id,request: tag="subtype" enum}`, `ControlResponse{type,response: tag="subtype" enum{success{request_id,response:Option<Value>}, error{request_id,error}}}`. Enum tags: `rename_all="snake_case"` for subtypes except camelCase fields (`serverName`, `hookCallbackIds`, `sdkMcpServers`, `updatedInput`, `updatedPermissions`).
7. **Correlation**: maintain `HashMap<request_id, oneshot::Sender<ControlResult>>` per session for SDK-originated requests, and `HashMap<request_id, AbortHandle>` for CLI-originated ones so `control_cancel_request` aborts the handler. Generate `req_{n}_{hex8}` ids.
8. **Daemon-hosted MCP tools (the big win)**: implement `mcp_message` once in the daemon: a `tower`-style `McpServer` trait (`initialize`, `tools/list`, `tools/call`, `ping`) keyed by `server_name`, reply `{mcp_response: …}`; answer notifications with `{"jsonrpc":"2.0","result":{}}`; unknown server => JSON-RPC `-32601`. Register with `initialize.sdkMcpServers=[...]` (TS style: no `--mcp-config` needed, so argv stays tiny) and ship `sdkMcpServerManifests` to skip handshake round trips once measured. One shared tool backend can serve thousands of sessions; per-session identity comes from the connection you received the request on, not from the payload — **the payload has no session id**, so route by owning session task. Use `--allowedTools mcp__<server>__<tool>` (or `can_use_tool`) for approval. Consider `sdkMcpServerConfigs[server].timeout` for long tools.
9. **Permissions**: centralise `can_use_tool` into a policy engine; always echo `updatedInput`; return `updatedPermissions` from `permission_suggestions` for "always allow". Persisting rules writes `localSettings` under the session cwd — scope `--setting-sources=` and cwd per tenant to avoid cross-talk.
10. **Turn state machine**: drive from `session_state_changed` (`running/idle/requires_action`) + `result`, not from `result` alone (held-back results, background agents). Treat `result.is_error` + `terminal_reason` as the error taxonomy; `subtype:"success"` with `is_error:true` = API failure. Cost: read latest cumulative `total_cost_usd`/`modelUsage`, don't sum.
11. **Idle eviction + resume**: close stdin on idle (exit 0), persist `{session_id, cwd, config_dir}`, re-spawn with `--resume`. Verify the jsonl exists first (stderr `No conversation found…`, exit 1 otherwise). Hold a per-session mutex across spawn/resume.
12. **Warm pool**: prototype `--await-claim` spares (TS `prewarm`) to cut the 0.4-0.9 s startup; document the argv/stdin protocol used by `sdk.mjs` `prewarm()` before relying on it (not captured here).
13. **Pin versions**: gate on `system/init.claude_code_version` and `capabilities[]` (e.g. `interrupt_receipt_v1`, `sdk_mcp_manifests`) rather than version strings. Run a golden-file test suite from `SPIKE/*.stdout.ndjson` (scrub PII) for the serde types.
14. **Security**: never forward raw `initialize` responses to clients (account email/org); `hook_callback.input.transcript_path` and `init.memory_paths` leak host paths.

## 12. Not verified / open questions

- `deny` with `interrupt:true`; omission of `updatedInput` on allow; `updatedPermissions` persistence behaviour.
- `initialize.appendSystemPrompt` / `systemPrompt` actually changing the prompt (accepted only).
- `sdkMcpServerManifests` handshake skipping; `mcp_set_servers`; server-initiated `mcp_message` (client->CLI direction).
- `--await-claim` / `--await-initialize` spare-process protocol.
- `elicitation` and `request_user_dialog` flows; `keep_alive` frames (none seen in 17 runs).
- Linux RSS/PSS, behaviour with >1 MiB stdout lines, behaviour when stdout is not drained, concurrent resume of one session.
- `CLAUDE_CODE_ENTRYPOINT` values other than `sdk-py` (is anything gated on it?).

## 13. Live plugin and skill changes (`reload_plugins`; verified live, 2.1.316)

Probed with a scratch driver (`claude --output-format stream-json --input-format stream-json --setting-sources= --strict-mcp-config --model haiku --plugin-dir <dir>`), `initialize`, then control requests, no model turn needed to see the effect. All results from the control responses (`commands`, `plugins`, `error_count`) and `system/commands_changed`:

- `control_request {subtype:"reload_plugins"}` **re-reads every `--plugin-dir` from disk**. Deleting `skills/<n>` from a loaded plugin directory removes `<plugin>:<n>` from `commands` (and from the `reload_skills` list) and emits `system/commands_changed`. Deleting a whole plugin directory drops the plugin (`error_count: 1`, a path-not-found entry in `plugin_errors`, no failure).
- **`add_plugins: [{type:"local", path}]` loads another directory live** (it joins the session "as one more `--plugin-dir`"). Plugins already loaded stay; `add_plugins` can never remove one. `--await-initialize` and `initialize.plugins[]` are only needed to *launch* with plugins over stdin; they are not needed for a live reload (not used by fleet).
- **A `--plugin-dir` that is a symlink is followed on every reload**: re-pointing the link (create a sibling symlink, `rename` over it) switches the plugin to another directory's content (alpha-only, beta-only, both); unlinking removes it; re-linking the same path brings it back without `add_plugins`. The link target may be a read-only directory. This is what lets fleet keep plugin roots immutable and content-addressed while still switching them live: the session's launch paths are links in a per-session *link farm* (`$FLEET_HOME/plugins/live/<digest>/<plugin>`), and a switched-off plugin is re-pointed at an empty stub root rather than unlinked.
- End to end (`crates/fleet-daemon/tests/live_plugins.rs`, haiku, Skill tool only): a skill whose body tells the model to answer with a codeword answers when on and is unavailable when off, across skill swaps applied between turns without a restart.
- Not switchable live: plugin-declared MCP servers (fleet runs them via `--mcp-config` at launch; `mcp_set_servers` exists but is not used), so a change of the *set* of MCP servers restarts the process with `--resume`.

## 14. The command list (`/` menu; verified live, 2.1.316)

Four messages carry the list of skills and commands (`crates/fleet-harness-claude/src/commands.rs`):

- **`initialize` answer** `response.commands[]` = `{name, description, argumentHint, aliases?, builtin?}`: arrives before the first turn, so a session has its menu before it has a turn. Live (no `--setting-sources=` isolation, haiku): **58 entries, every one described, 24 with an `argumentHint`**. Bundled skills are in this list too (`builtin: true`) and **nothing in an entry says whether it is a skill**. Names are bare (`compact`, plugin members `plugin:member`); `aliases` (`code-review` has `review`) are not entries of their own. The same answer carries the account: take `commands` and drop the rest unread.
- **`system/init`** (every turn) `slash_commands: [names]` (same names as `commands`, bare) and `skills: [names]` (22 of the 58, a subset), so **a skill is known only from the first turn's `init`**; later inits repeat it. `terminal_slash_commands` (`doctor`, `color`, `focus`, `reload-plugins` in the capture) are the ones bound to a terminal; the adapter keeps them, like Canopy. A few entries are internal (`__remote-workflow`, `workflow-launch-exec`).
- **`system/commands_changed`** `{commands: SlashCommand[]}` (`SDKCommandsChangedMessage`): the full new list, same entry shape. The payload is taken from the SDK types; a live emission with a populated list was not captured (the `reload_plugins` probe in section 13 saw the message, not its body).
- **`reload_plugins` answer** `commands: SlashCommand[]` (with `agents`, `plugins`, `mcpServers`, `error_count`): the list after the switch, available as soon as the control request returns, without a turn.

The adapter reports a `CommandReport` for each, only when it differs from the last one it reported.
