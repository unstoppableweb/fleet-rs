# Questions from agents: Claude `AskUserQuestion`, Codex `requestUserInput` and async questions

How the two harnesses ask the person questions, what fleet verified against the
installed CLIs, and what Canopy does. The design that follows from it is in
ARCHITECTURE §3 ("Questions") and §4 (wire compatibility); the code is
`fleet_core::question`, `fleet-harness-claude/src/ask.rs`,
`fleet-harness-codex/src/mapping.rs` (`user_input_questions`, `async_questions`)
and the session actor's `PendingApproval`.

## Claude Code (`claude` 2.1.316)

**Contract** (`references/claude-agent-sdk-ts/package/sdk-tools.d.ts`:
`AskUserQuestionInput` ~1139, `AskUserQuestionOutput` ~3806; `sdk.d.ts` ~6304
for the capability):

- Input: `questions` (1-4) of `{question, header (a ≤12-char chip), options
  (2-4) of {label, description, preview?}, multiSelect}`. "Other" is not an
  option: the client offers it.
- The answering client allows the call with `updatedInput` = the original input
  plus `answers: {<question text>: <answer>}` (picks of a multi-select joined
  with `", "`) and optionally `annotations: {<question text>: {preview?, notes?,
  unanswered?}}`.
- `unanswered` (`skipped`, `replied_in_chat`, `dismissed`) may only be sent to a
  CLI whose `system/init` lists `ask_user_question_unanswered_v1` in
  `capabilities`: "an older CLI on a strict host refuses the whole answer". The
  model never sees it; it reads the text in `answers`.

**Probe** (stream-json, `--permission-prompt-tool stdio`, `--setting-sources=`,
`--strict-mcp-config`, `--no-session-persistence`, haiku, a scratch cwd; nothing
written to `~/.claude`). Scripts kept out of the tree; their outputs are the
fixtures `crates/fleet-harness-claude/tests/fixtures/ask_{single,multi}_*.ndjson`
(scrubbed: ids replaced, `rate_limit_event` lines and account fields dropped).

1. `AskUserQuestion` arrives as an ordinary `can_use_tool` control request with
   the input above, **also in `--permission-mode` full access** (the owner's
   screenshot of fleet before this change shows it in Full access).
2. Allowing with `updatedInput` + `answers` + `annotations.notes` works. The
   tool result the model reads:
   `The user answered: "Which planet is closest to the Sun?"="Mercury", "Which
   colors do you like?"="Red, Blue" notes: blue most of all. Read the answers
   carefully ...` (a single question: `Your questions have been answered:
   "..."="Mercury". You can now continue with these answers in mind.`), and
   `tool_use_result` echoes `answers` and `annotations`.
3. `annotations[q].unanswered = "skipped"` with `answers[q] = "(skipped)"` is
   accepted; the model reads `"(skipped)"`.
4. `system/init.capabilities` of 2.1.316 lists `ask_user_question_unanswered_v1`
   (with `interrupt_receipt_v1`, `sdk_mcp_tools_list_changed`, ...).
5. `--disallowedTools=AskUserQuestion` removes the tool from `init.tools`
   (checked, then not used: the owner chose the native tool).

**Decision.** Fleet answers the native tool through the permission path it
already owns: no injected replacement and nothing disabled. A question input
fleet cannot key (no questions, two with the same text) stays an ordinary tool
permission. Claude itself caps a call at 4 questions; fleet's types do not.

## Codex (`codex-cli` 0.164.0, app-server)

**Blocking: `item/tool/requestUserInput`** (schema
`references/codex-app-server-schema/ToolRequestUserInputParams.json`,
`...Response.json`; both "EXPERIMENTAL"). Params: `{threadId, turnId, itemId,
isBlocking, questions: [{id, header, question, isOther, isSecret, options:
[{label, description}] | null}]}`. Response: `{answers: {<id>: {answers:
[string]}}}`.

Probe (`codex app-server` with an isolated `CODEX_HOME` holding a copy of the
auth file, `approvalPolicy: never`, read-only sandbox, `gpt-6-luna`, ephemeral
thread):

- In the **default** collaboration mode the model has no such tool: asked to
  use it, it answered `NO_TOOL`.
- In **plan** collaboration mode (`collaborationMode: {mode: plan, settings:
  {model, reasoning_effort}}` on `turn/start`) it asks. Codex refuses a call
  whose questions have no options (`request_user_input requires non-empty
  options for every question`, logged by `codex_core::tools::router`), so a
  free-text question comes as one option (`Enter a name: Provide a name in free
  text`) with `isOther: true`.
- The request carries no thread item of its own (no `item/started`), so fleet
  records one (`request_user_input` tool call) for the transcript.
- Answers reach the model as given: answering both questions with `["Mercury"]`
  made it repeat `Mercury` twice.

Fleet's plan mode for Codex now runs as Canopy's does: plan-mode turns carry Canopy's
`developer_instructions` (rebranded), which tell the model to use
`request_user_input` when clarification would materially improve the plan
(`references/canopy/packages/desktop-shared/src/codex-plan-mode.ts`), and the
first turn after plan mode sends `mode: default` with the default-mode
instructions. Before that change fleet sent plan mode without them, so its
Codex sessions asked less often than Canopy's.

**Async: agent messages with questions.** `AgentMessageThreadItem` has
`delivery: "async" | null` and `questions: AsyncUserInputQuestion[] | null`,
each `{title, options?: string[]}`; the message `text` already holds the
questions for clients without question controls. The turn goes on. Canopy
(`apps/desktop-app/src/main/services/chat-state-service.ts` ~7490) turns each
into a pending question with `delivery: 'async'`, `allowOther: true`, no
multi-select, and sends the answer as ordinary user input (steered when it can,
else queued; `packages/desktop-shared/src/chat-input-delivery.ts`); dismissing
sends nothing; settled records are kept so a replay never reopens them. Fleet
does the same, with no queue (the daemon never queues a message): a running
turn that cannot be steered refuses the answer with the reason. Not recorded
live: no prompt made 0.164 produce one; the fixture
`crates/fleet-harness-codex/tests/fixtures/async_questions.json` follows the
schema.

## Canopy (reference only)

Canopy disables Claude's native tool (`disallowedTools: ['AskUserQuestion']`,
`apps/desktop-app/src/main/agents/claude-session.ts` ~4573) and serves its own
MCP tool `mcp__canopy__AskUserQuestion` with no question cap and form controls
(`canopy-tools/definitions.ts` ~239). Fleet does not (owner's decision): the
native tool carries answers faithfully, fleet already owns the permission path,
and an injected tool would exist only where delegation tools are injected. The
UI (`apps/web/src/components/portal/use-portal-ask-user-question-interaction.ts`,
`apps/web/src/lib/portal/ask-user-question-drafts.ts`) keeps per-question
drafts, which fleet's stepper adopts.
