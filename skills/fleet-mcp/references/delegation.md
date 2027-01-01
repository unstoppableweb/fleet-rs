# Delegation and session tools

The daemon injects eleven base tools into every session it runs (when `[daemon] delegation`
is on, the default). Agents use them to delegate work, read results, exchange messages,
and read token usage. Management MCP exposes separate tools. Some names occur on both
surfaces, including `fleet_sessions` and `fleet_session_usage`.
Claude shows session tools as `mcp__fleet__fleet_delegate` and so on.
Use the bare name in the tool call.

With `ext-host`, a full-access Claude session can also list approved extension tools at open.
One `declared` approval for the checklist covers its tools and the session panel.

- Call `ext_checklist__add` with `{"text":"Check the build"}` to add an item to the session's saved list.
- Call `ext_checklist__list` with `{}` to read open items and the last 20 finished items.
  The person can press Done in the panel. Check the list if an add has no clear result.
- Call `ext_probe__read` with `{}` to read zero. The probe's data is temporary.

Fleet checks approval on each call.
After a mode reduction, new lists omit these tools until a fresh process starts with full access.
After approval, withdrawal or an update, Fleet refreshes the list before the next ordinary turn.
Background work or active delegates can delay the restart. A visible name does not give access.
A pending or withdrawn approval does not permit a call. Do not repeat a call that may have run.

The connection supplies the caller's identity. Delegation actions affect only the
caller's delegates and descendants. Discovery, peer messages and usage reads use
the scopes below.
Session rows include the `labels` map. The map is `{}` when the session has no labels.

`fleet_delegate` uses the current project extension approvals when the child
gets a slot. It does not copy the parent's own approvals. Only an effective
plugin can use an approval. A resumed child keeps its own snapshot. Delegation
cannot grant consent or change an extension mode.

| Tool | Use it to |
|---|---|
| `fleet_delegate` | start a background agent session on a task |
| `fleet_delegate_output` | read a delegate's status and answer (paged) |
| `fleet_delegates` | list your delegates (or a descendant's) |
| `fleet_delegate_message` | give a delegate a follow-up task, or steer its current run |
| `fleet_delegate_stop` | stop a delegate (and optionally everything beneath it) |
| `fleet_send_message` | tell a peer session in your project something |
| `fleet_sessions` | discover sessions in your project (not the management tool of the same name) |
| `fleet_get_base_branch` | inspect this session's tracked and effective worktree base |
| `fleet_set_base_branch` | set or clear this session's tracked worktree base |
| `fleet_session_usage` | read native token totals and a bounded page of turn reports |
| `fleet_send_focused_response` | show the person a focused response (what they see in Focus Mode) |

## The flow: spawn, do not poll, read

1. `fleet_delegate {prompt?, prompt_file?, expect_prompt_sha256?, description?,
   harness?, model?, reasoning_effort?, worktree?,
   permission_mode?, if_busy?}` returns at once with `{ok, delegate, title, generation, depth,
   prompt_sha256, prompt_bytes, harness, model?, reasoning_effort?, permission_mode,
   permission_note?, status, phase, settings_provisional?, note}`. Save `delegate`.
   When it cannot start yet, `status` is `queued` with `waiting_on` (`max_tree_concurrency`
   or `max_live_sessions`), `queue_position` and `limit`: it starts by itself, in order.
   When `phase` is `queued` or `starting`, `settings_provisional: true` marks the
   model and effort from the plan. A `running` reply omits this flag.
2. **Do not poll and do not wait in a loop.** When the delegate finishes, a short completion
   notice arrives in your conversation as a new message (several finishing together are
   batched into one, after about 0.75 s of quiet and at most 2.5 s). You may end your turn
   after starting delegates; the notice wakes you. A parked top-level session is not woken
   for a notice: it is held and delivered with the next turn a person starts. While your
   turn runs, a notice normally waits for it to end. Codex's native `collab_wait`
   is disabled by default and cannot wait for Fleet delegates. If an older session
   or an override leaves a turn in that wait, Fleet steers the notice into the
   turn, headed `[delegate update]`.
   If your session cannot accept steering, end your turn after launching delegates so Fleet can deliver their completion notices.
   Each notice ends with how many of your delegates are still running. If the count is
   zero, you can use `fleet_delegates` and `fleet_delegate_output` to inspect any results
   outside the notice instead of waiting for active delegates.
3. On a notice, `fleet_delegate_output {delegate}` returns the status and the final answer.
   While it is still running you get the status and a short preview of what it has written
   so far, not a result. A `transcript_notice` on either response means earlier transcript
   items may be missing. Reading never changes the delegate.
4. For a follow-up, `fleet_delegate_message {delegate, message}`: the delegate keeps its
   conversation, so you can refer to earlier work. If it is idle a new run (generation 2,
   3, ...) starts at once and ends with a new notice; if it is working the message waits,
   and then continues the run if that is still open, else it starts the next run. If the
   run fails or is stopped first, the message is not sent, and a notice says so. After a daemon restart the notice
   says which delegates were interrupted (`status: stopped`, `reason: daemon_restarted`):
   their sessions are kept. The notice says what to do for each of them. When a later run
   of it exists, look at that run in `fleet_delegates` first: it can work, have finished or have
   failed. When Fleet may continue it by itself, send it no message now, because a second
   message can start one more run. Look at `fleet_delegates` before you end your turn. When it
   still shows the delegate as stopped, or when the notice tells you to,
   `fleet_delegate_message` continues it where it stopped.
   While Fleet itself must still continue the delegate, the message is refused with a `conflict`
   that sent nothing: send it again in a minute. When the delegate has its run again, the usual
   rules for a run apply. If that run still waits in the queue of the tree, a `conflict` refuses
   the message: send it again when the run starts.
   `daemon_restarted_waiting` means that the delegate waited for its own delegates: they go
   on, and their reports come first in the turn that your message starts.
   `daemon_restarted_again` means that two restarts cut its work: send it a message to
   continue it. In `fleet_delegate_output`, `daemon_restarted_left` means that the restart cut
   the run at a moment that Fleet does not continue by itself, for example a crash before the
   agent showed a turn, or an open usage limit of the delegate. After the limit Fleet can continue
   the older work of that delegate by itself, and no notice tells you of that. The notice of the
   cut run starts your turn if you were idle. Read what it did, and send it a message to continue it
   if its session is kept. In rare cases, after an error at the start of
   Fleet, such a notice can come for a run that went on: look at `fleet_delegates` first.
   A word that ends with `_unsent` (`daemon_restarted_unsent`, `daemon_restarted_again_unsent`,
   `daemon_restarted_waiting_unsent`, `daemon_restarted_left_unsent`) means the same as without that
   end, and that the delegate did not get the follow-ups that still waited for it (one or more).
   Fleet does not keep their text. One sentence is for all of them, also for those of another sender.
   If Fleet continues the delegate, the result of that run is about the old task and does not answer
   a follow-up: after that run, send each of them again if you still need it. Else send them again now.
   The notice does not name lost follow-ups if the delegate did not start, if its session has ended,
   if its run ended as `failed`, if more than 32 reports came together and the loss is among those
   that the notice does not show, if Fleet crashed while it gave you the notice, if the start after a
   crash could not confirm that the program of the delegate had ended, or if the delegate is not
   your own.
   Then look for the `followup_requires_new_request` notice.
   When a restarted delegate's session has ended (for example, an agent that
   cannot resume), the notice says so and you cannot continue it with
   `fleet_delegate_message`. If you were idle and Fleet could not continue a delegate, its
   notice starts your turn. When the notice says that a delegate did not start, it never
   got its task: start it again with `fleet_delegate`. `fleet_sessions {"scope": "children", "interrupted": true}` shows
   the reason as `resume_error`.
5. `fleet_delegate_stop {delegate}` when you no longer need it.

Real output, for orientation:

```
fleet_delegate         -> {"ok":true,"delegate":"ses_...","title":"haiku","generation":1,"depth":1,
                           "harness":"fake","permission_mode":"ask","status":"running","phase":"running", ...}
fleet_delegate_output  -> {"ok":true,"delegate":"ses_...","status":"completed","phase":"idle",
                           "generation":1,"result_available":true,"result_generation":1,
                           "result_status":"completed",
                           "answer":{"text":"...","offset":0,"bytes":19,"total_bytes":19,"truncated":false}}
fleet_delegate_message -> {"ok":true,"delegate":"ses_...","generation":2,"status":"running",
                           "phase":"starting","delivery":"starting"}
fleet_delegate_stop    -> {"ok":true,"delegate":"ses_...","stopped":true,"scope":"tree","was_queued":false}
fleet_send_message     -> {"ok":true,"accepted":true,"to":"ses_...","delivery":"started_turn"}
errors                 -> {"ok":false,"error":{"code":"invalid_request","message":"...","retryable":false}}
```

## Arguments

`fleet_delegate`
- Supply exactly one of `prompt` (alias `message`) or `prompt_file`. The delegate starts
  with an **empty conversation**. Include the goal, paths, constraints and expected report.
  For both sources, the child transcript, live item events and answer excerpt can show the prompt.
  Fleet trims inline text. The limit for either source is `max_prompt_bytes` (default 64 KiB).
- `prompt_file`: absolute path to a regular file in your checkout or the daemon's temp folder.
  The daemon uses `TMPDIR` or the system default. A directory-only session uses its
  innermost attached checkout. Fleet refuses file prompts from directory-only sessions
  inside an owned checkout. Without a checkout, use only the temp folder.
  The reference policy applies inside your own Fleet worktree.
  The checkout root must be canonical. Only the temp root permits an alias: Fleet accepts
  its canonical path but can refuse an alias for a canonical root. Use nonblank UTF-8. Fleet sends
  file text to the adapter without reference expansion. Only file prompts preserve all
  bytes, including CRLF. Do not use `..`, links, other checkouts, protected stores or
  Fleet state outside your checkout. A file error returns
  `invalid_request` with `prompt_file_unreadable`.
- `expect_prompt_sha256`: 64 hex digits in either case. Fleet checks the file bytes or
  trimmed inline text. A mismatch returns `invalid_request` with `prompt_sha256_mismatch`.
  Neither error starts a delegate. Each receipt gives the SHA-256 digest (`prompt_sha256`)
  and byte count (`prompt_bytes`) of the file bytes or the trimmed inline text as
  submitted, before reference expansion.
- `description` (aliases `task_name`, `title`, `name`): label, at most 80 characters, shown in
  notices and the UI. For a missing or blank label, Fleet uses the first nonblank line
  of an inline prompt. For a file, it uses `prompt file ` plus the first 12 hex digits
  of `prompt_sha256`, never the file text.
- `harness`: `claude`, `codex`, `acp`, `fake`. Omit for your own family. `agent`: an agent
  within the family (an ACP id). `model`: omit to inherit yours when the family is the same.
  A delegate inherits the parent's endpoint only within the same family and only when the
  child can use its API. Otherwise the child's own endpoint default applies.
  Exception: an explicit native choice on any ancestor keeps Antigravity
  descendants native, regardless of the ancestor's harness. A legacy ancestor
  with no endpoint and no recorded choice also keeps them native. Fleet checks
  this again at driver open, including queued starts and cold reopens after a
  resume, follow-up, or daemon restart. `fleet_delegate` has no endpoint
  selection argument. If you supply an `endpoint` for a delegate that inherits
  this opt-out, the broker refuses it with `invalid_request`. This also applies
  if the delegate waits in a queue and no proxy endpoint resolves.
  Fleet refuses to reopen a cold delegate with a conflicting proxy route.
  Start a new delegate instead. A later ancestor opt-out does not move live
  descendants: they keep their route until they end or the person stops them.
  Setting `[antigravity] account_proxy` is the user's daemon-wide opt-in. A root
  session an agent creates outside the delegation tree uses that default.
  An Antigravity delegate on a different route does not inherit the parent's
  model or effort. If it switches to native while queued, Fleet drops inherited
  proxy model and effort settings. It keeps explicit settings, including queued
  edits, and uses native defaults for omitted settings.
- `reasoning_effort` (aliases `effort`, `thinking_effort`): the delegate's thinking effort.
  Levels depend on the agent and model: Claude takes `low`, `medium`, `high`, `xhigh`, `max`;
  Codex and ACP agents list theirs per model (commonly `low`, `medium`, `high`). Omit it
  to inherit yours when the delegate runs on your own agent **and** your model (naming
  your own model counts), else the model's default. A level the agent or model does not
  accept fails at once with `invalid_request`, which names the accepted levels, before
  anything is created. The start reply with `phase: running` shows the effective `model`
  and `reasoning_effort` (absent = the agent's default). `fleet_delegates` rows and
  `fleet_delegate_output` include `settings_provisional: true` while the session
  is starting. After it opens, they report the effective settings.
  The management tool `fleet_harnesses` lists the levels, but session tools
  cannot call it: use the values above, or read them from the error.
- `worktree`: `inherit` (default; shares your checkout, so concurrent edits can collide),
  `new` (a fresh worktree of your project on its own branch; use it for edits that could
  collide), `none` (your working directory, not bound to a worktree; a cwd inside a
  fleet-owned checkout still holds it, so it is not recycled under you), or a worktree id.
  Your own worktree id acts like `inherit`. Any other id must name a worktree in your project
  that **Fleet created**, never an attached checkout. `base_ref` applies to `new` and `reuse`.
  `reuse` takes over a finished, recycled worktree of your project with its build output, on a
  fresh branch; it falls back to `new` when none is recyclable. See "Reusing a finished worktree".
- `permission_mode`: `plan`, `ask`, `accept_edits`, `full_access`. Defaults to the highest
  supported mode within yours. Naming another existing worktree caps both explicit and
  inherited modes at `ask`; `plan` stays `plan`. Check the returned `permission_mode`.
  A `permission_note` explains a reduction. If the agent supports neither `ask` nor `plan`,
  the call fails with `capability_unavailable`.
- `if_busy`: `queue` (default) or `reject`.

`fleet_delegate_output`: `delegate`* (aliases `delegate_id`, `id`), `generation` (default the
latest finished run), `offset` (byte position; use `next_offset`), `limit` (4 to 65536 bytes).
If `answer.truncated` is true, call again with `offset` = `next_offset`. Each generation keeps
its own result. A failed or stopped run includes `reason` and any partial answer.
After a failed run, `answer` is the last complete answer of the delegate, if the last turn that
ended gave one. `note` says so, and that it may be not final or that a later turn can be without an
answer: look at the transcript of the delegate before you use the answer or start the work again.
After `Fleet lost the start or the end of its last turn`, `answer` is the last complete answer that
Fleet knows. The last turn can have done more: look at the transcript of the delegate before you
start the work again. Fleet does not start it again.
Retired queued work is shown as `stopped` in both the list and the output. It has no result and no
completion notice. If a restart ends a new delegate that waits in the queue, a completion
notice says that it did not start (see step 4).
When a queued delegate cannot start, the output shows `failed` and the `reason`. You also get
one line that says so, in the same way as a completion notice: you can end your turn and wait.

`fleet_delegates`: `under` (list a descendant's delegates), `status` (`all`, `active`, or `delivery`),
`limit` (1-50, default 20), `cursor` (the previous `next_cursor`). To inspect outcomes,
use `status: "delivery"`. Read the `delivery` rows and follow `next_cursor`. Each row
names the parent, child, and exact generation, including older reports omitted from a notice.
Outcomes are `report_unread`, `report_accepted`, `delivery_unknown`, `requires_new_request`,
`delivery_unresolved`, or `storage_error`. Unread includes held reports. Accepted means the
report is stored on a turn, not necessarily read by the agent. Use the row's `child` and
`generation` with `fleet_delegate_output` to read that result.
A storage error means no settlement report committed for that generation. Fleet can add a report to a running turn. If that turn ends and
Fleet has no proof that the agent read the report, it stays unread and comes one more time, in a
later turn, after the line `This result may have reached you before`. An accepted report does not
come again. `delivery_unresolved` stays after a Stop, a restart or an exit without proof,
and is not retried.
Inspection does not accept a report or change its wake.
A final completed turn keeps `completed` and its answer. If Fleet could not confirm
a child report, the notice and `unconfirmed_children` in the output name the child,
unless the delegate read that result with `fleet_delegate_output`. They name at most
eight children; `fleet_delegates` with `status: delivery` lists all. A failed reopen, a wait that ends without a
completed turn, or a restart while a child report was not confirmed gives `failed (resume_failed)`.
Its transcript can hold an answer: look there before you start the work again.

Rows in the other views carry `status`
(`queued`, `running`, `completed`, `failed`, `stopped`), `phase` (`queued`, `starting`,
`running`, `idle`), `generation`, `depth`, `result_available`, `notified`, and, once the
session exists, `harness`, `model` and `reasoning_effort` (absent = the agent's default).
Status `running` with phase `idle` means the delegate waits for its own delegates,
reported background work, or a retry. An optional `notice_overdue` diagnostic is on the receiving
delegate's row: that delegate is still owed a completion notice from one of its
own children. The receiving delegate can read the child's result with
`fleet_delegate_output`. This does not mark the report read or change the
delegate's status or queue place. An optional `no_sign_of_work` says that the delegate has shown none
for 4 hours (no turn started or ended, no approval, no output in a turn) and that Fleet sees no
reason. It stands only here: Fleet sends no notice about it and ends nothing. Look at the
transcript, then wait, write to the delegate or stop it. A queued one (status or
phase `queued`) carries `waiting_on`: `max_tree_concurrency` (a slot of your tree) or
`max_live_sessions` (a free session of the daemon), and its `queue_position`
(far back in the daemon's queue, `queue_position_over: 1000` instead). The tools
name the limit as the person sets it (`max_tree_concurrency`, `max_live_sessions`);
the delegation record that the CLI's `--json` and the app see says
`tree_concurrency` / `live_sessions` for the same two. A row whose
`session_state` is `idle` and that carries `background` (`task`, `kind`, `description`,
`running_secs`) is waiting on a shell job or subagent it started itself; its delegation
stays `running` in the same generation after a completed turn. No finished notice
is sent until a follow-up turn ends without background work or active delegates.
An empty task set alone does not settle it: the follow-up may be about to start.
A follow-up that the agent starts itself closes the run five seconds after its end, if it gave an
answer, no other turn started and nothing else is open. After the close, such a turn is in the
transcript of the delegate only: you get no notice of it.
The deadline for the background wait is one hour. Stop can end the wait sooner.
An owned follow-up cancels the timer. A native turn can delay expiry.
The hour starts again when the agent completes a turn of its own with an answer and a job is still
listed or a question is open. So a delegate that does this at least once an hour runs with no limit: stop it if you do not need it.
The periodic idle scan protects up to eight timed waits across the
daemon. Capacity eviction and explicit Park can still close the session. A person send
without steering returns `Conflict` while a protected delegate runs a native turn. Only the wait fails with `background_wait_timeout`.
A parked session stays parked. Resume adds no second result.
If the same background tasks remain listed five minutes after expiry with no new work or task list change, Fleet stops the session through normal close and writes the stop notice to the child session stream.
After a confirmed stop, Fleet sends the direct parent one best-effort message.
The parent must be visible, non-terminal and in the same project.
Fleet checks reach, autonomy and queue limits. Daemon shutdown can prevent delivery.
The message does not persist across restarts.
The child keeps its notice. Fleet does not create a second delegation result.
After settlement the live session accepts input and follow-ups. After the one-hour deadline, a confirmed
timeout replaces an uncommitted saved success. It does not replace a committed result,
an owned follow-up that won, or a Stop that won. If a request says
`Retry this delegate after settlement.`, do not start a new delegate.
While the broker applies expiry, it refuses follow-ups with `Retry this delegate later.`
Retry the same delegate when the wait settles.
If a legacy close returns
`the wait expired; start a new delegate`, do not resume or send to that delegate.
If the expiry check is unavailable, retry the request.
Only Claude reports this work. Codex app-server and ACP
have no live-task set, so their turn-end settlement stays unchanged.

`fleet_delegate_message`: `delegate`*, `message`* (aliases `prompt`, `text`), `operation`
(`follow_up` default, or `steer` to inject into the run in progress where the agent supports
it, otherwise queued like a follow-up). `delivery: "starting"` means that Fleet starts a turn for the message;
the agent does not have it yet. A waiting delegate can run a turn that it started itself: then a
follow-up waits behind this turn (`queued_behind_current_run`) and continues the run. Also `if_busy`, `model` and `reasoning_effort` (aliases
`effort`, `thinking_effort`): switch the delegate's model and/or thinking effort from its
next run on. A model-only `fleet_session_set` keeps the current effort without a new check.
When a delegate retune or restore changes the model, Fleet checks the retained effort
against that model. If the agent or model rejects the effort, `fleet_delegate_message`
returns `invalid_request` and sends or changes nothing. The delegate keeps values you
omit and uses the new settings for later runs. The result echoes the effective `model`
and `reasoning_effort` when you pass either.
Fleet refuses a model-only retune if the retained effort changes after the broker checks it.

By default, Fleet retries a failed Codex delegate turn if the provider message is exactly:
`Selected model is at capacity. Please try a different model.` This does not apply to Claude or ACP.
Fleet keeps the session, model and effort. It waits 60, 120, 300, 600 and 600 s, plus less than 30 s each time.
Fleet binds the harness, endpoint, route digest, effective permission mode, effort and speed.
With `model` set, Fleet also binds the resolved model including endpoint mapping.
Fleet refuses retries if the mode or that resolution changes, is empty or is unknown.
With `model` unset, Fleet retries on the harness default and cannot detect upstream default model changes.
Each retry adds a child notice. Fleet attempts the best-effort parent notice once per failed turn stamp
and drops it on transcript write error: `Delegate <id> generation <n>: Capacity: retry <k>/5 in <seconds> s`.
Fleet logs write errors. Notices do not wake the parent or affect retries. The parent gets one final
result on completion or exhaustion (`5 retries; 6 tries` after six refusals).
When delegates exhaust capacity retries, Fleet takes a best-effort snapshot
of active children under the broker lock. A child can appear while Fleet
writes a stop or cancellation. With no active children, the text stays unchanged.
Otherwise, the failure reason lists up to four child IDs in sorted order.
For more children, it gives the extra count. Use `fleet_delegates` with
`under` set to the failed delegate ID. Children continue to run unless they finish
or you stop them with `fleet_delegate_stop`.
Set `[daemon].delegate_capacity_retries` to `false` to disable these retries.
The separate HTTP switch, `[daemon].delegate_retries`, defaults to `false`.

While a delegate waits to retry, Fleet refuses new parent follow-ups with the retryable error `delegate_retry_wait`. Fleet leaves the follow-up unsent. You can send it again after the wait ends.
On `delegate_retry_wait`, Fleet restores only the model and effort fields that the refused follow-up changed and that still have the applied value. Fleet does this only if the resulting pair passes validation. Other fields do not change.
Fleet makes one restore attempt and retries at most three times, only for a stale settings snapshot.
Fleet never retries permanent conflicts. All attempts, including validation, share one 30-second deadline to start the write.
Fleet does not use the provider capacity schedule for a restore.
It waits for the result of a write that already started.
During the wait, Fleet reports plain peer messages as accepted and queued.
These messages and all previously queued peer mail stay queued until the retry turn ends.
If the run of the delegate is still open then, they start a turn in it when the tree has a free slot and the delegate can start one. A message of the person that waits goes first. A stop and a usage limit hold them.
If the run is over, they start an ordinary turn after it, but not at a usage limit. A restart of Fleet loses them.

If the agent of a waiting delegate dies in a turn that it started itself, its run ends as `interrupted`, unless another turn of the run starts first (for a report, or for a follow-up that was in line already). While that end is on its way and no other turn is about to start, Fleet refuses a follow-up with a retryable error that says that it was not sent. Send it again when you have the result.

An accepted follow-up can return `followup_id`. If a delegate enters a retry wait with an accepted follow-up still pending, Fleet records a `followup_requires_new_request` notice in the sender's transcript. The notice is available on the next transcript read or refresh. A stop of the delegate or a daemon restart before admission produces a notice with the same code. The notice gives the follow-up ID and target. Match the tool reply's `followup_id` to the notice item's `id`. Send a new request if the work is still needed.

The same notice comes when the run of the delegate ends while your follow-up waits for a slot or is about to start.
If that run failed with `busy in another turn`, the agent ran another turn when your follow-up came. Send it again when the agent is idle.

A `steer` is your message, not the user's: it does not settle the delegate's open async
questions or its offered plan, which stay for the user. A `steer` never alters the run in progress.
Fleet returns `conflict` for a merge into a file prompt that waits for its first tree slot.
For an inline prompt, Fleet applies queued settings at launch. If another edit changes those queued settings during
validation, the tool returns a retryable `conflict` before applying the edit or message.
A delegate that runs with more autonomy than you have
now (because your mode was lowered since you started it, or your harness process also
serves a lower session) is refused with `policy_blocked`, and nothing is changed: no
setting, no queue, no steer. Ask the person to raise you, or work at your own level.
What was accepted is checked again when it is delivered. If you (or anyone whose message
was merged with yours) were narrowed by then, a follow-up held behind the delegate's run
does not start, and that run ends `failed`; a delegate still queued for its first slot is
not started, and its delegation ends `failed`. The same holds for `fleet_send_message` mail held for a busy or parked
recipient: it is dropped from the recipient's next turn instead of delivered.

When mail of `fleet_send_message` is accepted and then lost by a refusal, a stop, a failure, a
closed tab, or a forced removal, a reuse or a detach of its worktree, your transcript gets one notice with its first words.
`held_turn_not_sent`: the recipient did not get it. Send it again only when the notice says that you can:
a session that ended or was closed, or whose worktree is gone, takes no message.
`delivery_unknown`: the recipient may have it, so do not repeat it blindly. A normal stop of Fleet ends all mail that waits: you get one notice
for each of the two answers, with a line for each message, and no turn starts for it. After a restart,
look at your transcript. Not every loss has a notice: a crash of Fleet has none, and a stop has one second
for all its notices. No notice is no proof of a delivery.
`started_turn` can still fail: Codex can refuse the turn a moment later. Then you get `held_turn_not_sent`.
The same holds for mail that went in front of another text. When the prompt of an ACP agent fails, you get
`held_turn_not_sent` only if the agent showed no work. If it failed after output or a question, or
ended without an answer, it is `delivery_unknown`. If it answers a stop as cancelled, a direct
message counts as taken: no notice. A message from the queue then gives `delivery_unknown`.
If the agent refuses a start with a report of your delegate, ends during that start, or gives no clear answer
to it, the report does not come again. You get one line that tells you to look at your delegates. You
may get no such line if your session ended as failed: then only your chat has the notice. You also get none
while you work as a delegate: then your task
ends as failed, or as stopped after an interrupt.
A line of Fleet can come again after a start that failed. If it begins with "You may have read this before", do not act on
it a second time.
A message that you steered into a running turn (`steered`, or `fleet_session_steer`) has the same two
notices when the recipient did not take it, or did not confirm it. Fleet does not send it again.

**Lost messages.** You also read such a notice as one line. Lines that come close together make one
turn if you are idle. There is no such turn after a turn that already began with a line, in plan
mode, with an open plan or question, at a usage limit, or when your session is parked or stopped.
Then the line comes with the next turn from the person or with the next report. A stop or a restart
of Fleet can lose it.

**Lost follow-ups.** The same line comes when Fleet drops your `fleet_delegate_message` that it still holds,
behind the run or for a slot: "Follow-up to <delegate> (<first words>) was not sent." It can come with the report of
the run, or before it. Fleet sends nothing again by itself. If more of your messages waited together, you get one line
with the first words of the first one. You never read the words of another agent. The words are missing if your message is long and starts with a session ID. A delegate that was stopped or that
failed takes no message: look at its state in `fleet_delegates` before you send it again.
No line does not mean that the follow-up arrived. There is none when Fleet did not hold the text any more (it had its
slot or was in its start), after a restart of Fleet (then the notice of the run can say it), and while your own `fleet_delegate_stop` of the delegate runs.
A successful stop answer names the follow-up (`unsent_followups`). After a stop that failed, look in your transcript
for a follow-up that was dropped.

**If you are a delegate with an open run, you do not hear of a lost message.** Only your transcript has
the notice. Do not wait for an answer: look at the state of the other agent with `fleet_sessions`.

A line about a delegate that did not start comes as a completion notice does.
If a delegate was `starting` and you hear nothing for some minutes, look once with `fleet_delegates`.
So does the line about a stop that did not succeed (see `fleet_delegate_stop`).
So does a line about a delegate whose command has very many programs while little
memory is available. Fleet does not stop that command. This line does not resume a
parked top-level chat. It can resume a parked delegate that has an open run. It never
comes in the answer of a wait: it waits for the next turn.

With more than 32 waiting reports and lines, a line can wait for a later turn, or start one turn more.
In an open run of a delegate, a line about a lost message starts no turn.

Fleet retries a delegate's open when the permission check moves, but only
before a launch, a native request or a durable ACP reservation. If your level
is lowered after that point, the open ends, the delegate's session is
recorded as failed, and the parent gets the reason. The first-turn check
still applies.

`fleet_delegate_stop`: `delegate`*, `scope` (`session` default: only this delegate;
`tree`: it and everything below). When the delegate itself does not stop, a `tree` call
fails, but the delegates below it can have ended all the same. Stopping is idempotent and, for
you, final: only a user can reopen it (`fleet session resume`).
The answer normally comes after the end of the run. If it has `run_open`, the session of
`delegate` has ended, but its run has not ended yet and can keep its slot. Do what the text says:
do not stop it again, do not wait for it, and look at its files before you start a new delegate.
With `tree`, `run_open` is only about `delegate`, not about those below it. A
queued delegate (waiting for a slot or a live session) is cancelled. Its result so far
stays readable.
If a new delegate waits for a live session or its session still starts, the answer comes at once, and its
`note` says that the stop is requested. Then look in `fleet_delegates` at `status` and `session_state` (if there is
one) of the delegate, and with `under` at those below it. Until all of them are `stopped`, a program can
still run: start the next delegate in a new worktree, check the files of the old one, or ask the person.
The agent that started the delegate can also get one line: "The request to stop delegate <id> did not
succeed: <reason>". Do not wait for it: look at the two states.
A stop also ends every reopen that waits for the end of the last run or for
a live session: the reopen gets `conflict`, and a pending harness switch stays. A message to a
session without an agent that waits for the writes queued before it gets `conflict`, too, and
is not sent. A message
that waits behind the run, for a slot or for a live session, or with a new delegate before
its first input is committed, is not sent: `unsent_followups` lists each `followup_id` for
`delegate`, and the sender's transcript gets a notice. A message that was added to the first
task of a new delegate counts as delivered with the first input of the agent. When a start
fails without a stop, Fleet writes the notice at once. When the session itself ends as failed
before the follow-up is committed, or when Fleet shuts down, the next start writes the notice.

`fleet_send_message`: `to`* (aliases `session`, `target`), `message`*, `wake` (default
`true`), `next_turn` (default `false`). Except for a Claude session, set `next_turn: true` to skip steering
and queue behind a busy recipient (`delivery: "queued"`).
This uses the same bounded peer mail and sender checks. A delegate that is idle while its own
delegates, a job or a report are open gets a turn for the message when the tree has a free slot
and the delegate can start a turn. If it cannot (for example, its model change needs a restart that is
not possible now), Fleet tries some times, and then the message waits for a turn, a report or a new
message there. When an idle recipient cannot take its settings, a new message is not sent and not
held: the tool returns a `conflict` with `retryable: true` that starts with "Not sent". If other
sessions end again and again while Fleet looks at the recipient, the tool returns "not sent: busy, try
again" (`conflict`, `retryable: true`): nothing was sent or held, so send it again.
One turn takes all messages that wait when it starts. A message of the person that waits goes first.
The last answer of its run goes to its parent, and the turn tells it so. If that turn fails, the run ends
`failed`. The reason says that the message failed and not the task: send a follow-up to continue.
Other idle recipients start immediately; `wake` still governs
parked recipients. For peers; to hand work to a subordinate use `fleet_delegate`. Returns a receipt,
never the reply. `delivery`: `started_turn`, `steered`, `queued` (behind its current turn)
or `held_until_next_turn`. For the last two, `note` ends with "A restart of Fleet can lose this message."
A peer message wakes an eligible parked top-level session by default.
With `wake: false`, or when the recipient is a parked delegate, the tool holds the message
for the recipient’s next turn. If a wake is in progress and the recipient still shows as
parked, the tool holds the message and gives the reason in `note`. If the recipient shows as
starting, the tool can return `queued` without a reason in `note`: a new session without a first turn starts
one for the message when its start is complete. While Fleet must still
continue the recipient after a daemon restart, a message is refused with a `conflict` and is not
held: send it again in a minute. Exceptions: `wake: false` to a parked session, and a parked delegate.
When the tool sees that Fleet shuts down, it holds no message. It returns a `runtime_error` with
`retryable: true` that says that nothing was sent: send it again after the restart.
For a definite unsent refusal unrelated to
policy, the tool can hold the message for an eligible parked recipient. The `note` gives the
error code. The tool returns an error and holds nothing if the recipient is stopped, failed,
or removed, if authority or launch policy blocks the request, or if the outcome is unknown.
The turn your message starts on a top-level session carries your message (with any other
agents' messages queued for it), but none of the delegate reports held for that session:
they wait for its person's next turn. While a queued message is being sent to the session,
a turn takes no other queued messages; with none being sent, it takes them all.
After a send of queued mail succeeds, a waiting message arms one timer for that actor life.
The timer checks a store snapshot before it claims the next head.
The timer treats a success result from the session API as the signal to claim the next head.

`fleet_sessions` (session version): `scope` (`project` default, `tree`, `children`),
`title_contains`, `interrupted` (optional; `true` lists only sessions interrupted by a daemon
shutdown, a crash or a usage limit), `interrupted_cause` (optional; `shutdown`, `crash` or
`usage_limit`; lists one cause and implies `interrupted`), `limit` (1-50, default 20), `cursor`.
Rows: `session`, `title`, `harness`, `state`, `depth`, `you`, `parent`, `worktree`. Interrupted
rows include `interrupted: {at, cause, mid_turn, resume_error?, limit?}`; `cause` is `shutdown`,
`crash`, `usage_limit` or `unknown`. `resume_error` appears only after a failed resume attempt.
`limit` appears on a usage-limit stop: `kind` is `account`, `rate` or `unknown`, and `resets_at`
is Unix seconds, absent when the reset is unknown. Hidden (closed) sessions are not listed.

If `project` returns `invalid_request` because you have no project, use
`fleet_sessions {scope: "tree"}` for the whole delegation tree, `scope: "children"` for
direct child sessions, or `fleet_delegates` for delegate status (including queued work).
A top-level session started with `cwd` does not join a project just by running in its checkout.
For project peers, start a new session with `worktree` instead. Delegates inherit their
parent's project even with `worktree: "none"`.

## Reusing a finished worktree

`worktree: "reuse"` takes the most recently recycled checkout of your project: the same path
and slug, so its `target/` build output is warm, on a fresh branch from `base_ref` (default: the
project's default branch). Only recycled checkouts with no live session are candidates, so your
own checkout is never picked. The reset discards whatever the previous task left there, except
`target/` and the project's kept paths. A delegate never forces a reuse, so a checkout that was
not recycled is never taken, and one with a file that Git ignores directly in its main folder is skipped. With no recyclable checkout you get a new worktree, as with `new`.
Permissions are the same as for `new`: the mode you give cannot exceed your own. The creation
record says `via: delegate` and names your session and worktree.

## Limits

The person running fleet sets these (the app's Settings > Limits, or `fleet daemon limits
set`); the numbers below are the defaults, and a change applies to your next call. There
is no tool to change them. Errors name the limit in force.

- **Depth**: delegates may delegate, default depth 10 (hard ceiling 32; 0 turns delegation
  off). At the limit you get `depth_limit_reached`: do the work yourself.
- **Concurrency**: each delegation tree runs up to 64 delegates at once by default (1 to
  1024). More are queued first-in-first-out (`status: queued`, `waiting_on:
  max_tree_concurrency`, with `queue_position` and the `limit` in force) and start on their
  own, also when the limit is raised. A lower limit stops nothing that runs. `if_busy:
  reject` fails with `capacity_exceeded` instead.
- **Live sessions**: the daemon runs at most 256 agent processes by default, shared with
  everyone. A delegate that needs one while all are busy waits queued (`waiting_on:
  max_live_sessions`), oldest first across all trees and after the person's own sessions,
  and starts on its own when one frees or the limit is raised. It never fails for that; do
  not poll or retry it.
- **Queue**: a tree keeps at most 512 delegations waiting; beyond that `capacity_exceeded`.
- **Lifetime**: one tree may create at most 4096 delegations (`lifetime_limit_reached`).
- **Sizes**: prompts and messages at most 64 KiB by default (up to 1 MiB if the person
  raised it); answers are paged at 64 KiB; listings at 50 rows. Daemon-wide, queued prompts
  are bounded (64 MiB): beyond that `capacity_exceeded` with `retryable: true`.
- `fleet_send_message` is rate limited per sender (by default a burst of 10, then one per
  3 s). The default queue limit is 16 messages per recipient. A full recipient queue returns `capacity_exceeded` to the sender. Messages being sent count against the recipient queue limit and the queued-byte limit until they settle.
- Notices travel exactly one level up: a parent hears only from its direct delegates, and
  a delegate that has delegates of its own counts as still running until they are done.

## What a delegate can and cannot do

- It has the same eleven tools, so it can delegate further (within depth and budget).
- Its `permission_mode` can never exceed yours. Nothing a delegate does widens it.
- Another existing worktree may hold someone else's work even if Fleet created it.
  For auto-approved edits on a fresh branch, use `new` or `reuse` instead of naming its id.
- `fleet_send_message` is refused for another project, for yourself, for a stopped or
  failed session, and for a recipient running with more autonomy than you (a message
  makes the recipient act on its own authority).
- A delegate cannot see your conversation: only the prompt you gave it and whatever it can
  find in the files.
- Stopping only the parent ends pending retries for its delegates. Other
  delegate work continues. Reopening the parent does not restore a cancelled
  retry. Interrupting or parking a parent does not stop its delegates. Only
  `fleet_delegate_stop {scope: tree}` (or the CLI's `fleet session stop <ses> --tree`) does.
  Completion notices that could not be delivered are recorded and shown later.

## Errors (`error.code`)

`invalid_request` (bad arguments, or messaging yourself), `not_found`, `conflict` (the
delegate is stopped or failed; start a new one), `capability_unavailable`,
`route_unavailable` (that agent family is not available on this daemon),
`policy_blocked` (permission above yours, other project, more-autonomous recipient),
`capacity_exceeded` (queue full, `if_busy: reject`, or sending too fast: retry later),
`lifetime_limit_reached`, `depth_limit_reached`, `parent_unavailable` (not your
descendant), `launch_failed`, `runtime_error`. `retryable` says whether trying again can
help. A settled delegation carries a `reason` such as `stopped_by_parent`,
`ancestor_stopped`, `interrupted`, `daemon_restarted`, `daemon_restarted_again`,
`daemon_restarted_waiting` or
`launch_failed: ...`. After a restart, `fleet_delegate_output` can also give
`daemon_restarted_left` or `daemon_restarted_not_started` for a delegate that `fleet_delegates`
lists with `daemon_restarted`, and a word with the end `_unsent` (see step 4).

## Patterns

- Parallelise independent work: start N delegates (`worktree: new` if they edit files),
  end your turn, and merge their answers as the notices arrive.
- Give each delegate a complete, self-contained prompt, a deliverable ("reply with a bullet
  list of file paths and one sentence each"), and a stopping condition.
- Choose the harness for the job (`codex` for one task, `claude` for another); omit `model`
  unless you need a specific one. Set `reasoning_effort` low for mechanical work and high
  for hard analysis; the delegate inherits yours when it runs on your agent and model.
- Check `fleet_delegates {status: "active"}` rather than re-reading outputs when you only
  need to know whether work is still going.
- Observe from outside with the CLI: `fleet session delegates <ses>` and `fleet session tree <ses>`.

## Trying it without an agent

With a throwaway data root and the fake harness, a prompt line `!tool <name> <json>` makes the
fake session call one of its injected tools, and the reply echoes the result:

```bash
fleet session send <ses> '!tool fleet_delegate {"prompt":"say hi","harness":"fake"}' --wait
```

## Focused responses

`fleet_send_focused_response` takes `{"text": "..."}`: Markdown, 1 to 32 KiB after
trimming. It writes one focused response into your own session's transcript, in your
current turn, and returns `{"ok": true, "item": "<item id>"}`. The session is the one the
tool call comes from; no argument can name another. It works with Focus Mode on or off.

Use it for anything that needs the person's attention (a question, a decision, a
blocker, a finished result) and for replies the person asked for. In Focus Mode the
person's app shows only their own messages and these responses: everything else you
write stays hidden from them. While Focus Mode is on, fleet adds a short
`<fleet-focus>` note to your input to remind you; it is not the person's text. A client
that does not know focused responses shows the text as an assistant message that starts
with a bold "Focused Response" line, and so do `fleet_delegate_output` and the CLI.

Errors: `invalid_request` (empty or longer than 32 KiB), `capability_unavailable` (no
running session is bound to the call), `runtime_error` (the write failed; retry).

## Worktree base

`fleet_get_base_branch` takes `{}` and reads this session's worktree base:
`{worktree, base_branch, effective_base}`. The tracked override and resolved
base are nullable. `fleet_set_base_branch` takes a nonempty `base_branch` to
track an existing ref, or `clear: true` to return to the project default.
Names are normalized to full refs; choosing the resolved default ref also
clears the override. Explicit local refs remain tracked while origin supplies
the default. The checked-out or rebasing local branch and revision expressions
are refused; detached checkouts may compare their former branch. Codex receives the base nudge through tool descriptions, preserving
its configured developer instructions.
Omitting the branch (or passing null) without `clear: true` is refused.
Both tools reject caller-supplied session, project and worktree ids; identity
is bound by the daemon. A session without a worktree receives an error.
Set the base for stacked, phase or feature work on a nondefault branch and PRs
with a nondefault target. Use the read tool to inspect the current base.

### Consumption of a review step

Call `fleet_session_usage` after a delegate finishes to read its native token
reports. Omit `session` to read your own session. Supply a session id to read
another session in your project or delegation tree. Use `cursor` and `limit`
for turn pages. The response uses `turns.next` for the next cursor.
Do not treat `null` as zero. Check report coverage before you compare totals.
Each turn has an `outcome` when its end is known. Do not read an absent
`outcome` as completed.
Claude/Codex output includes reasoning. Generic ACP leaves both flags unknown.
For the Antigravity preset, Fleet leaves `input_includes_cache` unknown if
either cache count is missing. Fleet sets the flag to `false` only when input,
output, and both cache counts sum to the reported total. Otherwise, the flag
stays unknown. `output_includes_reasoning` stays unknown.
Check `input_includes_cache` and `output_includes_reasoning` before
combining categories. Forked history is excluded.
