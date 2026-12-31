//! The fleet tool catalog: names, descriptions and JSON Schemas.
//!
//! Defined once here and projected into every harness by the adapters (Claude
//! SDK MCP, Codex dynamic tools, the HTTP MCP route later). Descriptions are
//! written for the model that calls the tools: when to use them, what comes
//! back, and which errors to expect.

use std::sync::OnceLock;

use compact_str::CompactString;
use fleet_harness::ToolDef;
use schemars::JsonSchema;
use serde_json::{Value, json};

use super::args::{
    DelegateArgs, DelegatesArgs, FocusedResponseArgs, GetBaseArgs, MAX_OUTPUT_PAGE, MessageArgs,
    OutputArgs, SendArgs, SessionUsageArgs, SessionsArgs, SetBaseArgs, StopArgs,
};

pub(crate) const DELEGATE: &str = "fleet_delegate";
pub(crate) const DELEGATE_OUTPUT: &str = "fleet_delegate_output";
pub(crate) const DELEGATES: &str = "fleet_delegates";
pub(crate) const DELEGATE_MESSAGE: &str = "fleet_delegate_message";
pub(crate) const DELEGATE_STOP: &str = "fleet_delegate_stop";
pub(crate) const SEND_MESSAGE: &str = "fleet_send_message";
pub(crate) const SESSION_USAGE: &str = "fleet_session_usage";
pub(crate) const SESSIONS: &str = "fleet_sessions";
pub(crate) const GET_BASE_BRANCH: &str = "fleet_get_base_branch";
pub(crate) const SET_BASE_BRANCH: &str = "fleet_set_base_branch";
pub(crate) const SEND_FOCUSED_RESPONSE: &str = crate::sessions::focus::TOOL;

/// The tool a (possibly namespaced) call name refers to.
///
/// Harnesses that expose MCP tools under a namespace show them as
/// `mcp__fleet__fleet_delegate` (Claude), `fleet.fleet_delegate`,
/// `fleet:fleet_delegate`, `fleet/fleet_delegate` or `fleet__fleet_delegate`;
/// the bare name is what the host registered. Anything that is not one of the
/// registered names (after stripping) is returned as given.
pub(crate) fn normalize_name(name: &str) -> &str {
    let name = name.trim();
    let namespaced = name.strip_prefix("mcp__").unwrap_or(name);
    for prefix in ["fleet__", "fleet.", "fleet:", "fleet/", "fleet-"] {
        if let Some(rest) = namespaced.strip_prefix(prefix)
            && rest.starts_with("fleet_")
        {
            return rest;
        }
    }
    if namespaced.starts_with("fleet_") {
        return namespaced;
    }
    name
}

/// The tool definitions, in a stable order.
pub(crate) fn defs() -> &'static [ToolDef] {
    static DEFS: OnceLock<Vec<ToolDef>> = OnceLock::new();
    DEFS.get_or_init(build)
}

fn build() -> Vec<ToolDef> {
    vec![
        def::<DelegateArgs>(DELEGATE, DELEGATE_DESC),
        def::<OutputArgs>(DELEGATE_OUTPUT, OUTPUT_DESC),
        def::<DelegatesArgs>(DELEGATES, DELEGATES_DESC),
        def::<MessageArgs>(DELEGATE_MESSAGE, MESSAGE_DESC),
        def::<StopArgs>(DELEGATE_STOP, STOP_DESC),
        def::<SendArgs>(SEND_MESSAGE, SEND_DESC),
        def::<SessionsArgs>(SESSIONS, SESSIONS_DESC),
        def::<SessionUsageArgs>(
            SESSION_USAGE,
            "Read durable session token totals and a bounded page of turn reports. Omit session to read your own usage. Other sessions must share your project or delegation tree. Counters include input, output, cache reads, cache writes and reasoning. Each turn includes model and effort, and `outcome` if the turn has a known end. `models` lists each model when a Claude turn used several. Unknown values are null. Category flags describe cache and reasoning overlap. Generic ACP flags are null. Forked history is excluded. Use cursor for the next page. A total counter is null if any recorded turn lacks it.",
        ),
        def::<GetBaseArgs>(GET_BASE_BRANCH, GET_BASE_DESC),
        def::<SetBaseArgs>(SET_BASE_BRANCH, SET_BASE_DESC),
        def::<FocusedResponseArgs>(SEND_FOCUSED_RESPONSE, FOCUSED_RESPONSE_DESC),
    ]
}

fn def<T: JsonSchema>(name: &str, description: &str) -> ToolDef {
    ToolDef {
        name: CompactString::from(name),
        description: description.to_owned(),
        input_schema: schema_of::<T>(),
    }
}

/// The argument schema of `T`: a plain `{"type":"object","properties":..}`
/// without the meta keys and nullable unions schemars adds, which some model
/// APIs reject.
fn schema_of<T: JsonSchema>() -> Value {
    let mut value = serde_json::to_value(schemars::schema_for!(T)).unwrap_or_else(|_| json!({}));
    simplify(&mut value);
    if let Value::Object(map) = &mut value {
        map.remove("$schema");
        map.remove("title");
        map.entry("type").or_insert_with(|| json!("object"));
        map.entry("properties").or_insert_with(|| json!({}));
    }
    value
}

/// Collapses `"type": ["string", "null"]` and `anyOf: [X, {"type":"null"}]`
/// (how schemars renders `Option<T>`) to the plain type, recursively.
fn simplify(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if let Some(Value::Array(types)) = map.get("type") {
                let kept: Vec<Value> = types
                    .iter()
                    .filter(|t| t.as_str() != Some("null"))
                    .cloned()
                    .collect();
                match kept.len() {
                    0 => {
                        map.remove("type");
                    }
                    1 => {
                        map.insert("type".into(), kept[0].clone());
                    }
                    _ => {
                        map.insert("type".into(), Value::Array(kept));
                    }
                }
            }
            for key in ["anyOf", "oneOf"] {
                let Some(Value::Array(options)) = map.get(key) else {
                    continue;
                };
                let non_null: Vec<Value> = options
                    .iter()
                    .filter(|o| o.get("type").and_then(Value::as_str) != Some("null"))
                    .cloned()
                    .collect();
                if non_null.len() == 1
                    && options.len() == 2
                    && let Some(Value::Object(only)) = non_null.into_iter().next()
                {
                    map.remove(key);
                    for (k, v) in only {
                        map.entry(k).or_insert(v);
                    }
                }
            }
            for v in map.values_mut() {
                simplify(v);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(simplify),
        _ => {}
    }
}

const GET_BASE_DESC: &str = "Read this session's worktree base without changing it. Returns {worktree, base_branch, effective_base}: the tracked override and resolved diff base (both nullable). Call this to inspect the base before stacked, phase or feature work and PRs targeting a nondefault base. Scope is bound server-side; supply no session, project or worktree ids. A session without a worktree receives an error.";
const SET_BASE_DESC: &str = "Set this session's tracked worktree base to an existing ref with base_branch, or remove the override with clear=true to use the project default. Names normalize to full refs; choosing the resolved default ref also clears the override. Explicit local refs stay tracked while origin supplies the default. Omission or null alone never clears. Returns {worktree, base_branch, effective_base}. Set the base for stacked, phase or feature work and PRs targeting a nondefault base; inspect it with fleet_get_base_branch. Scope is bound server-side; supply no session, project or worktree ids. This changes fleet metadata without switching the checkout. Invalid or missing refs, revision expressions, the worktree's checked-out or rebasing local branch and sessions without a worktree are refused.";

const DELEGATE_DESC: &str = "\
Start a delegate: a separate agent session that works on a task in the background while you continue. \
Use it to parallelize independent work, to hand a self-contained task to a specialist agent, or to run \
a task on a different model or agent family (claude, codex, ...) than your own. A delegate can itself \
delegate, up to the daemon's depth limit.

The call returns immediately with the delegate's `delegate` id and its `status`/`phase`. The delegate \
works on its own; you are NOT blocked and must not poll. When it finishes, a short completion notice \
arrives as a new message to you (several finishing together are batched into one). Then call \
`fleet_delegate_output` to read its answer. You can end your turn after starting delegates: you will be \
woken by their notices. A completed turn with reported background tasks keeps the same run active \
and delays its finished notice until a follow-up turn ends without work left. Stop can end the wait \
early. The deadline is one hour. A native turn can delay expiry. Only the wait fails at expiry. \
If the same tasks stay listed for five more minutes, Fleet stops the session and its tasks. \
Only Claude currently reports these tasks. \
Codex and ACP keep their existing turn-end behavior.

Choose `model` and `reasoning_effort` (thinking effort) when the task needs more or less than the default: \
a low effort for mechanical work, a high one for hard analysis. A level the agent or model does not accept \
fails at once with `invalid_request`, which names the accepted levels, and nothing is started. Omitted, \
both are inherited from you when the delegate runs on your own agent, else the agent's defaults. \
A reply with `phase: running` shows the effective `model` and `reasoning_effort`. \
For a queued or starting delegate, `settings_provisional: true` marks these settings as provisional.

An Antigravity delegate stays native if any ancestor, regardless of its harness, explicitly chose native sign-in. \
A legacy ancestor with no endpoint and no recorded choice also keeps the delegate native. \
Do not supply `endpoint`. The tool refuses it with `invalid_request` for a delegate that inherits this choice.

The delegate starts with an empty conversation. Supply exactly one of `prompt` or `prompt_file`. \
The default limit is 65,536 bytes. The receipt includes `prompt_sha256` and `prompt_bytes`. \
Use `expect_prompt_sha256` to reject a mismatch before launch. The delegate's `permission_mode` \
can never exceed yours. By default it shares your checkout (`worktree: inherit`); use `worktree: new` \
when it will edit files that could collide with your work or another delegate's. Use `worktree: reuse` \
to take over a finished (recycled) worktree of your project with its warm build output, on a fresh branch \
from the base; it falls back to a new worktree when none is recyclable. `base_ref` selects the base for either \
`new` or `reuse`. Your own worktree id acts like `inherit`. Any other id must name a Fleet-created \
worktree in your project, never an attached checkout. It may contain someone else's work, so even \
an explicit `permission_mode` is capped at `ask`. The reply gives the effective `permission_mode` \
and a `permission_note` if lowered. Use `new` or `reuse` to keep the selected mode on a fresh branch.

If the tree already runs its maximum number of delegates, the task is queued first-in-first-out \
(`status: queued`, `waiting_on: max_tree_concurrency`, with `queue_position`) and starts automatically; \
pass `if_busy: reject` to fail instead. If the whole daemon is at its live-session limit, the task also \
waits queued (`waiting_on: max_live_sessions`) and starts, in order, when a session frees; it never fails \
for that. Either way the call returns at once: do not poll: its completion notice, or a notice that it did not start, arrives.

Errors (`error.code`): `invalid_request`, `route_unavailable` (that agent family is not available), \
`capability_unavailable`, `policy_blocked` (e.g. permission_mode above yours), `depth_limit_reached` \
(you are nested as deep as allowed: do the work yourself), `capacity_exceeded` (with if_busy reject, or \
the queue is full), `lifetime_limit_reached` (this tree has created its maximum number of delegates), \
`launch_failed`, `parent_unavailable`.";

const OUTPUT_DESC: &str = "\
Read the result of one of your delegates: its status and, once a run has finished, the delegate's final \
answer text. Use it after a completion notice, or to check on progress (while the delegate is still \
working it returns its status plus a short preview of what it has written so far, not a result). \
`settings_provisional: true` means the session is starting and its model and effort can change. \
Reading never changes the delegate.

The answer is paged: each call returns at most 64 KiB (`limit` to ask for less); if `truncated` is true \
call again with `offset` set to `next_offset`. Offsets are byte positions. Each run of a delegate \
(the original task = generation 1, each follow-up = the next) keeps its own result; pass `generation` to \
read an older one, otherwise you get the latest finished run. A failed or stopped run includes the \
`reason` and any partial answer.

Errors: `not_found` (no such delegate or generation), `parent_unavailable` (not your descendant), \
`invalid_request`.";

const DELEGATES_DESC: &str = "\
List your delegates (the sessions you started with `fleet_delegate`), newest last, with each one's \
`status` (queued, running, completed, failed, stopped), `phase` (queued, starting, running, idle), \
`generation`, agent family/model, whether a result is available, and whether its completion notice has \
reached you yet. `settings_provisional: true` means the session is starting and its model and effort can change. \
A delegate whose phase is `idle` and status `running` is waiting for delegates of its \
own or reported background work. A queued one says what it waits for (`waiting_on`: `max_tree_concurrency`, a slot of your tree, or \
`max_live_sessions`, a free session of the daemon) and its `queue_position` (`queue_position_over` when \
it is more than 1000 back); it starts by itself. `notice_overdue` on a delegate's row means it is \
still owed a completion notice from one of its own delegates and can read that result with \
`fleet_delegate_output`. `no_sign_of_work` says that it has shown none for hours and that Fleet sees no reason. Use `under` to list a delegate's own delegates, and `status: active` to see only unfinished work. \
Use `status: delivery` to inspect exact child generations, including unread and accepted reports, \
unknown or unresolved deliveries, requests that need to be made again, and storage errors. \
For reports omitted from a notice, pair the returned child and generation with `fleet_delegate_output`. \
This inspection is read-only; an accepted report is stored on a turn, not necessarily read by the agent. \
Paged: pass `next_cursor` back as `cursor`.";

const MESSAGE_DESC: &str = "\
Send a message to one of your delegates. `follow_up` (default) gives it a new task: if the delegate is \
idle a new run (generation) starts immediately and ends with a new completion notice; if it is still \
working, the message waits. It then continues the run if that is still open, else it starts the next run. \
If the run fails or is stopped first, the message is not sent, and a notice says so. `steer` injects guidance \
into the run in progress when the delegate's agent supports that, otherwise it is queued like a \
follow-up. Fleet returns `conflict` if a follow-up changes a queued `prompt_file` task before launch. \
Delegates keep their conversation across follow-ups, so you can refer to earlier work. \
A stopped or failed delegate cannot be messaged: start a new one with `fleet_delegate`. \
If the tree is at its concurrency limit a new run queues first-in-first-out (`if_busy: reject` fails \
with `capacity_exceeded` instead), and a run that needs a session while the daemon is at its live-session \
limit waits queued for one. Pass `model` and/or `reasoning_effort` to change them from the next run on (the run \
this message starts, or the one after the current run; a `steer` never changes the run in progress); \
omitted means unchanged. An effort the \
delegate's agent or model does not accept fails with `invalid_request` and nothing is sent.

Errors: `not_found`, `parent_unavailable` (not your descendant), `policy_blocked` (the delegate has \
more autonomy than you, or its mode cannot be verified), `conflict` (delegate is stopped or failed), \
`capacity_exceeded`, `invalid_request`, `capability_unavailable`.";

const STOP_DESC: &str = "\
Stop one of your delegates. With `scope: session` (default) only that delegate is stopped: any delegates \
it started keep running and will still report to it. With `scope: tree` the delegate and everything below \
it is stopped. When the delegate itself does not stop, the call fails, but the delegates below it can \
have ended all the same. A delegate still waiting in a queue (for a slot or a live session) is cancelled. \
A tree stop goes on when your call is cancelled or runs out of time. Stopping a delegate is final (it \
cannot be resumed); its result so far stays readable with `fleet_delegate_output`. Stopping is \
idempotent. If the answer has `run_open`, the session ended but its run did not: do what that text says.

Errors: `not_found`, `parent_unavailable` (not your descendant), `invalid_request`.";

const SEND_DESC: &str = "\
Send a message to another session in your project, e.g. to hand over information to a peer agent that \
you found with `fleet_sessions`. The recipient receives it as a message from you and answers in its own \
conversation; this tool returns only an acceptance receipt (`delivery`: `started_turn`, `steered`, \
`queued` behind its current turn, or `held_until_next_turn`), never its reply. \
With `next_turn: true`, queue behind a busy turn instead of steering; do not use it for a Claude session. \
An idle recipient starts immediately. This does not change `wake` or delegate slot admission. \
A peer message wakes an eligible parked top-level session by default. With `wake: false`, or when \
the recipient is a parked delegate, the tool holds the message for the recipient’s next turn. \
If a wake is in progress and the recipient still shows as parked, the tool holds the message and \
gives the reason in `note`. If the recipient shows as starting, the tool can return `queued` \
without a reason in `note`. For a definite unsent refusal unrelated to policy, the tool can hold the message \
for an eligible parked recipient. The `note` gives the error code. The tool returns an error and \
holds nothing if the recipient is stopped, failed, or removed, if authority or launch policy blocks \
the request, or if the outcome is unknown. A turn your message starts on a \
top-level session carries your message (and any other agents' messages queued for it), but none of the \
delegate reports held for that session's person. While a queued message is being sent to the session, \
a turn takes no other queued messages; with none being sent, it takes them all. \
You cannot message yourself, sessions \
in other projects, or a session that runs with more autonomy (`permission_mode`) than you. Messages are \
rate limited per sender. This is for peers; to hand work to a subordinate use `fleet_delegate`.

Errors: `invalid_request` (including messaging yourself), `not_found`, `policy_blocked` (other \
project, or a recipient with more autonomy than you), `conflict` (recipient stopped or failed), \
`capacity_exceeded` (recipient's queue is full, or you are sending too quickly: retry later).";

const SESSIONS_DESC: &str = "\
Discover sessions in your project (id, title, agent family, state, parent, depth) so you can message \
them with `fleet_send_message` or understand what else is running. `scope`: `project` (default), \
`tree` (your own delegation tree) or `children` (your direct delegates). A top-level session started \
with `cwd` has no project, even inside a worktree; use `tree` or `children`. Set `interrupted: true` to \
list only sessions a daemon shutdown, a crash or a usage limit interrupted, or `interrupted_cause` \
(`shutdown`, `crash` or `usage_limit`) to list only one cause; those rows include `interrupted` with \
`at`, `cause`, `mid_turn`, `resume_error` when a resume attempt failed, and for a usage limit \
`limit` with `kind` and `resets_at` (Unix seconds, absent when unknown). Paged: pass `next_cursor` \
back as `cursor`. Hidden (closed) sessions are not listed.";

const FOCUSED_RESPONSE_DESC: &str = "\
Show the person a message in your session's transcript as a focused response. Use it for anything \
that needs their attention (a question, a decision, a blocker, a finished result) and for replies \
they asked for. In Focus Mode the person sees only their own messages and these responses, so \
everything else you write stays hidden from them; outside Focus Mode it is shown as a highlighted \
reply. `text` is Markdown, 1 to 32 KiB after trimming. The response goes into your own session, \
in your current turn. Returns `{\"ok\": true, \"item\": <item id>}`.
Errors: `invalid_request` (empty or too long), `capability_unavailable` (no running session is \
bound to this call), `runtime_error` (the write failed; retry).";

/// Upper bound on a fully serialized `fleet_delegate_output` reply.
pub(crate) const OUTPUT_ENVELOPE_LIMIT: usize = MAX_OUTPUT_PAGE as usize;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_wake_catalog_describes_in_progress_holds() {
        let send = defs()
            .iter()
            .find(|tool| tool.name == SEND_MESSAGE)
            .expect("peer send tool");
        assert_eq!(
            send.input_schema["properties"]["next_turn"]["type"],
            "boolean"
        );
        assert!(send.description.contains("next_turn: true"));
        assert!(
            send.description.split(". ").any(|clause| {
                clause.contains("wake")
                    && clause.contains("in progress")
                    && clause.contains("holds the message")
            }),
            "catalog must explain that an in-progress wake holds the mail"
        );
    }

    #[test]
    fn base_branch_tools_are_scoped_and_clear_is_explicit() {
        let read = defs()
            .iter()
            .find(|d| d.name == "fleet_get_base_branch")
            .expect("base read tool");
        assert!(
            read.input_schema["properties"]
                .as_object()
                .unwrap()
                .is_empty()
        );
        let write = defs()
            .iter()
            .find(|d| d.name == "fleet_set_base_branch")
            .expect("base write tool");
        let props = write.input_schema["properties"].as_object().unwrap();
        assert_eq!(
            props.keys().map(String::as_str).collect::<Vec<_>>(),
            ["base_branch", "clear"]
        );
        assert_eq!(write.input_schema["additionalProperties"], false);
    }

    #[test]
    fn names_are_unprefixed_for_every_namespacing_style() {
        for raw in [
            "fleet_delegate",
            "mcp__fleet__fleet_delegate",
            "fleet.fleet_delegate",
            "fleet:fleet_delegate",
            "fleet/fleet_delegate",
            "fleet__fleet_delegate",
            "  mcp__fleet__fleet_delegate ",
        ] {
            assert_eq!(normalize_name(raw), "fleet_delegate", "{raw}");
        }
        // Not ours: left alone (the dispatcher reports it as unknown).
        assert_eq!(
            normalize_name("mcp__other__fleet_delegate"),
            "mcp__other__fleet_delegate"
        );
        assert_eq!(normalize_name("Bash"), "Bash");
        assert_eq!(
            normalize_name("fleet_delegate_output"),
            "fleet_delegate_output"
        );
        assert_eq!(
            normalize_name("mcp__fleet__fleet_delegate_stop"),
            "fleet_delegate_stop"
        );
    }

    #[test]
    fn every_tool_has_an_object_schema_with_described_properties() {
        let defs = defs();
        let names: Vec<&str> = defs.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(
            names,
            [
                DELEGATE,
                DELEGATE_OUTPUT,
                DELEGATES,
                DELEGATE_MESSAGE,
                DELEGATE_STOP,
                SEND_MESSAGE,
                SESSIONS,
                SESSION_USAGE,
                GET_BASE_BRANCH,
                SET_BASE_BRANCH,
                SEND_FOCUSED_RESPONSE
            ]
        );
        for d in defs {
            assert!(d.description.len() > 200, "{} description is thin", d.name);
            assert_eq!(d.input_schema["type"], "object", "{}", d.name);
            let props = d.input_schema["properties"].as_object().unwrap();
            assert!(d.name == GET_BASE_BRANCH || !props.is_empty(), "{}", d.name);
            for (name, prop) in props {
                assert!(
                    prop.get("description").is_some() || prop.get("$ref").is_some(),
                    "{}.{name} has no description: {prop}",
                    d.name
                );
            }
            let text = d.input_schema.to_string();
            assert!(
                !text.contains("\"null\""),
                "{} schema is nullable: {text}",
                d.name
            );
            assert!(d.input_schema.get("$schema").is_none());
        }
    }

    #[test]
    fn required_fields_are_the_ones_a_call_cannot_omit() {
        let required = |name: &str| -> Vec<String> {
            let d = defs().iter().find(|d| d.name == name).unwrap();
            d.input_schema
                .get("required")
                .and_then(Value::as_array)
                .map(|a| a.iter().map(|v| v.as_str().unwrap().to_owned()).collect())
                .unwrap_or_default()
        };
        assert_eq!(required(DELEGATE), Vec::<String>::new());
        let delegate = defs().iter().find(|d| d.name == DELEGATE).unwrap();
        for name in ["prompt", "prompt_file", "expect_prompt_sha256"] {
            assert_eq!(delegate.input_schema["properties"][name]["type"], "string");
        }
        assert_eq!(required(DELEGATE_OUTPUT), ["delegate"]);
        assert_eq!(required(DELEGATE_MESSAGE), ["delegate", "message"]);
        assert_eq!(required(DELEGATE_STOP), ["delegate"]);
        assert_eq!(required(SEND_MESSAGE), ["to", "message"]);
        assert_eq!(required(DELEGATES), Vec::<String>::new());
        assert_eq!(required(SESSIONS), Vec::<String>::new());
        assert_eq!(required(SESSION_USAGE), Vec::<String>::new());
        assert_eq!(required(SEND_FOCUSED_RESPONSE), ["text"]);
    }

    #[test]
    fn fleet_sessions_interruption_filter_is_optional_boolean() {
        let d = defs().iter().find(|d| d.name == SESSIONS).unwrap();
        assert_eq!(
            d.input_schema["properties"]["interrupted"]["type"],
            "boolean"
        );
        let required = d.input_schema["required"].as_array();
        assert!(!required.is_some_and(|fields| {
            fields
                .iter()
                .any(|field| field.as_str() == Some("interrupted"))
        }));
        assert!(d.input_schema["properties"]["interrupted_cause"].is_object());
        let causes = d.input_schema["$defs"]["InterruptionCauseArg"].to_string();
        for value in ["\"shutdown\"", "\"crash\"", "\"usage_limit\""] {
            assert!(
                causes.contains(value),
                "interrupted_cause lacks {value}: {causes}"
            );
        }
    }

    #[test]
    fn enum_arguments_list_their_values() {
        let d = defs().iter().find(|d| d.name == DELEGATE).unwrap();
        let text = d.input_schema.to_string();
        for value in ["queue", "reject", "accept_edits", "full_access", "codex"] {
            assert!(text.contains(value), "schema lacks {value}: {text}");
        }
    }

    #[test]
    fn delegate_help_describes_native_lineage() {
        let help = &defs()
            .iter()
            .find(|d| d.name == DELEGATE)
            .unwrap()
            .description;
        assert!(help.contains("any ancestor"), "{help}");
        assert!(help.contains("regardless of its harness"), "{help}");
        assert!(
            help.contains("legacy ancestor with no endpoint and no recorded choice"),
            "{help}"
        );
    }

    #[test]
    fn delegate_help_marks_unstarted_settings_provisional() {
        let help = &defs()
            .iter()
            .find(|d| d.name == DELEGATE)
            .unwrap()
            .description;
        assert!(help.contains("queued or starting"), "{help}");
        assert!(help.contains("provisional"), "{help}");
    }

    #[test]
    fn delegate_schema_describes_reuse_and_its_base_ref() {
        let d = defs().iter().find(|d| d.name == DELEGATE).unwrap();
        let worktree = d.input_schema["properties"]["worktree"]["description"]
            .as_str()
            .unwrap();
        let worktree = worktree.split_whitespace().collect::<Vec<_>>().join(" ");
        for part in [
            "`reuse` (take over a finished, recycled worktree",
            "warm build output",
            "falls back to a new worktree when none is recyclable",
        ] {
            assert!(
                worktree.contains(part),
                "worktree description does not explain reuse ({part}): {worktree}"
            );
        }
        let base_ref = d.input_schema["properties"]["base_ref"]["description"]
            .as_str()
            .unwrap();
        assert!(
            base_ref.contains("worktree: \"reuse\""),
            "base_ref description does not mention reuse: {base_ref}"
        );
        assert!(d.description.contains("worktree: reuse"));
    }

    /// The agent-facing skill `skills/fleet-mcp` must document every tool of
    /// this catalog, and the drift test in `fleet-mcp` (which cannot see this
    /// crate) must know the same names.
    #[test]
    fn the_fleet_mcp_skill_documents_every_session_tool() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let read = |file: &str| {
            std::fs::read_to_string(root.join(file))
                .unwrap_or_else(|e| panic!("cannot read {file}: {e}"))
        };
        let skill = [
            read("skills/fleet-mcp/SKILL.md"),
            read("skills/fleet-mcp/references/delegation.md"),
        ]
        .join("\n");
        let mentioned: std::collections::BTreeSet<&str> = skill
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .collect();
        let missing: Vec<&str> = defs()
            .iter()
            .map(|d| d.name.as_str())
            .filter(|name| !mentioned.contains(name))
            .collect();
        assert!(
            missing.is_empty(),
            "session tools {missing:?} are not documented. Update \
             skills/fleet-mcp/references/delegation.md (and SKILL.md) in the same change as \
             the catalog, and SESSION_TOOLS in crates/fleet-mcp/tests/integration/skill_drift.rs \
             (AGENTS.md, \"Rules for every change\")"
        );

        // The list the fleet-mcp drift test checks the skill's `fleet_*` names against.
        let drift_test = read("crates/fleet-mcp/tests/integration/skill_drift.rs");
        let listed: std::collections::BTreeSet<&str> = drift_test
            .split("const SESSION_TOOLS")
            .nth(1)
            .and_then(|rest| rest.split("];").next())
            .unwrap_or_default()
            .split('"')
            .skip(1)
            .step_by(2)
            .collect();
        let actual: std::collections::BTreeSet<&str> =
            defs().iter().map(|d| d.name.as_str()).collect();
        assert_eq!(
            listed, actual,
            "SESSION_TOOLS in crates/fleet-mcp/tests/integration/skill_drift.rs must list exactly the \
             tools of broker/catalog.rs (left: that list, right: the catalog)"
        );
    }
}
