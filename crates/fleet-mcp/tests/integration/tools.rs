//! The tool surface against a real `fleetd` and the fake harness.
//!
//! See `tests/common/mod.rs` for how the daemon binary is located.

#![expect(
    clippy::unwrap_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

use crate::common;

use std::collections::BTreeSet;

use common::{Env, Mcp, WAIT, fleetd_bin, temp_repo};
use fleet_client::{Client, ConnectOptions, SpawnOptions};
use fleet_core::model::OnRestart;
use fleet_protocol::ClientKind;
use serde_json::{Value, json};

use crate::expected_tools::EXPECTED_TOOLS;

#[cfg(unix)]
#[path = "../../../fleet/tests/fixtures/steer_agent.rs"]
mod steer_agent;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn harnesses_reports_unavailable_agents_in_a_separate_field() {
    let env = Env::new();
    env.append_config(
        "[antigravity]\nbinary = 'fleet-test-missing-agy-binary'\n\
         [[acp.custom]]\nid = 'custom'\ncommand = 'unused-custom'\n",
    );
    let mcp = Mcp::connect(env.options()).await;
    let result = mcp.call("fleet_harnesses", json!({})).await.ok();
    let agents = result.as_array().unwrap();
    let antigravity = agents
        .iter()
        .find(|row| row["agent"] == "antigravity")
        .unwrap();
    let custom = agents.iter().find(|row| row["agent"] == "custom").unwrap();
    assert_eq!(
        antigravity["unavailable_reason"],
        "agy executable not found; Antigravity works after agy is installed and the person restarts Fleet"
    );
    assert!(custom.get("unavailable_reason").is_none());
}

async fn fake_session(mcp: &Mcp, worktree: &str, agent: Option<&str>) -> String {
    let created = mcp
        .call(
            "fleet_session_create",
            json!({ "harness": "fake", "agent": agent, "worktree": worktree, "title": "t" }),
        )
        .await
        .ok();
    created["id"].as_str().unwrap().to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_inherits_or_replaces_project_plugins() {
    use fleet_core::mcp_servers::{McpAuth, McpServerConfig, McpServerSource, McpServerTransport};
    use fleet_core::plugins::{PluginSelection, SkillRef};

    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (project, worktree) = mcp.project_and_worktree(repo.path()).await;
    let project = project.parse().unwrap();
    let client = Client::connect(&env.paths).await.unwrap();
    let server = McpServerConfig {
        name: "docs".parse().unwrap(),
        description: None,
        transport: McpServerTransport::Stdio {
            command: "test-mcp".into(),
            args: vec![],
            env: vec![],
        },
        auth: McpAuth::None,
        source: McpServerSource::User,
    };
    client.put_mcp_server(server, None).await.unwrap();
    let mut selected = PluginSelection::of(["fleet-tools"]);
    selected.mcp_servers.push("docs".into());
    let mut cleared = selected.clone();
    cleared.enabled.clear();
    let mut defaults = selected.clone();
    defaults
        .disabled_skills
        .push(SkillRef::new("fleet-tools", "fleet-cli"));
    client
        .set_project_plugins(project, defaults.clone())
        .await
        .unwrap();

    for (mut args, expected) in [
        (json!({}), defaults.clone()),
        (json!({"plugins": []}), cleared),
        (json!({"plugins": ["fleet-tools", "fleet-tools"]}), selected),
    ] {
        args["harness"] = json!("fake");
        args["worktree"] = json!(worktree);
        let created = mcp.call("fleet_session_create", args).await.ok();
        let session = created["id"].as_str().unwrap().parse().unwrap();
        assert_eq!(
            client.session_plugins(session).await.unwrap().selection,
            expected
        );
    }

    let too_long = "a".repeat(129);
    for (name, reason) in [
        ("missing", "unknown plugin"),
        ("", "invalid plugin or skill name"),
        (too_long.as_str(), "invalid plugin or skill name"),
    ] {
        let refused = mcp
            .call(
                "fleet_session_create",
                json!({"harness": "fake", "worktree": worktree, "plugins": [name]}),
            )
            .await;
        assert!(refused.is_error, "{refused:?}");
        assert!(refused.text.contains(reason), "{refused:?}");
    }
    assert_eq!(client.project_plugins(project).await.unwrap(), defaults);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_reports_refusal_and_replays_receipt_from_plain_create() {
    use fleet_protocol::{RequestBody, RequestMeta, ResponseBody, TurnInput};

    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mut options = env.options();
    let spawn = options.spawn.take().unwrap();
    let daemon = Client::connect_or_spawn_with(&options.paths, &options.connect, &spawn)
        .await
        .unwrap();
    let mcp = Mcp::connect(options.client(daemon.clone())).await;
    let agent = "fake:preflight_compact=1";
    let mut args = json!({"harness":"fake", "agent":agent, "cwd":cwd.path(), "prompt":"/compact"});
    let refused = mcp.call("fleet_session_create", args.clone()).await.ok();
    assert_eq!(refused["initial_turn_status"], "error");
    assert_eq!(refused["initial_turn_error"]["code"], "unsupported");
    assert!(refused.get("next").is_none());

    let key = "plain-create";
    let params = serde_json::from_value(json!({
        "harness":{"kind":"fake", "agent":agent}, "cwd":cwd.path(),
        "initial_prompt":TurnInput::text("/compact"),
    }))
    .unwrap();
    // Use the old request metadata and response shape to write the ledger entry.
    let ResponseBody::Session(original) = daemon
        .request_with(
            RequestMeta::idempotent(key),
            RequestBody::CreateSession(params),
        )
        .await
        .unwrap()
    else {
        panic!("plain create must return a session row");
    };
    args["idempotency_key"] = json!(key);
    let replay = mcp.call("fleet_session_create", args).await.ok();
    assert_eq!(replay["id"], original.id.to_string());
    assert_eq!(replay["initial_turn_status"], "error");
    assert_eq!(replay["initial_turn_error"], refused["initial_turn_error"]);
    assert!(replay.get("next").is_none());
}

#[tokio::test]
async fn create_reports_unknown_with_a_legacy_daemon_reply() {
    use fleet_core::SessionId;
    use fleet_protocol::{
        Challenge, ClientMessage, Codec, DaemonInfo, Epoch, Nonce, ProtocolRange, RequestBody,
        Response, ResponseBody, ServerCodec, ServerMessage, Welcome,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_util::codec::Framed;

    let env = Env::new();
    let (client_io, server_io) = tokio::io::duplex(1 << 16);
    let server = tokio::spawn(async move {
        let mut wire = Framed::new(server_io, ServerCodec::pre_auth(Codec::MessagePack));
        wire.next().await.unwrap().unwrap().unwrap();
        wire.send(ServerMessage::Challenge(Challenge {
            nonce: Nonce::random(),
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: None,
            instance_id: None,
            server_proof: None,
            session_server_proof: None,
            remote_server_proof: None,
        }))
        .await
        .unwrap();
        wire.next().await.unwrap().unwrap().unwrap();
        wire.send(ServerMessage::Welcome(Welcome {
            protocol: ProtocolRange::CURRENT.max,
            epoch: Epoch(1),
            daemon: DaemonInfo {
                pid: std::process::id(),
                version: "legacy".into(),
                started_at: fleet_core::Timestamp(0),
                build: None,
            },
            manifest: fleet_protocol::Manifest {
                methods: vec!["create_session".into()],
                ..fleet_protocol::Manifest::default()
            },
        }))
        .await
        .unwrap();
        let id = SessionId::new();
        let session = serde_json::from_value::<fleet_core::model::Session>(json!({
            "id":id, "root":id, "depth":0, "cwd":"/", "harness":{"kind":"fake"},
            "permission_mode":"ask", "title":"legacy", "state":{"state":"idle"},
            "native":{}, "speed":"normal", "tab_order":0, "created_at":0, "last_active_at":0,
        }))
        .unwrap();
        for has_prompt in [true, false] {
            let request = loop {
                match wire.next().await.unwrap().unwrap().unwrap() {
                    ClientMessage::LeaseRenew => {}
                    ClientMessage::Request(request) => break request,
                    other => panic!("expected a create request, got {other:?}"),
                }
            };
            let RequestBody::CreateSession(params) = request.body else {
                panic!("expected the original create method");
            };
            assert_eq!(params.initial_prompt.is_some(), has_prompt);
            assert_eq!(request.meta.include_initial_turn, has_prompt);
            wire.send(ServerMessage::Response(Response::ok(
                request.id,
                ResponseBody::Session(session.clone()),
            )))
            .await
            .unwrap();
        }
    });
    let options = fleet_mcp::McpOptions::stdio(env.paths.clone()).without_spawn();
    let daemon = Client::handshake_over(client_io, b"test-token", &options.connect)
        .await
        .unwrap();
    let mcp = Mcp::connect(options.client(daemon)).await;
    for (prompt, status) in [(Some("hello"), Some(json!("unknown"))), (None, None)] {
        let args = json!({"harness":"fake", "cwd":"/", "prompt":prompt});
        let created = mcp.call("fleet_session_create", args).await.ok();
        assert_eq!(created.get("initial_turn_status"), status.as_ref());
        assert!(created.get("initial_turn_error").is_none());
        assert!(created.get("next").is_none());
    }
    server.await.unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_checks_claude_text_before_the_first_provider_message() {
    use std::os::unix::fs::PermissionsExt as _;
    let env = Env::new();
    let binary = env.dir.path().join("claude");
    std::fs::write(
        &binary,
        r"#!/usr/bin/env python3
import json, pathlib, sys
record = pathlib.Path(__file__).with_name('received.jsonl')
version = pathlib.Path(__file__).with_name('fixture-version').read_text().strip()
for line in sys.stdin:
    frame = json.loads(line)
    if frame['type'] == 'control_request':
        print(json.dumps({'type':'control_response','response':{'subtype':'success','request_id':frame['request_id'],'response':{'claude_code_version':version}}}), flush=True)
    elif frame['type'] == 'user':
        if frame['message']['content'] == 'ask about @later':
            record.with_name('later').write_text('synthetic note')
        with record.open('a') as stream:
            stream.write(line)
",
    )
    .unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
    let version = env.dir.path().join("fixture-version");
    std::fs::write(&version, "2.1.247").unwrap();
    env.append_config(&format!(
        "[claude]\nbinary = {}\n[codex]\nenabled = false\n",
        serde_json::to_string(&binary).unwrap()
    ));
    let protected = env.paths.home.join("synthetic-note");
    std::fs::write(&protected, b"fixture").unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let create = |prompt: &str| json!({"harness":"claude", "cwd":env.dir.path(), "prompt":prompt});
    let denied = mcp
        .call(
            "fleet_session_create",
            create(&format!("file://{}", protected.display())),
        )
        .await;
    assert!(denied.is_error && denied.text.contains("protected store"));
    let record = env.dir.path().join("received.jsonl");
    assert!(!record.exists());
    let denied = mcp
        .call(
            "fleet_session_create",
            create(&format!("read @{}", protected.display())),
        )
        .await;
    assert!(denied.is_error && denied.text.contains("protected store"));
    assert!(!record.exists());
    let note = env.dir.path().join("ordinary-note");
    std::fs::write(&note, b"fixture").unwrap();
    let idle = || json!({"harness":"claude", "cwd":env.dir.path()});
    let older = mcp.call("fleet_session_create", idle()).await.ok();
    let unsupported = mcp
        .call(
            "fleet_session_compact",
            json!({"session":older["id"], "instructions":"consider @ordinary-note"}),
        )
        .await;
    assert!(unsupported.is_error && unsupported.text.contains("this Claude CLI does not support safe file mentions; update Claude Code to 2.1.248 or later, or remove the @mention"));
    assert!(!record.exists());
    std::fs::write(&version, "2.1.248").unwrap();
    let session = mcp.call("fleet_session_create", idle()).await.ok();
    let denied = mcp.call("fleet_session_compact", json!({"session":session["id"], "instructions":format!("consider @{}", protected.display())})).await;
    assert!(denied.is_error && denied.text.contains("protected store"));
    assert!(!record.exists());
    let versioned_note = env.dir.path().join("notes@2.txt");
    for (name, alias) in [
        ("line\nbreak", "line-alias"),
        ("trailing ", "trailing-alias"),
    ] {
        std::fs::write(env.dir.path().join(name), b"fixture").unwrap();
        std::os::unix::fs::symlink(name, env.dir.path().join(alias)).unwrap();
        let result = mcp
            .call(
                "fleet_session_compact",
                json!({"session":session["id"], "instructions":format!("review @{alias}")}),
            )
            .await;
        assert!(
            result.is_error
                && result
                    .text
                    .contains("cannot represent the checked file location"),
            "{}",
            result.text
        );
        assert!(!record.exists());
        assert!(!result.text.contains(env.dir.path().to_str().unwrap()));
    }
    std::fs::write(&versioned_note, b"fixture").unwrap();
    for instructions in [
        "consider @ordinary-note with @team",
        "review notes@2.txt",
        &format!("review @{}", versioned_note.display()),
    ] {
        let denied = mcp
            .call(
                "fleet_session_compact",
                json!({"session":session["id"], "instructions":instructions}),
            )
            .await;
        assert!(
            denied.is_error
                && denied.text.contains(
                    "compaction instructions cannot contain @ mentions; remove the @ or rephrase"
                ),
            "{}",
            denied.text
        );
        assert!(!record.exists());
    }
    for instructions in ["keep the plan", "consider @ordinary-note"] {
        let fresh = mcp.call("fleet_session_create", idle()).await.ok();
        let accepted = mcp
            .call(
                "fleet_session_compact",
                json!({"session":fresh["id"], "instructions":instructions}),
            )
            .await
            .ok();
        assert_eq!(accepted["queued"], false);
    }
    let prompt = format!("ask @team about @{}", note.display());
    mcp.call("fleet_session_create", create(&prompt)).await.ok();
    std::os::unix::fs::symlink(&note, env.dir.path().join("note-alias")).unwrap();
    mcp.call(
        "fleet_session_create",
        create("review @./note-alias please"),
    )
    .await
    .ok();
    let late_prompt = "ask about @later";
    let late_note = env.dir.path().join("later");
    assert!(!late_note.exists());
    mcp.call("fleet_session_create", create(late_prompt))
        .await
        .ok();
    let long_name = format!("review @./{}", "n".repeat(300));
    let checkout = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink("circular-note", checkout.path().join("circular-note")).unwrap();
    let new_file = checkout.path().join("not-created.md");
    let new_file_prompt = format!("file://{} create this file", new_file.display());
    let literals = [
        "create @./notes.md",
        "Discuss @./notes.md.",
        "fix the import of @/stores/user in App.vue",
        "review @./notes.md/chapter",
        &long_name,
        "discuss @./circular-note",
    ];
    let mut refused = Vec::new();
    for (index, prompt) in literals
        .iter()
        .copied()
        .chain([new_file_prompt.as_str()])
        .enumerate()
    {
        if index == 1 {
            std::fs::write(checkout.path().join("notes.md"), b"fixture").unwrap();
        }
        let reply = mcp
            .call(
                "fleet_session_create",
                json!({"harness":"claude", "cwd":checkout.path(), "prompt":prompt}),
            )
            .await;
        if reply.is_error {
            refused.push((prompt, reply.text));
        }
    }
    assert!(refused.is_empty(), "literal prompts refused: {refused:?}");
    let received = tokio::time::timeout(WAIT, async {
        loop {
            let rows = std::fs::read_to_string(&record)
                .unwrap_or_default()
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .collect::<Vec<_>>();
            if rows.len() >= 6 + literals.len() {
                return rows;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("all user messages reached the mock");
    assert_eq!(received.len(), 6 + literals.len());
    let frame = |text: &str| {
        received
            .iter()
            .find(|row| row["message"]["content"] == text)
            .unwrap()
    };
    assert!(late_note.is_file());
    assert_eq!(
        frame(&new_file_prompt)["message"]["content"],
        new_file_prompt
    );
    assert!(!new_file.exists());
    for prompt in literals {
        assert_eq!(frame(prompt)["client_composed"], true, "{prompt}");
    }
    assert_eq!(
        frame(late_prompt)["client_composed"],
        true,
        "late name must not expand natively"
    );
    let canonical = note.canonicalize().unwrap();
    assert_eq!(
        frame(&format!("ask @team about @{}", canonical.display()))["client_composed"],
        true
    );
    assert_eq!(
        frame(&format!("review @{} please", canonical.display()))["client_composed"],
        true
    );
    assert!(
        frame("/compact keep the plan")
            .get("client_composed")
            .is_none()
    );
    assert!(
        frame(&format!("/compact consider {}", canonical.display()))
            .get("client_composed")
            .is_none()
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_compaction_returns_thread_outcomes_without_claiming_completion() {
    let env = Env::new();
    let binary = env.dir.path().join("codex");
    steer_agent::install_steering_fixture(&binary);
    std::fs::write(env.dir.path().join("reply-without-ack"), []).unwrap();
    env.append_config(&format!(
        "[codex]\nbinary = {}\n[claude]\nenabled = false\n",
        serde_json::to_string(&binary).unwrap(),
    ));
    let mcp = Mcp::connect(env.options()).await;
    let session = mcp
        .call(
            "fleet_session_create",
            json!({"harness": "codex", "cwd": env.dir.path()}),
        )
        .await
        .ok();
    let id = session["id"].as_str().unwrap();
    let submitted = mcp
        .call("fleet_session_compact", json!({"session": id}))
        .await
        .ok();
    assert_eq!(submitted["session"], id);
    assert_eq!(submitted["status"], "submitted");
    assert_eq!(submitted["observed"], false);
    assert!(submitted["warning"].as_str().unwrap().contains("interrupt"));
    assert!(submitted.get("turn").is_none() && submitted.get("queued").is_none());
    let unknown = mcp
        .call("fleet_session_compact", json!({"session": id}))
        .await
        .ok();
    assert_eq!(unknown["status"], "unknown");
    assert_eq!(unknown["observed"], true);
    assert_eq!(
        unknown["observation"],
        "Compaction observed; trigger unknown"
    );
    assert_ne!(submitted["operation"], unknown["operation"]);
    mcp.call("fleet_session_send", json!({"session": id, "text": "hold"}))
        .await
        .ok();
    let refused = mcp
        .call("fleet_session_compact", json!({"session": id}))
        .await;
    assert!(
        refused.is_error && refused.text.contains("idle session"),
        "{refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tools_list_returns_the_catalog_with_schemas_and_hints() {
    let env = Env::new();
    let mcp = Mcp::connect(env.options()).await;
    let tools = mcp.tools().await;

    let names: BTreeSet<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
    assert_eq!(
        names,
        EXPECTED_TOOLS.iter().copied().collect::<BTreeSet<_>>()
    );

    for tool in &tools {
        let schema = Value::Object((*tool.input_schema).clone());
        assert_eq!(schema["type"], "object", "{}: {schema}", tool.name);
        let description = tool.description.as_deref().unwrap_or_default();
        assert!(description.len() > 40, "{} lacks a description", tool.name);
        assert!(
            tool.annotations.is_some(),
            "{} lacks annotations",
            tool.name
        );
    }

    let by_name = |n: &str| tools.iter().find(|t| t.name == n).unwrap();
    assert!(
        by_name("fleet_harnesses")
            .description
            .as_deref()
            .unwrap()
            .contains("unavailable_reason")
    );
    for destructive in [
        "fleet_worktree_remove",
        "fleet_worktree_recycle",
        "fleet_worktree_reuse",
        "fleet_worktree_group_remove",
        "fleet_session_stop",
        "fleet_import_apply",
    ] {
        let a = by_name(destructive).annotations.as_ref().unwrap();
        assert_eq!(a.destructive_hint, Some(true), "{destructive}");
        assert_eq!(a.read_only_hint, Some(false), "{destructive}");
    }
    // A forced handoff stops background work, and a queue request makes a
    // fresh pending record each time.
    let set = by_name("fleet_session_set").annotations.as_ref().unwrap();
    assert_eq!(
        (set.destructive_hint, set.idempotent_hint),
        (Some(true), Some(false))
    );
    for read_only in [
        "fleet_status",
        "fleet_projects",
        "fleet_worktree_hints",
        "fleet_worktree_groups",
        "fleet_session_transcript",
    ] {
        let a = by_name(read_only).annotations.as_ref().unwrap();
        assert_eq!(a.read_only_hint, Some(true), "{read_only}");
    }

    // Arguments are described for the model, and unknown ones are refused.
    let create_session = Value::Object((*by_name("fleet_session_create").input_schema).clone());
    let plugins = &create_session["properties"]["plugins"];
    assert_eq!(plugins["type"], json!(["array", "null"]));
    assert_eq!(plugins["items"]["type"], "string");

    let send = Value::Object((*by_name("fleet_session_send").input_schema).clone());
    assert!(
        send["properties"]["wait"]["description"].is_string(),
        "{send}"
    );
    assert!(
        send["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "session")
    );
    assert_eq!(send["additionalProperties"], false);

    let endpoint = Value::Object((*by_name("fleet_session_endpoint").input_schema).clone());
    assert!(
        endpoint["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p == "endpoint")
    );
    assert_eq!(endpoint["additionalProperties"], false);
    assert_eq!(
        endpoint["properties"]["endpoint"]["type"],
        json!(["string", "null"])
    );

    // A harness handoff: the parameters and their kinds.
    let set = Value::Object((*by_name("fleet_session_set").input_schema).clone());
    for name in ["harness", "agent", "force", "stop_tasks", "cancel_handoff"] {
        assert!(set["properties"][name].is_object(), "{name}: {set}");
    }
    // Optional, so an explicit `false` with reaffirm_model_choice is seen.
    assert_eq!(
        set["properties"]["force"]["type"],
        json!(["boolean", "null"]),
        "{set}"
    );
    assert_eq!(
        set["properties"]["cancel_handoff"]["type"], "boolean",
        "{set}"
    );
    assert_eq!(set["additionalProperties"], false);

    let recycle = Value::Object((*by_name("fleet_worktree_recycle").input_schema).clone());
    assert!(recycle["properties"]["worktree"].is_object(), "{recycle}");
    assert!(recycle["properties"]["undo"].is_object(), "{recycle}");
    assert!(recycle["properties"]["force"].is_object(), "{recycle}");
    assert!(
        recycle["properties"]["idempotency_key"].is_object(),
        "{recycle}"
    );
    assert!(
        recycle["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "worktree")
    );
    assert_eq!(recycle["additionalProperties"], false);
    let recycle_description = by_name("fleet_worktree_recycle")
        .description
        .as_deref()
        .unwrap_or_default();
    assert!(recycle_description.contains("worktree.reuse"));
    assert!(recycle_description.contains("uncommitted"));
    assert!(recycle_description.contains("force=true"));

    let reuse = Value::Object((*by_name("fleet_worktree_reuse").input_schema).clone());
    for field in [
        "project",
        "worktree",
        "base_ref",
        "branch",
        "label",
        "create_if_none",
        "force",
        "idempotency_key",
    ] {
        assert!(
            reuse["properties"][field].is_object(),
            "missing {field}: {reuse}"
        );
    }
    assert!(
        reuse["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "project")
    );
    assert_eq!(reuse["additionalProperties"], false);
    assert!(
        reuse["properties"]["create_if_none"]["description"]
            .as_str()
            .unwrap()
            .contains("Defaults true only when")
    );
    let reuse_description = by_name("fleet_worktree_reuse")
        .description
        .as_deref()
        .unwrap_or_default();
    assert!(reuse_description.contains("worktree.reuse"));
    assert!(reuse_description.contains("force=true"));
    assert!(reuse_description.contains("uncommitted changes"));
    assert!(reuse_description.contains("target/"));
    assert!(reuse_description.contains("reuse.keep"));
    assert!(reuse_description.contains("Ready directly"));

    let hints = Value::Object((*by_name("fleet_worktree_hints").input_schema).clone());
    assert!(hints["properties"]["project"].is_object(), "{hints}");
    assert_eq!(hints["additionalProperties"], false);
    assert!(
        by_name("fleet_worktree_hints")
            .description
            .as_deref()
            .unwrap_or_default()
            .contains("worktree.reuse")
    );

    let groups = Value::Object((*by_name("fleet_worktree_groups").input_schema).clone());
    assert!(groups["properties"]["project"].is_object(), "{groups}");
    assert!(
        groups["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "project")
    );
    assert_eq!(groups["additionalProperties"], false);

    let group = Value::Object((*by_name("fleet_worktree_group").input_schema).clone());
    for field in ["worktree", "group", "clear"] {
        assert!(
            group["properties"][field].is_object(),
            "missing {field}: {group}"
        );
    }
    assert!(
        group["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "worktree")
    );
    for optional in ["group", "clear"] {
        assert!(
            !group["required"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r == optional)
        );
    }
    assert_eq!(group["additionalProperties"], false);

    let group_update =
        Value::Object((*by_name("fleet_worktree_group_update").input_schema).clone());
    for field in ["project", "group", "label", "color", "retain"] {
        assert!(
            group_update["properties"][field].is_object(),
            "missing {field}: {group_update}"
        );
    }
    for required in ["project", "group"] {
        assert!(
            group_update["required"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r == required)
        );
    }
    for optional in ["label", "color", "retain"] {
        assert!(
            !group_update["required"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r == optional)
        );
    }
    assert_eq!(group_update["additionalProperties"], false);

    let group_remove =
        Value::Object((*by_name("fleet_worktree_group_remove").input_schema).clone());
    for field in ["project", "group", "ungroup"] {
        assert!(
            group_remove["properties"][field].is_object(),
            "missing {field}: {group_remove}"
        );
    }
    for required in ["project", "group"] {
        assert!(
            group_remove["required"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r == required)
        );
    }
    assert!(
        !group_remove["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "ungroup")
    );
    assert_eq!(group_remove["additionalProperties"], false);

    let group_move = Value::Object((*by_name("fleet_worktree_group_move").input_schema).clone());
    for field in ["project", "group", "before", "after"] {
        assert!(
            group_move["properties"][field].is_object(),
            "missing {field}: {group_move}"
        );
    }
    for required in ["project", "group"] {
        assert!(
            group_move["required"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r == required)
        );
    }
    for optional in ["before", "after"] {
        assert!(
            !group_move["required"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r == optional)
        );
    }
    assert_eq!(group_move["additionalProperties"], false);

    let create = Value::Object((*by_name("fleet_worktree_create").input_schema).clone());
    assert!(create["properties"]["group"].is_object(), "{create}");
    assert!(
        !create["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "group")
    );

    let sessions = Value::Object((*by_name("fleet_sessions").input_schema).clone());
    assert!(
        sessions["properties"]["interrupted_cause"].is_object(),
        "{sessions}"
    );
    assert!(
        sessions["required"].as_array().is_none_or(|required| {
            !required
                .iter()
                .any(|required| required == "interrupted_cause")
        }),
        "{sessions}"
    );
    let causes: Vec<_> = sessions["$defs"]["InterruptionCauseArg"]["oneOf"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|variant| variant["const"].as_str())
        .collect();
    assert_eq!(causes, ["shutdown", "crash", "usage_limit"], "{sessions}");

    let resume =
        Value::Object((*by_name("fleet_sessions_resume_interrupted").input_schema).clone());
    for field in ["sessions", "all", "cause", "continue"] {
        assert!(
            resume["properties"][field].is_object(),
            "missing {field}: {resume}"
        );
        assert!(
            resume["required"]
                .as_array()
                .is_none_or(|required| { !required.iter().any(|required| required == field) }),
            "{field} must be optional: {resume}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worktree_groups_are_created_assigned_counted_and_removed_over_mcp() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (project, worktree) = mcp.project_and_worktree(repo.path()).await;

    let created = mcp
        .call(
            "fleet_worktree_group_update",
            json!({ "project": project, "group": "Review", "color": "categorical_2", "retain": true }),
        )
        .await
        .ok();
    assert_eq!(created["label"], "Review", "{created}");
    assert_eq!(created["color"], "categorical_2", "{created}");

    let assigned = mcp
        .call(
            "fleet_worktree_group",
            json!({ "worktree": worktree, "group": "Review" }),
        )
        .await
        .ok();
    assert_eq!(assigned["group"]["id"], created["id"], "{assigned}");
    assert_eq!(assigned["group"]["label"], "Review", "{assigned}");
    let listed_worktrees = mcp
        .call("fleet_worktrees", json!({ "project": project }))
        .await
        .ok();
    assert_eq!(listed_worktrees["items"][0]["group"]["id"], created["id"]);
    assert_eq!(listed_worktrees["items"][0]["group"]["label"], "Review");

    let groups = mcp
        .call("fleet_worktree_groups", json!({ "project": project }))
        .await
        .ok();
    assert_eq!(groups.as_array().unwrap().len(), 1, "{groups}");
    assert_eq!(groups[0]["id"], created["id"]);
    assert_eq!(groups[0]["worktrees"], 1);

    let second_group = mcp
        .call(
            "fleet_worktree_group_update",
            json!({ "project": project, "group": "Build", "retain": true }),
        )
        .await
        .ok();
    let moved = mcp
        .call(
            "fleet_worktree_group_move",
            json!({ "project": project, "group": "Build", "before": "Review" }),
        )
        .await
        .ok();
    assert_eq!(moved["ok"], true);
    let groups = mcp
        .call("fleet_worktree_groups", json!({ "project": project }))
        .await
        .ok();
    assert_eq!(groups[0]["id"], second_group["id"], "{groups}");
    assert_eq!(groups[1]["id"], created["id"], "{groups}");

    for args in [
        json!({ "worktree": worktree }),
        json!({ "worktree": worktree, "group": "Review", "clear": true }),
        json!({ "worktree": worktree, "group": "  " }),
        json!({ "worktree": worktree, "clear": false }),
    ] {
        let out = mcp.call("fleet_worktree_group", args.clone()).await;
        assert!(
            out.is_error,
            "accepted invalid arguments {args}: {}",
            out.text
        );
        assert!(out.text.contains("invalid arguments"), "{}", out.text);
    }

    let refused = mcp
        .call(
            "fleet_worktree_group_remove",
            json!({ "project": project, "group": "Review" }),
        )
        .await;
    assert!(refused.is_error, "non-empty group removal should fail");
    let removed = mcp
        .call(
            "fleet_worktree_group_remove",
            json!({ "project": project, "group": "Review", "ungroup": true }),
        )
        .await;
    assert!(!removed.is_error, "{}", removed.text);

    // An anchor can be a worktree slug, and a name that is both a group label
    // and a worktree slug is refused rather than guessed.
    let slug = listed_worktrees["items"][0]["slug"]
        .as_str()
        .unwrap()
        .to_owned();
    let moved = mcp
        .call(
            "fleet_worktree_group_move",
            json!({ "project": project, "group": "Build", "after": slug }),
        )
        .await
        .ok();
    assert_eq!(moved["ok"], true);
    mcp.call(
        "fleet_worktree_group_update",
        json!({ "project": project, "group": slug, "retain": true }),
    )
    .await
    .ok();
    let ambiguous = mcp
        .call(
            "fleet_worktree_group_move",
            json!({ "project": project, "group": "Build", "before": slug }),
        )
        .await;
    assert!(ambiguous.is_error, "{}", ambiguous.text);
    assert!(ambiguous.text.contains("use an id"), "{}", ambiguous.text);

    let created_worktree = mcp
        .call(
            "fleet_worktree_create",
            json!({ "project": project, "group": "Build" }),
        )
        .await
        .ok();
    assert_eq!(
        created_worktree["worktree"]["group"]["id"],
        second_group["id"]
    );
    assert_eq!(created_worktree["worktree"]["group"]["label"], "Build");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_auth_switch_resolves_profiles_and_resumes_the_same_conversation() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let client = Client::connect_or_spawn_with(
        &env.paths,
        &ConnectOptions::new(ClientKind::Cli, "session-endpoint-test"),
        &SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT),
    )
    .await
    .unwrap();
    let endpoint = fleet_core::EndpointId::new();
    client.put_endpoint(serde_json::from_value(json!({
        "id": endpoint, "name": "session-auth", "api": "anthropic", "base_url": "http://127.0.0.1:1",
    })).unwrap()).await.unwrap();
    let created = client
        .create_session(
            serde_json::from_value(json!({
                "harness": {"kind": "fake"}, "cwd": cwd.path(), "endpoint": endpoint,
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let native = created.native.clone();
    let session = created.id.to_string();
    let mcp = Mcp::connect(env.options()).await;

    for profile in ["session-auth".to_owned(), endpoint.to_string()] {
        let unchanged = mcp
            .call(
                "fleet_session_endpoint",
                json!({
                    "session": session, "endpoint": profile,
                }),
            )
            .await
            .ok();
        assert_eq!(unchanged["state"], "idle", "{unchanged}");
        assert_eq!(unchanged["endpoint"], endpoint.to_string());
    }
    let missing = mcp
        .call(
            "fleet_session_endpoint",
            json!({
                "session": session, "endpoint": "missing-profile",
            }),
        )
        .await;
    assert!(missing.is_error);
    assert!(
        missing.text.contains("no endpoint profile"),
        "{}",
        missing.text
    );
    assert_eq!(
        client.get_session(created.id).await.unwrap().endpoint,
        Some(endpoint)
    );

    let switched = mcp
        .call(
            "fleet_session_endpoint",
            json!({
                "session": session, "endpoint": null, "idempotency_key": "switch-native",
            }),
        )
        .await
        .ok();
    assert_eq!(switched["endpoint"], Value::Null);
    assert_eq!(switched["state"], "parked");
    let repeated = mcp
        .call(
            "fleet_session_endpoint",
            json!({
                "session": session, "endpoint": null,
            }),
        )
        .await
        .ok();
    assert_eq!(repeated["state"], "parked");
    mcp.call(
        "fleet_session_send",
        json!({
            "session": session, "text": "continue after auth switch", "wait": true,
        }),
    )
    .await
    .ok();
    let resumed = client.get_session(created.id).await.unwrap();
    assert!(matches!(
        resumed.state,
        fleet_core::model::SessionState::Idle
    ));
    assert_eq!(resumed.endpoint, None);
    assert_eq!(resumed.native, native);
    let shown = mcp
        .call("fleet_session", json!({"session": session}))
        .await
        .ok();
    assert_eq!(shown["endpoint"], Value::Null);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projects_worktrees_and_sessions_end_to_end() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;

    // Starts the daemon on demand.
    let status = mcp.call("fleet_status", json!({})).await.ok();
    assert!(status["pid"].as_u64().unwrap() > 0, "{status}");
    assert_eq!(status["projects"], 0);

    let project = mcp
        .call(
            "fleet_project_add",
            json!({ "path": repo.path(), "name": "demo" }),
        )
        .await
        .ok();
    let project_id = project["id"].as_str().unwrap().to_owned();
    assert!(project_id.starts_with("prj_"));
    assert_eq!(project["name"], "demo");
    assert_eq!(project["default_branch"], "main");

    let projects = mcp.call("fleet_projects", json!({})).await.ok();
    assert_eq!(projects["items"].as_array().unwrap().len(), 1);
    assert!(projects.get("next_cursor").is_none());

    // The checkout is ready when the call returns.
    let created = mcp
        .call(
            "fleet_worktree_create",
            json!({ "project": project_id, "slug": "feature-x" }),
        )
        .await
        .ok();
    let worktree = &created["worktree"];
    assert_eq!(worktree["state"], "ready", "{created}");
    assert_eq!(worktree["slug"], "feature-x");
    let worktree_id = worktree["id"].as_str().unwrap().to_owned();
    assert!(std::path::Path::new(worktree["path"].as_str().unwrap()).is_dir());

    let listed = mcp
        .call("fleet_worktrees", json!({ "project": project_id }))
        .await
        .ok();
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);
    assert_eq!(listed["items"][0]["id"], worktree_id.as_str());

    let session_id = fake_session(&mcp, &worktree_id, None).await;
    assert!(session_id.starts_with("ses_"));

    // Send with wait: the reply comes back with the outcome.
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session_id, "text": "hello fleet", "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "completed", "{sent}");
    assert_eq!(sent["reply"], "echo: hello fleet");
    assert!(sent.get("pending_approvals").is_none());

    // A second turn, then the transcript is newest-last and bounded.
    let again = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session_id, "text": "second", "wait": true }),
        )
        .await
        .ok();
    assert_eq!(again["reply"], "echo: second");
    let transcript = mcp
        .call(
            "fleet_session_transcript",
            json!({ "session": session_id, "limit": 3 }),
        )
        .await
        .ok();
    let items = transcript["items"].as_array().unwrap();
    assert_eq!(items.len(), 3, "{transcript}");
    let last = items
        .iter()
        .rev()
        .find(|i| i["role"] == "assistant")
        .unwrap();
    assert_eq!(last["role"], "assistant");
    assert_eq!(last["text"], "echo: second");
    assert!(transcript["older_cursor"].is_string(), "{transcript}");
    let older = mcp
        .call(
            "fleet_session_transcript",
            json!({ "session": session_id, "limit": 10, "before": transcript["older_cursor"] }),
        )
        .await
        .ok();
    assert_eq!(
        older["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["role"] == "user")
            .unwrap()["text"],
        "hello fleet"
    );
    assert!(older.get("older_cursor").is_none(), "{older}");

    // Files attach by absolute path; the transcript names them.
    let notes = repo.path().join("notes.txt");
    std::fs::write(&notes, "remember\n").unwrap();
    let attached = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session_id, "text": "read this", "wait": true,
                    "attachments": [notes.to_str().unwrap()] }),
        )
        .await
        .ok();
    assert_eq!(attached["reply"], "echo: read this", "{attached}");
    let tail = mcp
        .call(
            "fleet_session_transcript",
            json!({ "session": session_id, "limit": 3 }),
        )
        .await
        .ok();
    let user = tail["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["role"] == "user")
        .unwrap()["text"]
        .as_str()
        .unwrap();
    assert!(
        user.starts_with("read this\n[attachment notes.txt (file, 9 B) ")
            && user.ends_with("/notes.txt]"),
        "{tail}"
    );
    let relative = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session_id, "text": "x", "attachments": ["notes.txt"] }),
        )
        .await;
    assert!(
        relative.is_error && relative.text.contains("absolute"),
        "{relative:?}"
    );

    // Long text is truncated with a note.
    let tiny = mcp
        .call(
            "fleet_session_transcript",
            json!({ "session": session_id, "limit": 1, "max_chars": 100 }),
        )
        .await
        .ok();
    assert_eq!(tiny["items"].as_array().unwrap().len(), 1);

    let got = mcp
        .call("fleet_session", json!({ "session": session_id }))
        .await
        .ok();
    assert_eq!(got["state"], "idle");
    assert_eq!(got["harness"], "fake");
    assert_eq!(got["worktree"], worktree_id.as_str());

    let sessions = mcp
        .call(
            "fleet_sessions",
            json!({ "worktree": worktree_id, "states": ["idle"], "limit": 10 }),
        )
        .await
        .ok();
    assert_eq!(sessions["items"].as_array().unwrap().len(), 1);
    let none = mcp
        .call("fleet_sessions", json!({ "states": ["failed"] }))
        .await
        .ok();
    assert_eq!(none["items"], json!([]));

    mcp.call("fleet_session_park", json!({ "session": session_id }))
        .await
        .ok();
    let parked = mcp
        .call("fleet_session", json!({ "session": session_id }))
        .await
        .ok();
    assert_eq!(parked["state"], "parked");

    // Stop, then remove the worktree.
    mcp.call("fleet_session_stop", json!({ "session": session_id }))
        .await
        .ok();
    let stopped = mcp
        .call("fleet_session", json!({ "session": session_id }))
        .await
        .ok();
    assert_eq!(stopped["state"], "stopped");

    // A stopped session with a native id can be resumed: its agent is back on
    // the conversation, idle, with nothing sent. Stop it again so the
    // worktree can go.
    let resumed = mcp
        .call("fleet_session_resume", json!({ "session": session_id }))
        .await
        .ok();
    assert_eq!(resumed["state"], "idle");
    assert_eq!(resumed["resumed"], json!([session_id]));
    mcp.call("fleet_session_stop", json!({ "session": session_id }))
        .await
        .ok();
    // Sending to a stopped session resumes it and runs the message as the
    // turn: one rule, no resume first.
    let back = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session_id, "text": "back again", "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(back["reply"], "echo: back again", "{back}");
    // A settled session with a turn behind it forks into a new idle session
    // beside it; each call is a new fork.
    let fork = mcp
        .call("fleet_session_fork", json!({ "session": session_id }))
        .await
        .ok();
    assert_eq!(fork["state"], "idle", "{fork}");
    assert_ne!(fork["id"], json!(session_id));
    assert!(
        fork["title"]
            .as_str()
            .is_some_and(|t| t.ends_with(" (fork)")),
        "{fork}"
    );
    // A fork that has not finished a turn of its own still has its source's.
    let again = mcp
        .call("fleet_session_fork", json!({ "session": fork["id"] }))
        .await
        .ok();
    for id in [&fork["id"], &again["id"]] {
        mcp.call("fleet_session_stop", json!({ "session": id }))
            .await
            .ok();
    }
    mcp.call("fleet_session_stop", json!({ "session": session_id }))
        .await
        .ok();
    let removed = mcp
        .call("fleet_worktree_remove", json!({ "worktree": worktree_id }))
        .await;
    removed.ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sessions_interrupted_filter_exposes_the_record() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "cwd": cwd.path(),
                "title": "interrupted session"
            }),
        )
        .await
        .ok();
    let session_id = created["id"].as_str().unwrap().to_owned();

    let client = Client::connect_or_spawn_with(
        &env.paths,
        &ConnectOptions::new(ClientKind::Cli, "interrupted-filter-test"),
        &SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT),
    )
    .await
    .unwrap();
    client
        .set_on_restart(Some(OnRestart::Manual))
        .await
        .unwrap();
    client.shutdown_and_wait(WAIT).await.unwrap();

    let filtered = mcp
        .call("fleet_sessions", json!({ "interrupted": true }))
        .await
        .ok();
    assert_eq!(filtered["items"].as_array().unwrap().len(), 1, "{filtered}");
    assert_eq!(filtered["items"][0]["id"], session_id);
    let record = &filtered["items"][0]["interrupted"];
    assert!(record["at"].as_i64().is_some(), "{record}");
    assert_eq!(record["cause"], "shutdown");
    assert_eq!(record["mid_turn"], false);
    assert!(record.get("resume_error").is_none());

    // The non-filtered management listing still exposes the record on the row.
    let all = mcp.call("fleet_sessions", json!({})).await.ok();
    assert_eq!(all["items"][0]["id"], session_id);
    assert_eq!(all["items"][0]["interrupted"]["cause"], "shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_reports_the_turn_interrupted_by_daemon_shutdown() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake", "agent": "fake:tools=1,approval=1", "cwd": cwd.path(),
            }),
        )
        .await
        .ok();
    let id = &created["id"];
    let client = Client::connect_or_spawn_with(
        &env.paths,
        &ConnectOptions::new(ClientKind::Cli, "shutdown-wait-test"),
        &SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT),
    )
    .await
    .unwrap();
    client
        .set_on_restart(Some(OnRestart::Manual))
        .await
        .unwrap();
    let first = mcp
        .call(
            "fleet_session_send",
            json!({"session":id,"text":"previous reply","wait":true}),
        )
        .await
        .ok();
    assert_eq!(first["status"], "awaiting_approval");
    let approval = &first["pending_approvals"][0];
    let allow = approval["options"]
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["effect"] == "allow_once")
        .unwrap();
    let previous = mcp
        .call(
            "fleet_session_approve",
            json!({"session":id,"request":approval["request"],"option":allow["id"],"wait":true}),
        )
        .await
        .ok();
    assert_eq!(previous["status"], "completed", "{previous}");
    assert!(previous["reply"].is_string());
    let running = mcp
        .call(
            "fleet_session_send",
            json!({"session":id,"text":"cancel at shutdown","wait":true}),
        )
        .await
        .ok();
    assert_eq!(running["status"], "awaiting_approval", "{running}");
    client.shutdown_and_wait(WAIT).await.unwrap();
    let waited = mcp
        .call("fleet_session_wait", json!({"session":id}))
        .await
        .ok();
    assert_eq!(waited["status"], "interrupted", "{waited}");
    assert_eq!(waited["turn"], running["turn"]);
    assert!(waited.get("reply").is_none(), "{waited}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worktree_metadata_is_set_listed_and_cleared_over_mcp() {
    let env = Env::new();
    let repo = temp_repo();
    common::git(repo.path(), &["branch", "parent"]);
    common::git(repo.path(), &["commit", "--allow-empty", "-m", "main tip"]);
    let mcp = Mcp::connect(env.options()).await;
    let (project, worktree) = mcp.project_and_worktree(repo.path()).await;
    let label_in_list = |listed: &Value| listed["items"][0].get("label").cloned();

    let listed = mcp
        .call("fleet_worktrees", json!({ "project": project }))
        .await
        .ok();
    assert_eq!(label_in_list(&listed), None, "no label, no key: {listed}");
    let own_branch = format!(
        "refs/heads/{}",
        listed["items"][0]["branch"].as_str().unwrap()
    );
    assert!(
        mcp.call(
            "fleet_worktree_set_base",
            json!({"worktree": worktree, "base_branch": own_branch})
        )
        .await
        .is_error,
        "a worktree cannot track its own local branch"
    );

    // Set: trimmed, answered with the worktree, and listed.
    let set = mcp
        .call(
            "fleet_worktree_label",
            json!({ "worktree": worktree, "label": "  Fix login  " }),
        )
        .await
        .ok();
    assert_eq!(set["label"], "Fix login", "{set}");
    assert_eq!(set["id"], worktree.as_str());
    let listed = mcp
        .call("fleet_worktrees", json!({ "project": project }))
        .await
        .ok();
    assert_eq!(label_in_list(&listed), Some(json!("Fix login")));

    // The rules and the arguments are enforced, and the label stays.
    for args in [
        json!({ "worktree": worktree, "label": "x".repeat(121) }),
        json!({ "worktree": worktree, "label": "two\nlines" }),
        json!({ "worktree": worktree }),
        json!({ "worktree": worktree, "label": "  " }),
        json!({ "worktree": worktree, "label": "both", "clear": true }),
        json!({ "worktree": "not-an-id", "label": "x" }),
    ] {
        assert!(
            mcp.call("fleet_worktree_label", args.clone())
                .await
                .is_error,
            "{args}"
        );
    }
    let listed = mcp
        .call("fleet_worktrees", json!({ "project": project }))
        .await
        .ok();
    assert_eq!(label_in_list(&listed), Some(json!("Fix login")));

    // Clear.
    let cleared = mcp
        .call(
            "fleet_worktree_label",
            json!({ "worktree": worktree, "clear": true }),
        )
        .await
        .ok();
    assert!(cleared.get("label").is_none(), "{cleared}");
    let listed = mcp
        .call("fleet_worktrees", json!({ "project": project }))
        .await
        .ok();
    assert_eq!(label_in_list(&listed), None);

    let initial = mcp
        .call("fleet_worktree_get_base", json!({"worktree": worktree}))
        .await
        .ok();
    assert_eq!(initial["worktree"], worktree);
    assert!(initial.get("base_branch").is_some());
    assert!(initial.get("effective_base").is_some());
    let base = mcp
        .call(
            "fleet_worktree_set_base",
            json!({
                "worktree": worktree, "base_branch": "parent",
            }),
        )
        .await
        .ok();
    assert_eq!(base["base_branch"], "refs/remotes/origin/parent");
    let listed = mcp
        .call("fleet_worktrees", json!({"project": project}))
        .await
        .ok();
    assert_eq!(
        listed["items"][0]["base_branch"],
        "refs/remotes/origin/parent"
    );
    for args in [
        json!({"worktree": worktree}),
        json!({"worktree": worktree, "base_branch": null}),
        json!({"worktree": worktree, "base_branch": ""}),
        json!({"worktree": worktree, "base_branch": "refs/heads/does-not-exist"}),
        json!({"worktree": worktree, "base_branch": "main", "clear": true}),
        json!({"worktree": worktree, "base_branch": "main", "session": "ses_example"}),
    ] {
        assert!(
            mcp.call("fleet_worktree_set_base", args.clone())
                .await
                .is_error,
            "{args}"
        );
    }
    let read = mcp
        .call("fleet_worktree_get_base", json!({"worktree": worktree}))
        .await
        .ok();
    assert_eq!(read["base_branch"], "refs/remotes/origin/parent");
    let cleared = mcp
        .call(
            "fleet_worktree_set_base",
            json!({"worktree": worktree, "clear": true}),
        )
        .await
        .ok();
    assert!(cleared["base_branch"].is_null());
    let default = mcp
        .call(
            "fleet_worktree_set_base",
            json!({"worktree": worktree, "base_branch": "main"}),
        )
        .await
        .ok();
    assert!(default["base_branch"].is_null());

    let path = std::path::Path::new(listed["items"][0]["path"].as_str().unwrap());
    common::git(path, &["checkout", "--detach"]);
    let client = Client::connect_or_spawn_with(
        &env.paths,
        &ConnectOptions::new(ClientKind::Cli, "base-detached-test"),
        &SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT),
    )
    .await
    .unwrap();
    let id = worktree.parse().unwrap();
    client.refresh_worktree_status(vec![id]).await.unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if client
                .all_worktrees(None)
                .await
                .unwrap()
                .iter()
                .any(|entry| {
                    entry.worktree.id == id
                        && entry.status.as_ref().is_some_and(|status| {
                            status.head.is_some() && status.checked_out_branch().is_none()
                        })
                })
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let detached = mcp
        .call(
            "fleet_worktree_set_base",
            json!({"worktree": worktree, "base_branch": own_branch}),
        )
        .await;
    assert!(
        !detached.is_error,
        "a detached checkout may compare its former branch: {detached:?}"
    );
    assert_eq!(detached.ok()["base_branch"], own_branch);

    let mirror = client
        .all_projects()
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.id.to_string() == project)
        .unwrap()
        .mirror_path;
    common::git(
        &mirror,
        &[
            "update-ref",
            "refs/heads/main",
            "refs/remotes/origin/parent",
        ],
    );
    let local = mcp
        .call(
            "fleet_worktree_set_base",
            json!({"worktree": worktree, "base_branch": "refs/heads/main"}),
        )
        .await
        .ok();
    assert_eq!(local["base_branch"], "refs/heads/main");
    assert_eq!(local["effective_base"], "refs/heads/main");
    common::git(&mirror, &["update-ref", "-d", "refs/remotes/origin/main"]);
    let fallback = mcp
        .call(
            "fleet_worktree_set_base",
            json!({"worktree": worktree, "base_branch": "refs/heads/main"}),
        )
        .await
        .ok();
    assert!(
        fallback["base_branch"].is_null(),
        "the resolved local default clears its override: {fallback}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approval_flow_pauses_the_turn_and_resumes_after_approve() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let session = fake_session(&mcp, &worktree, Some("fake:tools=1,approval=1")).await;

    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": "go", "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "awaiting_approval", "{sent}");
    let pending = sent["pending_approvals"].as_array().unwrap();
    assert_eq!(pending.len(), 1, "{sent}");
    let request = pending[0]["request"].as_str().unwrap().to_owned();
    assert!(request.starts_with("req_"));
    assert_eq!(pending[0]["kind"], "tool");
    let options = pending[0]["options"].as_array().unwrap();
    let allow = options
        .iter()
        .find(|o| o["effect"] == "allow_once")
        .expect("an allow option")["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // The state is visible, with the approval, from another call.
    let state = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert_eq!(state["state"], "awaiting_approval", "{state}");
    assert_eq!(state["pending_approvals"][0]["request"], request.as_str());

    // `fleet_session_wait` reports the same approval without blocking.
    let waiting = mcp
        .call(
            "fleet_session_wait",
            json!({ "session": session, "timeout_s": 5 }),
        )
        .await
        .ok();
    assert_eq!(waiting["status"], "awaiting_approval", "{waiting}");
    assert_eq!(waiting["pending_approvals"][0]["request"], request.as_str());

    // A bad option is rejected with the valid ones listed.
    let bad = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": session, "request": request, "option": "nope" }),
        )
        .await;
    assert!(bad.is_error, "{}", bad.text);
    assert!(bad.text.contains(&format!("`{allow}`")), "{}", bad.text);

    // Approve by option id and follow the turn to its end.
    let done = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": session, "request": request, "option": allow,
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(done["status"], "completed", "{done}");
    assert_eq!(done["reply"], "echo: go");

    let idle = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert_eq!(idle["state"], "idle");

    // Answering again fails with an actionable message.
    let again = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": session, "request": request, "effect": "allow_once" }),
        )
        .await;
    assert!(again.is_error, "{}", again.text);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approve_by_effect_and_deny() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let session = fake_session(&mcp, &worktree, Some("fake:tools=1,approval=1")).await;
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": "go", "wait": true }),
        )
        .await
        .ok();
    let request = sent["pending_approvals"][0]["request"]
        .as_str()
        .unwrap()
        .to_owned();
    let denied = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": session, "request": request, "effect": "deny_once",
                    "message": "not now", "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    // The turn ends one way or another; it never hangs on the approval.
    assert_ne!(denied["status"], "timeout", "{denied}");
    assert_ne!(denied["status"], "awaiting_approval", "{denied}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_turn_times_out_and_can_be_awaited_later() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let session = fake_session(&mcp, &worktree, Some("fake:chunks=4,interval_ms=700")).await;

    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": "slow", "wait": true, "timeout_s": 1 }),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "timeout", "{sent}");
    assert!(
        sent["next"]
            .as_str()
            .unwrap()
            .contains("fleet_session_wait")
    );

    let waited = mcp
        .call(
            "fleet_session_wait",
            json!({ "session": session, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(waited["status"], "completed", "{waited}");
    assert_eq!(waited["reply"], "echo: slow");

    // Idle sessions answer immediately with their last reply.
    let idle = mcp
        .call("fleet_session_wait", json!({ "session": session }))
        .await
        .ok();
    assert_eq!(idle["status"], "idle", "{idle}");
    assert_eq!(idle["reply"], "echo: slow");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_without_wait_returns_the_turn_and_interrupt_works() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let session = fake_session(&mcp, &worktree, Some("fake:chunks=4,interval_ms=500")).await;

    let started = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": "x" }),
        )
        .await
        .ok();
    assert_eq!(started["status"], "started");
    assert!(started["turn"].as_str().unwrap().starts_with("turn_"));

    mcp.call("fleet_session_interrupt", json!({ "session": session }))
        .await
        .ok();
    let done = mcp
        .call(
            "fleet_session_wait",
            json!({ "session": session, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert!(
        matches!(
            done["status"].as_str(),
            Some("interrupted" | "idle" | "completed")
        ),
        "{done}"
    );
}

/// Existing worktrees are found and tracked only when asked: adding a project
/// reports nothing about them, `fleet_worktree_scan` lists them, and
/// `fleet_worktree_attach` takes paths and/or everything a fresh scan finds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn existing_worktrees_are_scanned_and_attached_only_on_request() {
    let env = Env::new();
    let repo = temp_repo();
    let repo_path = repo.path().canonicalize().unwrap();
    let linked = |name: &str| {
        let path = repo_path.with_file_name(format!(
            "{}-{name}",
            repo_path.file_name().unwrap().to_string_lossy()
        ));
        common::git(
            &repo_path,
            &["worktree", "add", "-q", "-b", name, path.to_str().unwrap()],
        );
        path
    };
    let (a, b) = (linked("feat-a"), linked("feat-b"));
    let mcp = Mcp::connect(env.options()).await;

    // Adding the project neither scans nor tracks.
    let project = mcp
        .call(
            "fleet_project_add",
            json!({ "path": repo_path, "name": "demo" }),
        )
        .await
        .ok();
    assert!(project.get("existing_worktrees").is_none(), "{project}");
    let project_id = project["id"].as_str().unwrap().to_owned();
    let none = mcp
        .call("fleet_worktrees", json!({ "project": project_id }))
        .await
        .ok();
    assert_eq!(none["items"], json!([]));

    // The scan lists three, none tracked, and changes nothing.
    let scan = mcp
        .call("fleet_worktree_scan", json!({ "project": project_id }))
        .await
        .ok();
    assert_eq!(scan["total"], 3, "{scan}");
    assert_eq!(scan["attachable"], 3);
    let listed = scan["worktrees"].as_array().unwrap();
    assert!(listed.iter().all(|w| w.get("tracked").is_none()), "{scan}");
    assert_eq!(listed[0]["main_checkout"], true);
    assert!(listed.iter().any(|w| w["branch"] == "feat-a"));
    let still_none = mcp
        .call("fleet_worktrees", json!({ "project": project_id }))
        .await
        .ok();
    assert_eq!(still_none["items"], json!([]));

    // Attach one by path; a bad path is reported, not fatal.
    let foreign = temp_repo();
    let one = mcp
        .call(
            "fleet_worktree_attach",
            json!({ "project": project_id, "paths": [a, foreign.path()] }),
        )
        .await
        .ok();
    assert_eq!(one["attached"], 1, "{one}");
    assert_eq!(one["failed"], 1);
    assert_eq!(one["worktrees"][0]["branch"], "feat-a");
    assert!(
        one["errors"][0]["error"]
            .as_str()
            .unwrap()
            .contains("not a worktree"),
        "{one}"
    );

    // `all` takes whatever a fresh scan finds untracked (here: the main
    // checkout and feat-b); asking again finds nothing new.
    let all = mcp
        .call(
            "fleet_worktree_attach",
            json!({ "project": project_id, "all": true }),
        )
        .await
        .ok();
    assert_eq!(all["attached"], 2, "{all}");
    assert_eq!(all["already_attached"], 0);
    let again = mcp
        .call(
            "fleet_worktree_attach",
            json!({ "project": project_id, "all": true, "paths": [b] }),
        )
        .await
        .ok();
    assert_eq!(again["attached"], 0, "{again}");
    assert_eq!(again["already_attached"], 1);
    let after = mcp
        .call("fleet_worktree_scan", json!({ "project": project_id }))
        .await
        .ok();
    assert_eq!(after["attachable"], 0);
    assert!(
        after["worktrees"]
            .as_array()
            .unwrap()
            .iter()
            .all(|w| w["tracked"].is_string()),
        "{after}"
    );
    let tracked = mcp
        .call("fleet_worktrees", json!({ "project": project_id }))
        .await
        .ok();
    assert_eq!(tracked["items"].as_array().unwrap().len(), 3);

    // Arguments are checked.
    for args in [
        json!({ "project": project_id }),
        json!({ "project": project_id, "paths": ["relative/wt"] }),
        json!({ "project": "wt_nope", "all": true }),
    ] {
        assert!(mcp.call("fleet_worktree_attach", args).await.is_error);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutations_honor_idempotency_keys() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let args = json!({ "path": repo.path(), "idempotency_key": "add-1" });
    let first = mcp.call("fleet_project_add", args.clone()).await.ok();
    let second = mcp.call("fleet_project_add", args).await.ok();
    assert_eq!(first["id"], second["id"]);
    let projects = mcp.call("fleet_projects", json!({})).await.ok();
    assert_eq!(projects["items"].as_array().unwrap().len(), 1);

    let bad = mcp
        .call(
            "fleet_project_add",
            json!({ "path": repo.path(), "idempotency_key": "" }),
        )
        .await;
    assert!(bad.is_error);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_arguments_and_daemon_errors_are_actionable_tool_errors() {
    let env = Env::new();
    let mcp = Mcp::connect(env.options()).await;

    let relative = mcp
        .call("fleet_project_add", json!({ "path": "relative/repo" }))
        .await;
    assert!(relative.is_error);
    assert!(relative.text.contains("absolute"), "{}", relative.text);

    let neither = mcp.call("fleet_project_add", json!({})).await;
    assert!(neither.is_error);
    assert!(neither.text.contains("path"), "{}", neither.text);

    let bad_id = mcp
        .call("fleet_session", json!({ "session": "wt_nope" }))
        .await;
    assert!(bad_id.is_error);
    assert!(bad_id.text.contains("ses_"), "{}", bad_id.text);

    let no_where = mcp
        .call("fleet_session_create", json!({ "harness": "fake" }))
        .await;
    assert!(no_where.is_error);
    assert!(no_where.text.contains("worktree"), "{}", no_where.text);

    let missing = mcp
        .call(
            "fleet_session",
            json!({ "session": fleet_core::SessionId::new().to_string() }),
        )
        .await;
    assert!(missing.is_error);
    assert!(
        missing.text.contains("fleet_sessions"),
        "NotFound should say how to list ids: {}",
        missing.text
    );

    let empty_text = mcp
        .call(
            "fleet_session_send",
            json!({ "session": fleet_core::SessionId::new().to_string(), "text": "  " }),
        )
        .await;
    assert!(empty_text.is_error);
    assert!(empty_text.text.contains("text"), "{}", empty_text.text);

    let bad_slug = mcp
        .call(
            "fleet_worktree_create",
            json!({ "project": fleet_core::ProjectId::new().to_string(), "slug": "Bad Slug" }),
        )
        .await;
    assert!(bad_slug.is_error);
    assert!(bad_slug.text.contains("slug"), "{}", bad_slug.text);

    // Unknown argument names are protocol-level invalid params.
    let result = mcp
        .client
        .call_tool(
            rmcp::model::CallToolRequestParams::new("fleet_projects")
                .with_arguments(serde_json::Map::from_iter([("bogus".to_owned(), json!(1))])),
        )
        .await;
    assert!(result.is_err() || result.unwrap().is_error == Some(true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_daemon_is_a_clear_tool_error_when_spawning_is_off() {
    let env = Env::new();
    let mcp = Mcp::connect(env.options().without_spawn()).await;
    let out = mcp.call("fleet_status", json!({})).await;
    assert!(out.is_error);
    assert!(out.text.contains("not running"), "{}", out.text);
    assert!(out.text.contains("fleetd"), "{}", out.text);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resources_mirror_the_query_tools() {
    use rmcp::model::{ReadResourceRequestParams, ResourceContents};

    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (project, worktree) = mcp.project_and_worktree(repo.path()).await;
    let session = fake_session(&mcp, &worktree, None).await;
    mcp.call(
        "fleet_session_send",
        json!({ "session": session, "text": "res", "wait": true }),
    )
    .await
    .ok();

    let resources = mcp.client.list_all_resources().await.unwrap();
    let uris: BTreeSet<&str> = resources.iter().map(|r| r.uri.as_str()).collect();
    assert!(
        uris.contains("fleet://projects") && uris.contains("fleet://status"),
        "{uris:?}"
    );
    let templates = mcp.client.list_all_resource_templates().await.unwrap();
    assert!(
        templates
            .iter()
            .any(|t| t.uri_template == "fleet://sessions/{session}/transcript")
    );

    let read = |uri: String| {
        let client = &mcp.client;
        async move {
            let result = client
                .read_resource(ReadResourceRequestParams::new(uri))
                .await
                .unwrap();
            let ResourceContents::TextResourceContents {
                text, mime_type, ..
            } = result.contents.into_iter().next().unwrap()
            else {
                panic!("expected text contents");
            };
            assert_eq!(mime_type.as_deref(), Some("application/json"));
            serde_json::from_str::<Value>(&text).unwrap()
        }
    };
    assert_eq!(
        read("fleet://projects".into()).await["items"][0]["id"],
        project.as_str()
    );
    assert_eq!(
        read(format!("fleet://projects/{project}/worktrees")).await["items"][0]["id"],
        worktree.as_str()
    );
    assert_eq!(
        read(format!("fleet://sessions/{session}")).await["state"],
        "idle"
    );
    let transcript = read(format!("fleet://sessions/{session}/transcript")).await;
    assert_eq!(
        transcript["items"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|i| i["role"] == "assistant")
            .unwrap()["text"],
        "echo: res"
    );
    assert!(read("fleet://status".into()).await["pid"].is_u64());

    let missing = mcp
        .client
        .read_resource(ReadResourceRequestParams::new("fleet://nope"))
        .await;
    assert!(missing.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canopy_data_is_scanned_and_imported_with_two_tools() {
    let env = Env::new();
    let mcp = Mcp::connect(env.options()).await;
    // A synthetic Canopy data root: one skill and one MCP server whose
    // environment holds a (fake) secret.
    let root = env.dir.path().join("canopy");
    let write = |rel: &str, text: &str| {
        let path = root.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    write("skills/skills-lock.json", r#"{"version":2,"skills":{}}"#);
    write(
        "skills/custom:app/source.json",
        r#"{"type":"custom","sourceId":"custom:app","url":""}"#,
    );
    write(
        "skills/custom:app/notes/SKILL.md",
        "---\nname: notes\ndescription: Keeps notes\n---\nBody\n",
    );
    write(
        "mcp-servers/index.json",
        r#"{"version":1,"servers":[{"id":"search","name":"Search","description":"","type":"command","configs":[],"updatedAt":"x"}]}"#,
    );
    write(
        "mcp-servers/server-search.json",
        r#"{"version":1,"server":{"definition":{"id":"search","name":"Search","description":"","type":"command","command":"npx","args":["-y","search-mcp"],"createdAt":"x","updatedAt":"x"},
            "configs":[{"id":"default","name":"default","description":"","enabled":true,"envVars":{"API_KEY":"FAKE-SECRET-VALUE-9999"},"extraArgs":[],"extraHeaders":{},"createdAt":"x","updatedAt":"x"}]}}"#,
    );
    let root = root.to_str().unwrap();

    let plan = mcp
        .call("fleet_import_scan", json!({ "root": root }))
        .await
        .ok();
    let ids: Vec<&str> = plan["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["skill:custom:app/notes", "mcp:search/default"]);
    let search = &plan["items"][1];
    assert_eq!(search["state"], "new");
    assert!(
        search["notes"][0]["text"]
            .as_str()
            .unwrap()
            .contains("API_KEY")
    );
    assert!(!plan.to_string().contains("FAKE-SECRET"));

    // Filters narrow the answer and say how much they left out.
    let only_skills = mcp
        .call(
            "fleet_import_scan",
            json!({ "root": root, "kinds": ["skill"] }),
        )
        .await
        .ok();
    assert_eq!(only_skills["items"].as_array().unwrap().len(), 1);
    assert_eq!(only_skills["omitted"], 1);
    assert!(
        mcp.call(
            "fleet_import_scan",
            json!({ "root": root, "kinds": ["nonsense"] })
        )
        .await
        .is_error
    );

    let migrations = mcp
        .call(
            "fleet_import_scan",
            json!({ "root": root, "kinds": ["mcp_migration"] }),
        )
        .await
        .ok();
    assert_eq!(migrations["items"], json!([]));

    // A dry run changes nothing; the real run imports; a repeat is a no-op.
    let dry = mcp
        .call(
            "fleet_import_apply",
            json!({ "root": root, "items": ids, "dry_run": true }),
        )
        .await
        .ok();
    assert_eq!(dry["results"][0]["outcome"], "would_import");
    let applied = mcp
        .call("fleet_import_apply", json!({ "root": root, "items": ids }))
        .await
        .ok();
    assert_eq!(applied["results"][0]["outcome"], "imported");
    assert_eq!(applied["results"][1]["outcome"], "imported");
    assert_eq!(applied["results"][1]["fleet_ref"], "search");
    let sentence = "Plugins can run programs on your computer with your rights. Add only plugins that you trust.";
    assert_eq!(applied["notice"], sentence);
    assert!(!applied.to_string().contains("FAKE-SECRET"));
    let client = Client::connect_or_spawn_with(
        &env.paths,
        &ConnectOptions::new(ClientKind::Cli, "managed-import-test"),
        &SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT),
    )
    .await
    .unwrap();
    let servers = client.list_mcp_servers().await.unwrap();
    assert_eq!(servers.len(), 1);
    assert!(matches!(
        servers[0].status,
        fleet_core::mcp_servers::McpServerStatus::NeedsValue { .. }
    ));
    assert!(
        servers[0]
            .config
            .slots()
            .iter()
            .all(|(_, slot)| matches!(slot, fleet_core::mcp_servers::SecretSlot::Unset))
    );
    assert_eq!(client.list_plugins().await.unwrap().len(), 2);
    assert!(
        !serde_json::to_string(&servers)
            .unwrap()
            .contains("FAKE-SECRET")
    );
    let again = mcp
        .call("fleet_import_apply", json!({ "root": root, "items": ids }))
        .await
        .ok();
    assert_eq!(
        again["results"][0]["outcome"], "already_imported",
        "{again}"
    );
    assert_eq!(
        again["results"][1]["outcome"], "already_imported",
        "{again}"
    );

    // Bad calls are tool errors with a reason.
    let relative = mcp
        .call(
            "fleet_import_apply",
            json!({ "root": "relative", "items": ["x"] }),
        )
        .await;
    assert!(
        relative.is_error && relative.text.contains("absolute"),
        "{}",
        relative.text
    );
    let empty = mcp
        .call("fleet_import_apply", json!({ "root": root, "items": [] }))
        .await;
    assert!(empty.is_error);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_session_with_background_work_says_so_in_every_read() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let session = fake_session(&mcp, &worktree, None).await;

    // The turn ends and the wait says the agent is idle but not finished.
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({
                "session": session,
                "text": "gate\n!background shell GATE_TOKEN=s3cret ./gate.sh --watch",
                "wait": true,
                "timeout_s": 30,
            }),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "completed", "{sent}");
    assert_eq!(sent["background"].as_array().unwrap().len(), 1, "{sent}");
    assert_eq!(sent["background"][0]["kind"], "shell");

    // Idle, and every read lists what it waits on, with secrets masked.
    let got = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert_eq!(got["state"], "idle");
    let task = &got["background"][0];
    assert_eq!(
        task["description"], "GATE_TOKEN=<redacted> ./gate.sh --watch",
        "{got}"
    );
    assert!(task["task"].as_str().unwrap().starts_with("bg-"));
    assert!(task["running_secs"].is_u64());
    let listed = mcp
        .call("fleet_sessions", json!({ "worktree": worktree }))
        .await
        .ok();
    assert_eq!(listed["items"][0]["background"][0]["kind"], "shell");

    // Cleared, the field is gone.
    mcp.call(
        "fleet_session_send",
        json!({ "session": session, "text": "!background clear", "wait": true }),
    )
    .await
    .ok();
    let got = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert!(got.get("background").is_none(), "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn questions_are_listed_and_answered_question_by_question() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let session = fake_session(&mcp, &worktree, None).await;
    let ask = json!([
        {"id": "planet", "header": "Planet", "prompt": "Which planet?",
         "input": {"kind": "choice", "options": [{"label": "Venus"}, {"label": "Mercury"}]}},
        {"id": "name", "prompt": "Name?", "input": {"kind": "text"}}
    ]);
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": format!("go\n!ask {ask}"), "wait": true }),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "awaiting_approval", "{sent}");
    let pending = &sent["pending_approvals"][0];
    assert_eq!(pending["kind"], "questions", "{sent}");
    assert_eq!(pending["delivery"], "blocking");
    assert_eq!(pending["questions"].as_array().unwrap().len(), 2);
    assert_eq!(
        pending["questions"][0]["input"]["options"][1]["label"],
        "Mercury"
    );
    let request = pending["request"].as_str().unwrap().to_owned();

    // A wrong option names the right ones; an approval tool does not apply.
    let bad = mcp
        .call(
            "fleet_session_answer",
            json!({ "session": session, "request": request,
                    "answers": [{"question": "1", "choose": ["Pluto"]}] }),
        )
        .await;
    assert!(
        bad.is_error && bad.text.contains("2) Mercury"),
        "{}",
        bad.text
    );

    let done = mcp
        .call(
            "fleet_session_answer",
            json!({ "session": session, "request": request, "wait": true, "timeout_s": 30,
                    "answers": [{"question": "planet", "choose": ["2"]},
                                {"question": "2", "text": "Sam"}] }),
        )
        .await
        .ok();
    assert_eq!(done["status"], "completed", "{done}");
    let reply = done["reply"].as_str().unwrap();
    assert!(
        reply.contains("[answers -> planet: Mercury\nname: Sam]"),
        "{reply}"
    );

    // Async questions block nothing, and are listed while the session idles.
    let one = json!([{"id": "1", "prompt": "Backfill?", "input": {"kind": "text"}}]);
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": format!("next\n!ask-async {one}"), "wait": true }),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "completed", "{sent}");
    assert_eq!(sent["pending_approvals"][0]["delivery"], "async", "{sent}");
    let state = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert_eq!(state["state"], "idle");
    let request = state["pending_approvals"][0]["request"]
        .as_str()
        .unwrap()
        .to_owned();
    let closed = mcp
        .call(
            "fleet_session_answer",
            json!({ "session": session, "request": request, "dismiss": true }),
        )
        .await
        .ok();
    assert!(closed.to_string().contains("answered"), "{closed}");
    let state = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert!(state.get("pending_approvals").is_none(), "{state}");
    assert_eq!(state["state"], "idle", "dismissing sent nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_mode_turn_returns_the_plan_it_proposed() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "agent": "fake:plan=1",
                "worktree": worktree,
                "permission_mode": "plan",
                "title": "planner",
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap().to_owned();
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": "plan it\n!plan \"# Clamp\\n\\n1. Clamp it\"",
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    let pending = sent["pending_approvals"].as_array().unwrap();
    assert_eq!(pending.len(), 1, "{sent}");
    assert_eq!(pending[0]["kind"], "plan", "{sent}");
    assert_eq!(pending[0]["summary"], "Clamp", "{sent}");
    assert!(pending[0]["item"].as_str().is_some(), "{sent}");
    let state = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert_eq!(state["plan_waiting"], true, "{state}");
    assert_eq!(state["pending_approvals"][0]["kind"], "plan", "{state}");
}

/// A parked session with a plan waiting: its id, the plan's request id and the
/// turn that proposed it.
async fn parked_plan(mcp: &Mcp, worktree: &str) -> (String, String, String) {
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "agent": "fake:plan=1",
                "worktree": worktree,
                "permission_mode": "plan",
                "title": "planner",
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap().to_owned();
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": "plan it\n!plan \"# Clamp\"",
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    let request = sent["pending_approvals"][0]["request"]
        .as_str()
        .unwrap_or_else(|| panic!("{sent}"))
        .to_owned();
    let turn = sent["turn"].as_str().unwrap().to_owned();
    mcp.call("fleet_session_park", json!({ "session": session }))
        .await
        .ok();
    let parked = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert_eq!(parked["state"], "parked", "{parked}");
    assert_eq!(parked["plan_waiting"], true, "{parked}");
    (session, request, turn)
}

/// An answer that starts no turn returns at once with `wait`, saying how the
/// session is now (what `fleet_session_wait` says), instead of waiting out
/// the timeout for a turn that never comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_that_starts_nothing_returns_at_once_with_wait() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    // Under the 30 s `timeout_s` that a real wait would take, so a call that
    // waited still fails; well above what a loaded host needs for a fast answer.
    let fast = std::time::Duration::from_secs(20);

    // Keeping a live session's plan without a message.
    let created = mcp
        .call(
            "fleet_session_create",
            json!({ "harness": "fake", "agent": "fake:plan=1", "worktree": worktree,
                    "permission_mode": "plan", "title": "planner" }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap().to_owned();
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": "plan it\n!plan \"# Clamp\"",
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    let request = sent["pending_approvals"][0]["request"]
        .as_str()
        .unwrap()
        .to_owned();
    let started = std::time::Instant::now();
    let kept = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": session, "request": request, "option": "keep_planning",
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert!(started.elapsed() < fast, "waited {:?}", started.elapsed());
    assert_eq!(kept["status"], "idle", "{kept}");
    assert!(kept.get("pending_approvals").is_none(), "{kept}");

    // Keeping a parked session's plan: it stays parked.
    let (session, request, _) = parked_plan(&mcp, &worktree).await;
    let started = std::time::Instant::now();
    let kept = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": session, "request": request, "option": "keep_planning",
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert!(started.elapsed() < fast, "waited {:?}", started.elapsed());
    assert_eq!(kept["status"], "parked", "{kept}");

    // Dismissing async questions.
    let one = json!([{"id": "1", "prompt": "Backfill?", "input": {"kind": "text"}}]);
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": session, "text": format!("next\n!ask-async {one}"),
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "completed", "{sent}");
    let request = sent["pending_approvals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["kind"] == "questions")
        .and_then(|r| r["request"].as_str())
        .unwrap_or_else(|| panic!("{sent}"))
        .to_owned();
    let started = std::time::Instant::now();
    let dismissed = mcp
        .call(
            "fleet_session_answer",
            json!({ "session": session, "request": request, "dismiss": true,
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert!(started.elapsed() < fast, "waited {:?}", started.elapsed());
    assert_eq!(dismissed["status"], "idle", "{dismissed}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn approving_a_parked_plan_with_wait_follows_the_turn_it_starts() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;

    // Implementing resumes the session, which offers the kept plan again
    // (of its old turn) before the implementing turn starts: the wait
    // follows the implementing turn, not the plan's.
    let (session, request, plan_turn) = parked_plan(&mcp, &worktree).await;
    let done = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": session, "request": request, "option": "implement",
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(done["status"], "completed", "{done}");
    assert_ne!(done["turn"], json!(plan_turn), "{done}");
    assert!(done["turn"].as_str().is_some(), "{done}");
    assert!(done.get("pending_approvals").is_none(), "{done}");
    assert!(
        done["reply"]
            .as_str()
            .is_some_and(|r| r.contains("Implement the plan")),
        "{done}"
    );

    // An agent that cannot leave plan mode in place parks and
    // resumes before the implementing turn starts. The wait goes through
    // that park and follows the implementing turn.
    let created = mcp
        .call(
            "fleet_session_create",
            json!({ "harness": "fake", "agent": "fake:plan=1,sticky_mode=1",
                    "worktree": worktree, "permission_mode": "plan", "title": "pooled" }),
        )
        .await
        .ok();
    let pooled = created["id"].as_str().unwrap().to_owned();
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": pooled, "text": "plan it\n!plan \"# Clamp\"",
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    let pooled_request = sent["pending_approvals"][0]["request"]
        .as_str()
        .unwrap_or_else(|| panic!("{sent}"))
        .to_owned();
    let done = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": pooled, "request": pooled_request, "option": "implement",
                    "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(done["status"], "completed", "{done}");
    assert!(
        done["reply"]
            .as_str()
            .is_some_and(|r| r.contains("Implement the plan")),
        "{done}"
    );

    // A send that first restarts the session (new settings that the agent
    // cannot take in place) also waits through the park, for its turn.
    let restarting = fake_session(&mcp, &worktree, Some("fake:restart_settings=1")).await;
    let first = mcp
        .call(
            "fleet_session_send",
            json!({ "session": restarting, "text": "hello", "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(first["status"], "completed", "{first}");
    mcp.call(
        "fleet_session_set",
        json!({ "session": restarting, "model": "fake-deep" }),
    )
    .await
    .ok();
    // A queued harness handoff shows on the row; a cancel drops it.
    let queued = mcp
        .call(
            "fleet_session_set",
            json!({ "session": restarting, "harness": "codex", "model": "gpt-test" }),
        )
        .await
        .ok();
    assert_eq!(queued["pending_handoff"]["harness"], "codex", "{queued}");
    assert_eq!(queued["pending_handoff"]["model"], "gpt-test", "{queued}");
    assert!(
        queued["next"]
            .as_str()
            .is_some_and(|n| n.contains("handoff queued")),
        "{queued}"
    );
    // A cancel takes no model or effort, not even a blank or null one.
    for extra in [
        json!({ "model": "" }),
        json!({ "effort": " " }),
        json!({ "model": null }),
        json!({ "effort": null }),
    ] {
        let mut args = json!({ "session": restarting, "cancel_handoff": true });
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let mixed = mcp.call("fleet_session_set", args).await;
        assert!(
            mixed.is_error && mixed.text.contains("goes alone"),
            "{mixed:?}"
        );
    }
    let cancelled = mcp
        .call(
            "fleet_session_set",
            json!({ "session": restarting, "cancel_handoff": true }),
        )
        .await
        .ok();
    assert!(cancelled.get("pending_handoff").is_none(), "{cancelled}");
    // A forced handoff lists the work it stops by kind, id and start time:
    // no task description anywhere in the result. Picking the current
    // harness cancels, and then nothing stops.
    let work = mcp
        .call(
            "fleet_session_send",
            json!({ "session": restarting, "text": "!background shell npm run dev", "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    // This is the turn that restarts the agent for the new model: it
    // completes and its reply is the fake's echo of the message.
    assert_eq!(work["status"], "completed", "{work}");
    assert!(
        work["reply"]
            .as_str()
            .is_some_and(|r| r.contains("!background shell")),
        "{work}"
    );
    // A force names the tasks it stops by token (`stop_tasks`; the
    // session's view lists them): one that names none is refused, and the
    // refusal lists each task's token.
    let viewed = mcp
        .call("fleet_session", json!({ "session": restarting }))
        .await
        .ok();
    let token = viewed["background"][0]["token"]
        .as_str()
        .unwrap_or_else(|| panic!("no token: {viewed}"))
        .to_owned();
    let unnamed = mcp
        .call(
            "fleet_session_set",
            json!({ "session": restarting, "harness": "codex", "force": true }),
        )
        .await;
    assert!(
        unnamed.is_error && unnamed.text.contains(&format!("(token {token})")),
        "{unnamed:?}"
    );
    let loose = mcp
        .call(
            "fleet_session_set",
            json!({ "session": restarting, "harness": "codex", "stop_tasks": [token] }),
        )
        .await;
    assert!(
        loose.is_error && loose.text.contains("goes only with `force: true`"),
        "{loose:?}"
    );
    let forced = mcp
        .call(
            "fleet_session_set",
            json!({ "session": restarting, "harness": "codex", "force": true, "stop_tasks": [token] }),
        )
        .await
        .ok();
    assert!(!forced.to_string().contains("npm run dev"), "{forced}");
    assert!(
        forced["stops_background_work"].as_array().is_some_and(|l| l
            .iter()
            .any(|t| t.as_str().is_some_and(|t| t.starts_with("shell ")))),
        "{forced}"
    );
    let current = mcp
        .call(
            "fleet_session_set",
            json!({ "session": restarting, "harness": "fake", "agent": "fake:restart_settings=1", "force": true }),
        )
        .await
        .ok();
    assert!(current.get("pending_handoff").is_none(), "{current}");
    assert!(current.get("stops_background_work").is_none(), "{current}");
    assert!(!current.to_string().contains("npm run dev"), "{current}");
    // An ACP agent name on another family, or handoff fields with
    // reaffirm_model_choice, are refused before anything is sent.
    let wrong = mcp
        .call(
            "fleet_session_set",
            json!({ "session": restarting, "harness": "codex", "agent": "antigravity" }),
        )
        .await;
    assert!(
        wrong.is_error && wrong.text.contains("`agent` goes only"),
        "{wrong:?}"
    );
    for extra in [
        json!({ "force": true }),
        json!({ "force": false }),
        json!({ "agent": "antigravity" }),
    ] {
        let mut args = json!({ "session": restarting, "reaffirm_model_choice": "req_06h11d15ntol75kebd3ccg9a2g" });
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let mixed = mcp.call("fleet_session_set", args).await;
        assert!(
            mixed.is_error && mixed.text.contains("without other settings"),
            "{mixed:?}"
        );
    }
    let after = mcp
        .call(
            "fleet_session_send",
            json!({ "session": restarting, "text": "again", "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(after["status"], "completed", "{after}");
    assert!(
        after["reply"].as_str().is_some_and(|r| r.contains("again")),
        "{after}"
    );

    // Feedback is the person's message: the wait follows its turn.
    let (session, request, plan_turn) = parked_plan(&mcp, &worktree).await;
    let done = mcp
        .call(
            "fleet_session_approve",
            json!({ "session": session, "request": request, "option": "keep_planning",
                    "message": "smaller steps", "wait": true, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_eq!(done["status"], "completed", "{done}");
    assert_ne!(done["turn"], json!(plan_turn), "{done}");
    assert!(done["turn"].as_str().is_some(), "{done}");
    assert!(
        done["reply"]
            .as_str()
            .is_some_and(|r| r.contains("smaller steps")),
        "{done}"
    );
    let state = mcp
        .call("fleet_session", json!({ "session": session }))
        .await
        .ok();
    assert_ne!(state["plan_waiting"], true, "{state}");
    assert!(state.get("pending_approvals").is_none(), "{state}");
}

/// A turn that failed or was interrupted is visible to a tool caller who was
/// not watching: in the transcript, in `fleet_sessions` / `fleet_session`, and
/// in `fleet_session_wait` on the idle session. (An orchestrator that read
/// `idle` and an empty tail concluded the agent was ignoring it.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_turn_is_visible_after_the_fact_in_transcript_sessions_and_wait() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let args = json!({"cwd":cwd.path(),"harness":"fake","prompt":"hi","select":{"id":"other","value":"tiny"}});
    let out = mcp.call("fleet_session_create", args).await;
    assert_eq!(out.text, "invalid arguments: Use select without a prompt.");
    assert!(out.is_error);
    let all = mcp.call("fleet_sessions", json!({})).await.ok();
    assert_eq!(all["items"], json!([]));
    let created = mcp
        .call(
            "fleet_session_create",
            json!({ "harness": "fake", "cwd": cwd.path(), "title": "t" }),
        )
        .await
        .ok();
    let id = created["id"].as_str().unwrap().to_owned();
    // No turn has ended: no last turn.
    let before = mcp
        .call("fleet_session", json!({ "session": id }))
        .await
        .ok();
    assert!(before.get("last_turn").is_none(), "{before}");

    let reason = "workspace routing discovery unauthorized (401)";
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": id, "wait": true, "timeout_s": 30,
                    "text": format!("go\n!notice error error {reason}\n!fail {reason}") }),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "failed", "{sent}");

    // The transcript ends with the turn-end row, once.
    let transcript = mcp
        .call("fleet_session_transcript", json!({ "session": id }))
        .await
        .ok();
    let items = transcript["items"].as_array().unwrap();
    let end = items
        .iter()
        .rev()
        .find(|i| i["type"] == "turn_end")
        .unwrap();
    assert_eq!(end["type"], "turn_end", "{transcript}");
    assert_eq!(end["status"], "failed");
    assert_eq!(end["text"], reason);
    assert_eq!(
        items.iter().filter(|i| i["type"] == "notice").count(),
        0,
        "the failure took the notice's place: {transcript}"
    );

    // The session and the listing carry a compact last outcome.
    let got = mcp
        .call("fleet_session", json!({ "session": id }))
        .await
        .ok();
    assert_eq!(got["state"], "idle");
    assert_eq!(got["last_turn"]["outcome"], "failed", "{got}");
    assert_eq!(got["last_turn"]["reason"], reason);
    assert_eq!(got["last_turn"]["retryable"], false);
    assert!(got["last_turn"]["ended_ms"].as_i64().unwrap() > 0);
    let listed = mcp
        .call("fleet_sessions", json!({ "states": ["idle"] }))
        .await
        .ok();
    assert_eq!(
        listed["items"][0]["last_turn"]["outcome"], "failed",
        "{listed}"
    );

    // A wait on the already-ended turn says how it ended, not just `idle`, and
    // does not offer an earlier turn's reply as the answer.
    let waited = mcp
        .call(
            "fleet_session_wait",
            json!({ "session": id, "timeout_s": 5 }),
        )
        .await
        .ok();
    assert_eq!(waited["status"], "failed", "{waited}");
    assert_eq!(waited["detail"], reason);
    assert!(waited.get("reply").is_none(), "{waited}");

    // Interrupted: a row and a last turn too. A later success clears the
    // last turn (a completed turn is not reported: absent means it finished).
    mcp.call(
        "fleet_session_send",
        json!({ "session": id, "text": "x\n!interrupt", "wait": true }),
    )
    .await
    .ok();
    let got = mcp
        .call("fleet_session", json!({ "session": id }))
        .await
        .ok();
    assert_eq!(got["last_turn"]["outcome"], "interrupted", "{got}");
    let waited = mcp
        .call("fleet_session_wait", json!({ "session": id }))
        .await
        .ok();
    assert_eq!(waited["status"], "interrupted", "{waited}");
    mcp.call(
        "fleet_session_send",
        json!({ "session": id, "text": "fine", "wait": true }),
    )
    .await
    .ok();
    let got = mcp
        .call("fleet_session", json!({ "session": id }))
        .await
        .ok();
    assert!(got.get("last_turn").is_none(), "{got}");
    let waited = mcp
        .call("fleet_session_wait", json!({ "session": id }))
        .await
        .ok();
    assert_eq!(
        (waited["status"].as_str(), waited["reply"].as_str()),
        (Some("idle"), Some("echo: fine"))
    );
}

/// A turn that was just sent has no last turn: the idle row would otherwise
/// still carry the previous turn's failure until the new turn starts, and a
/// wait right after the send would answer with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_right_after_a_send_does_not_report_the_previous_failure() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({ "harness": "fake", "cwd": cwd.path(), "title": "t" }),
        )
        .await
        .ok();
    let id = created["id"].as_str().unwrap().to_owned();
    let failed = mcp
        .call(
            "fleet_session_send",
            json!({ "session": id, "text": "go\n!fail first", "wait": true }),
        )
        .await
        .ok();
    assert_eq!(failed["status"], "failed", "{failed}");
    let before = mcp
        .call("fleet_session", json!({ "session": id }))
        .await
        .ok();
    assert_eq!(before["last_turn"]["outcome"], "failed", "{before}");

    let sent = mcp
        .call(
            "fleet_session_send",
            json!({ "session": id, "text": "fine" }),
        )
        .await
        .ok();
    assert!(sent["turn"].is_string(), "{sent}");
    // The turn is accepted, whether or not it has started: the session has no
    // last turn (the failed one is over and says nothing about this one), and a
    // wait does not answer with that failure.
    let got = mcp
        .call("fleet_session", json!({ "session": id }))
        .await
        .ok();
    assert!(got.get("last_turn").is_none(), "{got}");
    let waited = mcp
        .call(
            "fleet_session_wait",
            json!({ "session": id, "timeout_s": 30 }),
        )
        .await
        .ok();
    assert_ne!(waited["status"], "failed", "{waited}");

    // The turn then runs to its end, which is what `last_turn` stays clear for.
    let mut reply = Value::Null;
    for _ in 0..300 {
        let transcript = mcp
            .call("fleet_session_transcript", json!({"session":id,"limit":3}))
            .await
            .ok();
        reply = transcript["items"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|i| i["role"] == "assistant")
            .cloned()
            .unwrap_or(Value::Null);
        if reply["text"] == "echo: fine" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(reply["text"], "echo: fine");
}

/// A failure reason in the transcript is cut once, at the caller's `max_chars`
/// (and says so), not first at the 500 characters a session's `last_turn`
/// carries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_failure_reason_is_cut_once_at_max_chars() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({ "harness": "fake", "cwd": cwd.path(), "title": "t" }),
        )
        .await
        .ok();
    let id = created["id"].as_str().unwrap().to_owned();
    let reason = "e".repeat(1500);
    mcp.call(
        "fleet_session_send",
        json!({ "session": id, "text": format!("go\n!fail {reason}"), "wait": true }),
    )
    .await
    .ok();

    let read = |max_chars: u64| {
        let (mcp, id) = (&mcp, id.clone());
        async move {
            let t = mcp
                .call(
                    "fleet_session_transcript",
                    json!({ "session": id, "limit": 2, "max_chars": max_chars }),
                )
                .await
                .ok();
            t["items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|i| i["type"] == "turn_end")
                .unwrap()
                .clone()
        }
    };
    let whole = read(2000).await;
    assert_eq!(whole["type"], "turn_end");
    assert_eq!(whole["text"], reason.as_str(), "not cut at 500");
    assert!(whole.get("truncated").is_none(), "{whole}");
    let cut = read(300).await;
    assert!(cut["text"].as_str().unwrap().len() < 400, "{cut}");
    assert_eq!(cut["truncated"], true, "{cut}");

    // The session row's summary stays compact.
    let got = mcp
        .call("fleet_session", json!({ "session": id }))
        .await
        .ok();
    assert!(
        got["last_turn"]["reason"].as_str().unwrap().len() < 700,
        "{got}"
    );
}

#[tokio::test]
async fn a_panicking_mcp_test_reaps_its_daemon_even_without_discovery() {
    use futures::FutureExt as _;
    let env = common::Env::new();
    let home = env.paths.home.clone();
    let mcp = common::Mcp::connect(env.options()).await;
    mcp.call("fleet_status", serde_json::json!({})).await.ok();
    let pid = fleet_client::Discovery::read(&env.paths)
        .unwrap()
        .unwrap()
        .pid;
    std::fs::remove_file(&env.paths.discovery).unwrap();
    let result = std::panic::AssertUnwindSafe(async move {
        let _env = env;
        let _mcp = mcp;
        panic!("simulated mid-test assertion failure");
    })
    .catch_unwind()
    .await;
    assert!(result.is_err());
    let pid = rustix::process::Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
    assert!(rustix::process::test_kill_process(pid).is_err());
    assert!(common::no_daemons_for_home(&home));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_tool_permissions_finish_but_questions_remain_answerable() {
    let env = Env::new();
    let repo = temp_repo();
    let mcp = Mcp::connect(env.options()).await;
    let (_, worktree) = mcp.project_and_worktree(repo.path()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake", "agent": "fake:tools=1,approval=1", "worktree": worktree,
                "permission_mode": "full_access"
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap();
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({"session":session,"text":"go","wait":true}),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "completed", "{sent}");
    assert!(sent.get("pending_approvals").is_none(), "{sent}");
    let ask = json!([{"id":"name", "prompt":"Name?", "input":{"kind":"text"}}]);
    let sent = mcp
        .call(
            "fleet_session_send",
            json!({"session":session,"text":format!("go\n!ask {ask}"),"wait":true}),
        )
        .await
        .ok();
    assert_eq!(sent["status"], "awaiting_approval", "{sent}");
    let state = mcp
        .call("fleet_session", json!({"session":session}))
        .await
        .ok();
    assert_eq!(
        state["pending_approvals"][0]["kind"], "questions",
        "{state}"
    );
    assert!(
        state["pending_approvals"][0]["request"]
            .as_str()
            .unwrap()
            .starts_with("req_")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ended_send_replays_with_and_without_wait() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let create = json!({"harness":"fake", "cwd":cwd.path()});
    let session = mcp.call("fleet_session_create", create).await.ok()["id"].clone();
    let send = async |text: &str, wait: bool| {
        let args =
            json!({"session":session,"text":text,"idempotency_key":text,"wait":wait,"timeout_s":2});
        mcp.call("fleet_session_send", args).await.ok()
    };
    let first = send("original", true).await;
    assert_eq!(first["status"], "completed");
    assert_ne!(send("later", true).await["turn"], first["turn"]);
    for wait in [true, false] {
        let replay = send("original", wait).await;
        assert_eq!(replay["turn"], first["turn"]);
        assert_eq!(replay["status"], "completed");
        if let Some(reply) = replay["reply"].as_str() {
            assert!(reply.contains("original") && !reply.contains("later"));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conditional_send_returns_structured_mismatch_and_does_not_resume() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({"harness":"fake", "cwd":cwd.path()}),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap();
    mcp.call("fleet_session_park", json!({"session":session}))
        .await
        .ok();
    let refused = mcp.call("fleet_session_send", json!({"session":session, "text":"leave parked", "if_state":["idle"], "attachments":[cwd.path().join("missing.txt")]})).await;
    assert!(refused.is_error, "{}", refused.text);
    let error = refused.json();
    assert_eq!(error["code"], "state_mismatch");
    assert_eq!(error["actual_state"], "parked");
    let shown = mcp
        .call("fleet_session", json!({"session":session}))
        .await
        .ok();
    assert_eq!(shown["state"], "parked");
    let accepted = mcp.call("fleet_session_send", json!({"session":session, "text":"wake", "if_state":["parked"], "steer":true, "wait":true})).await.ok();
    assert_eq!(accepted["status"], "completed");
    mcp.call("fleet_session_stop", json!({"session":session}))
        .await
        .ok();
    let refused = mcp
        .call(
            "fleet_session_send",
            json!({"session":session, "text":"leave stopped", "if_state":["idle","parked"]}),
        )
        .await;
    assert!(refused.is_error);
    assert_eq!(refused.json()["actual_state"], "stopped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_refusal_hints_when_harness_cannot_steer() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp.call("fleet_session_create", json!({"harness":"fake", "agent":"fake:chunks=32,interval_ms=1000,preflight_compact=1", "cwd":cwd.path(), "prompt":"hold a long turn for the test"})).await.ok();
    let session = created["id"].as_str().unwrap();
    let refused = mcp
        .call(
            "fleet_session_send",
            json!({"session":session, "text":"guidance"}),
        )
        .await;
    assert!(refused.is_error);
    assert!(
        refused.text.contains("Conflict") && refused.text.contains("cannot steer"),
        "{}",
        refused.text
    );
    assert!(
        refused.text.contains("fleet_session_interrupt")
            && refused.text.contains("fleet_session_wait"),
        "{}",
        refused.text
    );
    assert!(
        !refused.text.contains("fleet_session_steer"),
        "{}",
        refused.text
    );
    let compact = mcp
        .call(
            "fleet_session_send",
            json!({"session":session, "text":"/compact", "steer":true}),
        )
        .await;
    assert!(compact.is_error, "{}", compact.text);
    assert!(
        compact
            .text
            .contains("use compaction instead of sending /compact"),
        "{}",
        compact.text
    );
    assert!(!compact.text.contains("steer_mid_turn"), "{}", compact.text);
    let unsupported = mcp
        .call(
            "fleet_session_send",
            json!({"session":session, "text":"guidance", "steer":true}),
        )
        .await;
    assert!(
        unsupported.is_error && unsupported.text.contains("Unsupported"),
        "{}",
        unsupported.text
    );
    mcp.call("fleet_session_stop", json!({"session":session}))
        .await
        .ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_compact_preflight_precedes_steer_capability_on_the_mcp_steer_route() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "agent": "fake:chunks=32,interval_ms=1000,confirms_settings=1,preflight_compact=1",
                "cwd": cwd.path(),
                "model": "fake-fast",
                "prompt": "keep this long fake turn running for the test"
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap();

    let compact = mcp
        .call(
            "fleet_session_steer",
            json!({"session":session, "text":"/compact"}),
        )
        .await;

    let guidance = mcp
        .call(
            "fleet_session_steer",
            json!({"session":session, "text":"guidance"}),
        )
        .await;

    let stopped_session = mcp
        .call("fleet_session_stop", json!({"session":session}))
        .await;
    let client = Client::connect_or_spawn_with(
        &env.paths,
        &ConnectOptions::new(ClientKind::Cli, "compact-steer-test"),
        &SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT),
    )
    .await
    .unwrap();
    let stopped_daemon = client.shutdown_and_wait(WAIT).await;

    assert!(compact.is_error, "{}", compact.text);
    assert!(
        compact
            .text
            .contains("use compaction instead of sending /compact"),
        "{}",
        compact.text
    );
    assert!(!compact.text.contains("steer_mid_turn"), "{}", compact.text);
    assert!(guidance.is_error, "{}", guidance.text);
    assert!(
        guidance
            .text
            .contains("harness cannot steer a running turn"),
        "{}",
        guidance.text
    );
    assert!(!stopped_session.is_error, "{}", stopped_session.text);
    assert!(stopped_daemon.is_ok(), "{stopped_daemon:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_preflight_refuses_raw_mcp_steer_when_supported() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "agent": "fake:steer=1,chunks=32,interval_ms=1000,confirms_settings=1,preflight_compact=1",
                "cwd": cwd.path(),
                "model": "fake-fast",
                "prompt": "keep this long fake turn running for the test"
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap();

    let refused = mcp
        .call(
            "fleet_session_steer",
            json!({"session":session, "text":"/compact"}),
        )
        .await;
    let stopped_session = mcp
        .call("fleet_session_stop", json!({"session":session}))
        .await;
    let client = Client::connect_or_spawn_with(
        &env.paths,
        &ConnectOptions::new(ClientKind::Cli, "compact-steer-test"),
        &SpawnOptions::with_bin(fleetd_bin()).timeout(WAIT),
    )
    .await
    .unwrap();
    let stopped_daemon = client.shutdown_and_wait(WAIT).await;

    assert!(refused.is_error, "{}", refused.text);
    assert!(
        refused
            .text
            .contains("use compaction instead of sending /compact"),
        "{}",
        refused.text
    );
    assert!(!stopped_session.is_error, "{}", stopped_session.text);
    assert!(stopped_daemon.is_ok(), "{stopped_daemon:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_compact_on_the_mcp_steer_route_keeps_compacting_conflict() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "agent": "fake:steer=1,preflight_compact=1,compact_ms=5000",
                "cwd": cwd.path()
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap();

    let compact = mcp
        .call(
            "fleet_session_compact",
            json!({"session":session, "confirm":false}),
        )
        .await
        .ok();
    assert_eq!(compact["queued"], false);

    let refused = mcp
        .call(
            "fleet_session_steer",
            json!({"session":session, "text":"/compact"}),
        )
        .await;
    assert!(refused.is_error, "{}", refused.text);
    assert!(
        refused.text.contains("Conflict") && refused.text.contains("compacting"),
        "{}",
        refused.text
    );

    mcp.call("fleet_session_stop", json!({"session":session}))
        .await
        .ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_steer_on_a_nonsteering_harness_keeps_compacting_conflict() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "agent": "fake:compact_ms=5000",
                "cwd": cwd.path()
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap();

    let compact = mcp
        .call(
            "fleet_session_compact",
            json!({"session":session, "confirm":false}),
        )
        .await
        .ok();
    assert_eq!(compact["queued"], false);

    let refused = mcp
        .call(
            "fleet_session_steer",
            json!({"session":session, "text":"guidance"}),
        )
        .await;
    let stopped = mcp
        .call("fleet_session_stop", json!({"session":session}))
        .await;

    assert!(refused.is_error, "{}", refused.text);
    assert!(
        refused.text.contains("Conflict") && refused.text.contains("compacting"),
        "{}",
        refused.text
    );
    assert!(!stopped.is_error, "{}", stopped.text);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_send_steer_resolves_missing_attachment_before_compacting_conflict() {
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let missing = cwd.path().join("missing.txt");
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({
                "harness": "fake",
                "agent": "fake:steer=1,compact_ms=5000",
                "cwd": cwd.path()
            }),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap();
    let started = mcp
        .call(
            "fleet_session_send",
            json!({"session":session, "text":"hello", "wait":true}),
        )
        .await
        .ok();
    assert_eq!(started["status"], "completed");

    let compact = mcp
        .call(
            "fleet_session_compact",
            json!({"session":session, "confirm":false}),
        )
        .await
        .ok();
    assert_eq!(compact["queued"], false);

    // The send tool is the MCP steer route that accepts attachments;
    // fleet_session_steer accepts text only.
    let refused = mcp
        .call(
            "fleet_session_send",
            json!({
                "session":session,
                "text":"guidance",
                "steer":true,
                "attachments":[missing]
            }),
        )
        .await;
    let stopped = mcp
        .call("fleet_session_stop", json!({"session":session}))
        .await;

    assert!(refused.is_error, "{}", refused.text);
    assert!(refused.text.contains("cannot attach"), "{}", refused.text);
    assert!(
        refused.text.contains(missing.to_str().unwrap()),
        "{}",
        refused.text
    );
    assert!(!stopped.is_error, "{}", stopped.text);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(unix)]
async fn steer_wait_reports_an_existing_blocking_approval() {
    use std::time::Duration;
    let env = Env::new();
    let cwd = tempfile::tempdir().unwrap();
    let binary = cwd.path().join("codex");
    steer_agent::install_steering_fixture(&binary);
    std::fs::write(
        cwd.path().join("approval.json"),
        include_str!("../../../fleet-harness-codex/tests/fixtures/command_approval.json"),
    )
    .unwrap();
    std::fs::create_dir_all(&env.paths.home).unwrap();
    std::fs::write(
        env.paths.home.join("config.toml"),
        format!(
            "[agents.build]\nenabled = false\n[codex]\nbinary = {}\n[claude]\nenabled = false\n",
            serde_json::to_string(&binary).unwrap()
        ),
    )
    .unwrap();
    let mcp = Mcp::connect(env.options()).await;
    let created = mcp
        .call(
            "fleet_session_create",
            json!({"harness":"codex", "cwd":cwd.path()}),
        )
        .await
        .ok();
    let session = created["id"].as_str().unwrap();
    let before = mcp
        .call(
            "fleet_session_send",
            json!({"session":session,"text":"hold for approval","wait":true,"timeout_s":10}),
        )
        .await
        .ok();
    assert_eq!(before["status"], "awaiting_approval", "{before}");
    let result = tokio::time::timeout(Duration::from_secs(5), mcp.call("fleet_session_send", json!({
        "session":session,"text":"extra guidance","steer":true,"if_state":["awaiting_approval"],"wait":true,"timeout_s":10
    }))).await.expect("an existing approval must be returned without waiting out the budget").ok();
    assert_eq!(result["status"], "awaiting_approval", "{result}");
    assert_eq!(
        result["pending_approvals"][0]["request"],
        before["pending_approvals"][0]["request"]
    );
    mcp.call("fleet_session_stop", json!({"session":session}))
        .await
        .ok();
}
