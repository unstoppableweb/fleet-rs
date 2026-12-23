#!/usr/bin/env python3
"""Scripted Claude/Codex process: no model, network, or user configuration."""
import json
import os
import pathlib
import sys
import time

root = pathlib.Path(__file__).parent
claude = pathlib.Path(__file__).name == "claude"
turn = 0
steers = []
compactions = 0
threads = 0
source_archives = 0


def emit(value):
    print(json.dumps(value), flush=True)


def crash():
    value = os.environ['FIXTURE_COLOR']
    print('x' * 2039 + value, file=sys.stderr)
    limit = 2000 if claude else 1024
    print(value + ' fatal ' + value + 'y' * (limit - len(value) - 16), file=sys.stderr)
    sys.exit(17)


for line in sys.stdin:
    request = json.loads(line)
    if (root / 'crash').exists():
        if request.get('type') == 'user' or request.get('method') == 'session/prompt':
            crash()
        if pathlib.Path(__file__).name == 'acp':
            if 'id' in request:
                result = {'initialize': {'protocolVersion': 1}, 'session/new': {'sessionId': 'mock'}}
                emit({'jsonrpc': '2.0', 'id': request['id'], 'result': result.get(request['method'], {})})
            continue
    else:
        with (root / "received.jsonl").open("a") as log:
            log.write(json.dumps(request) + "\n")
    if claude:
        if request.get("type") == "control_request":
            emit({"type": "control_response", "response": {
                "subtype": "success", "request_id": request["request_id"], "response": {}}})
        elif request.get("type") == "user":
            if not turn:
                turn = 1
                emit({"type": "system", "subtype": "session_state_changed", "state": "running"})
            else:
                steers.append(request["uuid"])
                if request["message"]["content"] == "finish":
                    for frame in (root / "claude.ndjson").read_text().splitlines():
                        value = json.loads(frame.replace("__STEER__", request["uuid"]))
                        if value.get("type") == "result" and value.get("user_message_uuids"):
                            value["user_message_uuids"] = steers
                        emit(value)
    else:
        method = request.get("method")
        thread_id = request.get("params", {}).get("threadId", "th-steer")
        result = {}
        if method == "initialize":
            result = {"userAgent": "steer-fixture/1", "codexHome": str(root)}
        elif method == "model/list":
            result = {"data": []}
        elif method == "skills/list":
            result = {"data": []}
        elif method == "thread/start":
            threads += 1
            started = ("th-sibling" if threads == 2 and
                       ((root / "quarantine-archive").exists() or
                        (root / "late-close-after-ack").exists()) else "th-steer")
            result = {"thread": {"id": started}}
        elif method == "thread/fork":
            marker = root / "native-history"
            fork_number = 1
            if marker.exists():
                fork_history = root / "fork-history"
                if fork_history.exists():
                    fork_number += len(fork_history.read_text().splitlines())
                with fork_history.open("a") as history:
                    history.write(marker.read_text() + "\n")
            result = {"thread": {"id": f"synthetic-fork-{fork_number}"}}
        elif method == "thread/read":
            result = {"thread": {"id": thread_id, "status": {"type": "active" if turn else "idle"},
                                 "modelProvider": "openai",
                                 "turns": [{"id": f"turn-{turn}", "status": "inProgress"}] if turn else []}}
            if (root / "omit-idle-evidence").exists():
                result["thread"].pop("status")
            if (root / "refresh-paginated-history").exists():
                result["thread"]["historyMode"] = "paginated"
                result["thread"]["turns"] = [{"id": "turn-1", "status": "completed", "items": [
                    {"type": "agentMessage", "id": "synthetic-reply", "text": "must not replace the durable reply"},
                    {"type": "agentMessage", "id": "synthetic-missing", "text": "recovered missing reply"},
                ]}]
            if (root / "refresh-user-history.json").exists():
                result["thread"]["historyMode"] = "paginated"
                result["thread"]["turns"] = [{"id": "turn-1", "status": "completed",
                    "items": json.loads((root / "refresh-user-history.json").read_text())}]
        elif method == "thread/resume" and ((root / "refresh-paginated-history").exists() or
                                           (root / "refresh-user-history.json").exists()):
            result = {"thread": {"id": thread_id}}
        elif method == "thread/compact/start":
            marker = root / "native-history"
            if marker.exists():
                marker.write_text("post-rewrite")
            compactions += 1
            if (root / "send-unscoped-completion").exists():
                emit({"method": "item/completed", "params": {"turnId": "synthetic-compaction-turn",
                      "item": {"type": "agentMessage", "id": "synthetic-unscoped-item", "text": "unscoped reply"}}})
            if ((compactions == 2 and not (root / "hold-observation").exists()) or
                    (root / "observe-without-ack").exists()):
                if (root / "ack-before-observation").exists():
                    emit({"id": request["id"], "result": {}})
                emit({"method": "item/started", "params": {"threadId": "th-steer",
                      "turnId": "synthetic-compaction-turn", "item": {"type": "contextCompaction", "id": "synthetic-compaction-item"}}})
                if (root / "reply-without-ack").exists():
                    emit({"id": request["id"], "error": {"code": -32603, "message": "synthetic no acknowledgement"}})
                continue
        elif method == "turn/start":
            turn += 1
            result = {"turn": {"id": f"turn-{turn}", "status": "inProgress", "items": []}}
            if request["params"]["input"][0]["text"] == "hold with native events":
                emit({"method": "turn/started", "params": {"threadId": "th-steer", "turn": {
                    "id": "synthetic-system", "status": "inProgress", "items": []}}})
                emit({"method": "turn/completed", "params": {"threadId": "th-steer", "turn": {
                    "id": "synthetic-old-prompt", "status": "interrupted", "items": []}}})
        elif method == "turn/steer":
            result = {"turnId": f"turn-{turn}"}
        elif method == "thread/archive":
            if thread_id == "th-steer" and (root / "quarantine-archive").exists():
                source_archives += 1
                if source_archives == 1:
                    emit({"id": request["id"], "error": {"code": -32603, "message": "synthetic archive refusal"}})
                    continue
                deadline = time.monotonic() + 10
                while not (root / "allow-quarantine-close").exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                if (root / "late-compaction-item").exists():
                    emit({"method": "item/completed", "params": {"threadId": thread_id,
                          "turnId": "synthetic-late-turn", "item": {"type": "contextCompaction",
                          "id": "synthetic-late-compaction"}}})
            if thread_id == "th-steer" and (root / "late-close-after-ack").exists():
                emit({"id": request["id"], "result": {}})
                deadline = time.monotonic() + 10
                plan_sent = False
                while not (root / "allow-quarantine-close").exists() and time.monotonic() < deadline:
                    if not plan_sent and (root / "send-late-plan").exists():
                        emit({"method": "turn/plan/updated", "params": {"threadId": thread_id,
                              "turnId": "synthetic-late-turn", "plan": [{"step": "synthetic plan", "status": "pending"}]}})
                        plan_sent = True
                    time.sleep(0.01)
                emit({"method": "thread/closed", "params": {"threadId": thread_id}})
                continue
            emit({"method": "thread/closed", "params": {"threadId": thread_id}})
        if "id" in request:
            emit({"id": request["id"], "result": result})
        if method == 'turn/start' and (root / 'crash').exists():
            crash()
        if method in ("turn/start", "turn/steer") and (root / "focus-echo").exists():
            params = request["params"]
            echo = {"threadId": "th-steer", "turnId": f"turn-{turn}",
                    "item": {"type": "userMessage", "id": f"echo-{method}",
                             "clientId": params["clientUserMessageId"], "content": params["input"]}}
            if method == "turn/start" and (root / "focus-echo-started").exists():
                emit({"method": "item/started", "params": echo})
            emit({"method": "item/completed", "params": echo})
            if method == "turn/steer":
                emit({"method": "turn/completed", "params": {"threadId": "th-steer", "turn": {
                    "id": f"turn-{turn}", "status": "completed", "items": []}}})
                turn = 0
        if method == "turn/start" and request["params"]["input"][0]["text"] == "complete immediately":
            (root / "native-history").write_text("pre-rewrite")
            emit({"method": "item/completed", "params": {"threadId": thread_id, "turnId": f"turn-{turn}",
                  "item": {"type": "agentMessage", "id": "synthetic-reply", "text": "retained transcript"}}})
            emit({"method": "turn/completed", "params": {"threadId": thread_id, "turn": {
                "id": f"turn-{turn}", "status": "completed", "items": []}}})
            turn = 0
        if method == "turn/start" and (root / "approval.json").exists():
            capture = (root / "approval.json").read_text().replace("th-0001", "th-steer").replace("turn-0001", f"turn-{turn}")
            for frame in json.loads(capture)["frames"]:
                emit(frame)
        if method == "turn/steer" and request["params"]["input"][0]["text"] == "finish":
            emit({"method": "item/completed", "params": {"threadId": "th-steer", "turnId": f"turn-{turn}",
                  "item": {"type": "agentMessage", "id": "reply-steer", "text": "guidance reached Codex"}}})
            emit({"method": "turn/completed", "params": {"threadId": "th-steer", "turn": {
                "id": f"turn-{turn}", "status": "completed", "items": []}}})
        if method == "turn/interrupt" and request["params"]["turnId"] == "synthetic-system":
            emit({"method": "turn/completed", "params": {"threadId": "th-steer", "turn": {
                "id": "synthetic-system", "status": "interrupted", "items": []}}})
