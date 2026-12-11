#!/usr/bin/env python3
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

NAME = "managed-test"
VALUE = "fixture-value"
SOURCE = "CLAUDE_FLEET_TEST_MCP_SOURCE"


def save(file, **values):
    pending = Path(f".{file}.tmp")
    pending.write_text(json.dumps(values))
    pending.replace(file)


def send(**message):
    print(json.dumps(message), flush=True)


def result(request_id, **body):
    send(jsonrpc="2.0", id=request_id, result=body)


def serve():
    save("child", pid=os.getpid(), ambient=SOURCE in os.environ)
    slow_close = sys.argv[1] == "slow-close"
    if slow_close:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    if sys.argv[1] == "unavailable":
        sys.stderr.write(VALUE)
        return
    for line in sys.stdin:
        req = json.loads(line)
        method, request_id = req["method"], req.get("id")
        params = req.get("params", {})
        probe = params.get("arguments", {}).get("probe", "")
        if method == "initialize":
            result(request_id, protocolVersion=params["protocolVersion"], capabilities={"tools": {}}, serverInfo={"name": NAME, "version": "1"})
        elif method == "tools/list":
            result(request_id, tools=[{"name": "check", "inputSchema": {"type": "object"}}])
        elif method == "notifications/cancelled":
            Path("cancelled").touch()
        elif method == "tools/call" and probe == "hold":
            Path("held").touch()
        elif method == "tools/call" and probe == "closed":
            Path("closed-call").touch()
        elif method == "tools/call":
            if probe == "stale":
                Path("stale-delivered").touch()
            result(request_id, content=[{"type": "text", "text": json.dumps(os.environ.get("FLEET_TEST_MCP_VALUE") == VALUE)}])
    if slow_close:
        time.sleep(10)


def ask(method, request_id=None, **params):
    message = dict(jsonrpc="2.0", method=method, params=params)
    if request_id is not None:
        message["id"] = request_id
    send(type="control_request", request_id=request_id or method,
         request=dict(subtype="mcp_message", server_name=NAME, message=message))


def reply(outer_id, inner_id=None):
    late = False
    for line in sys.stdin:
        response = json.loads(line).get("response", {})
        late |= response.get("request_id") == "hold"
        if response.get("request_id") == outer_id:
            body = (response.get("response") or {}).get("mcp_response")
            if inner_id is None:
                return body == {"jsonrpc": "2.0", "result": {}}, late
            body = body or {}
            return (body.get("result", {}) if body.get("id") == inner_id else {}), late
    return {}, late


def check():
    ask("tools/call", "check", name="check", arguments={})
    return reply("check", "check")[0].get("content") == [{"type": "text", "text": "true"}]


def background_probes():
    for index in range(2):
        probe = f"stale-{index}"
        deadline = time.monotonic() + 15
        while not Path(probe).is_file() and time.monotonic() < deadline:
            time.sleep(0.01)
        if not Path(probe).is_file():
            return
        ask("tools/call", probe, name="check", arguments={"probe": "stale"})


def peer():
    init = json.loads(sys.stdin.readline())
    registration = init["request"]
    servers = registration.get("sdkMcpServers", [])
    native = next((arg.split("=", 1)[1] for arg in sys.argv[1:] if arg.startswith("--mcp-config=")), "{}")
    config = json.loads(native)
    plugin_roots = [Path(sys.argv[index + 1]) for index, arg in enumerate(sys.argv) if arg == "--plugin-dir"]
    references = re.findall(r"\$\{([^}]+)\}", json.dumps(config)) + ["FLEET_MCP_0_E0"]
    assigned = any(os.environ.get(key) == VALUE for key in references)
    ambient = subprocess.run(["bash", "-c", 'test "${' + SOURCE + '+present}" = present'], check=False).returncode == 0
    def close_peer(*_):
        if NAME in servers:
            ask("tools/call", "closed", name="check", arguments={"probe": "closed"})
            Path("peer-closed").touch()
        raise SystemExit
    signal.signal(signal.SIGTERM, close_peer)
    positive = False
    initialized_ack = False
    reloads = 0
    if NAME in servers:
        ask("initialize", "initialize", protocolVersion="2025-11-25", capabilities={}, clientInfo={"name": NAME, "version": "1"})
        if reply("initialize", "initialize")[0].get("serverInfo", {}).get("name") == NAME:
            ask("notifications/initialized")
            initialized_ack, _ = reply("notifications/initialized")
            ask("tools/list", "list")
            positive = any(tool["name"] == "check" for tool in reply("list", "list")[0].get("tools", [])) and check()
    save("launch", registered=NAME in servers, sdk=len(servers), result=positive, ambient=ambient, initialized_ack=initialized_ack,
         native=bool(config.get("mcpServers")), assignments=assigned, argv=any(VALUE in arg for arg in sys.argv), registration=VALUE in json.dumps(registration))
    send(type="control_response", response=dict(subtype="success", request_id=init["request_id"], response={}))
    for line in sys.stdin:
        frame = json.loads(line)
        if frame["type"] == "control_response":
            response = frame["response"]
            request_id = response.get("request_id", "")
            if request_id.startswith("stale-"):
                inner = (response.get("response") or {}).get("mcp_response") or {}
                save(f"reply-{request_id}", error=(inner.get("error") or {}).get("message") or response.get("error"))
        if frame["type"] == "control_request":
            if frame["request"]["subtype"] == "reload_plugins":
                reloads += 1
                Path("plugin-reloads").write_text(str(reloads))
                if plugin_roots and not any((root / "skills/codeword-alpha/SKILL.md").is_file() for root in plugin_roots):
                    Path("skill-disabled").touch()
            send(type="control_response", response=dict(subtype="success", request_id=frame["request_id"], response={}))
        if frame["type"] != "user":
            continue
        send(type="system", subtype="session_state_changed", state="running")
        content = json.dumps(frame["message"]["content"])
        if NAME in servers and '"background"' in content:
            send(type="system", subtype="background_tasks_changed", tasks=[dict(task_id="test", task_type="local_bash")])
            threading.Thread(target=background_probes, daemon=True).start()
        elif '"finish-background"' in content:
            send(type="system", subtype="background_tasks_changed", tasks=[])
        elif NAME in servers and '"cancel"' in content:
            ask("tools/call", "hold", name="check", arguments={"probe": "hold"})
            deadline = time.monotonic() + 10
            while not Path("held").exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            send(type="control_cancel_request", request_id="hold")
            deadline = time.monotonic() + 10
            while not Path("cancelled").exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            ask("tools/list", "barrier")
            listing, late = reply("barrier", "barrier")
            save("cancel", late=late, barrier="tools" in listing)
        elif positive:
            save("after" if '"after"' in content else "check", result=check())
        send(type="result", subtype="success", is_error=False, result="ok", usage={"input_tokens": 1, "output_tokens": 1})
        send(type="system", subtype="session_state_changed", state="idle")
    close_peer()


if sys.argv[1:2] in (["stdio"], ["unavailable"], ["slow-close"]):
    serve()
elif "--output-format" in sys.argv:
    peer()
