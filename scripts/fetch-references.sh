#!/usr/bin/env bash
# Fetch (or refresh) the read-only reference checkouts into ./references (gitignored).
set -euo pipefail
# Fail at once instead of waiting at a credential prompt for a repo you cannot read.
export GIT_TERMINAL_PROMPT=0
cd "$(dirname "$0")/.."
mkdir -p references
clone() { # name url
  if [ -d "references/$1/.git" ]; then
    git -C "references/$1" fetch -q --depth 1 origin HEAD && git -C "references/$1" reset -q --hard FETCH_HEAD
  else
    git clone -q --depth 1 "$2" "references/$1"
  fi
  echo "$1 $(git -C "references/$1" log -1 --format='%h %ci')"
}
clone zed https://github.com/zed-industries/zed.git &
clone t3code https://github.com/pingdotgg/t3code.git &
clone agent-client-protocol https://github.com/agentclientprotocol/agent-client-protocol.git &
clone claude-agent-sdk-python https://github.com/anthropics/claude-agent-sdk-python.git &
wait
# Version-matched protocol artifacts from the locally installed CLIs.
mkdir -p references/cli-help references/codex-app-server-schema references/claude-agent-sdk-ts
command -v claude >/dev/null && claude --help > "references/cli-help/claude-$(claude --version | cut -d' ' -f1).txt"
command -v codex >/dev/null && codex app-server generate-json-schema --out references/codex-app-server-schema
(cd references/claude-agent-sdk-ts && npm pack -q @anthropic-ai/claude-agent-sdk >/dev/null && tar xzf ./*.tgz)
