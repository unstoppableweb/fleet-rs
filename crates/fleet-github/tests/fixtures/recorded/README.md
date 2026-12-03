# Recorded GitHub responses

Recorded on 2026-11-07 from a public repository using `GhCli` and the real `Github` broker.

```sh
export CARGO_TARGET_DIR=target/agents/wt-git-pr
FLEET_LIVE_TESTS=1 FLEET_RECORD_FIXTURES=1 FLEET_RECORD_REPO=cli/cli cargo test -p fleet-github --features record --test record record_github_fixtures -- --ignored --exact --nocapture
```

The recorder captured raw REST gate and GraphQL response bodies in memory. Before writing, one deterministic identity map scrubbed both responses. Repository URLs, owners, logins, branch names, titles, bodies and head object IDs are synthetic. Emails, avatars, user URLs, node IDs and unread fields are dropped. States, timestamps, numbers, merge queue/check structures, rateLimit and selected response headers are retained. No request headers or credentials were captured. Original identity strings are checked before either JSON file is written. The source repository name is intentionally omitted.

Replay tests never call GitHub; they move only expired quota reset times into a fresh window in memory. The recorded files remain unchanged. Synthetic fixtures in the parent directory remain separate edge-case coverage.
