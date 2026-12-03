#!/usr/bin/env bash
set -euo pipefail

root=$(git rev-parse --show-toplevel)
base=78a139712d6d09c8ea17940e34242d984cf39133
work=$(mktemp -d)
source_tree=$work/source
fixture=crates/fleet-harness-acp/tests/fixtures/approval-main-trace.json
adapter=crates/fleet-harness-acp/tests/fixtures/approval-main-trace.patch
acp_test=crates/fleet-harness-acp/src/session/permission_tests/approval_projection_preserves_main_raw_trace.rs
daemon_test=crates/fleet-daemon/src/broker/approval_projection_native_wait.rs

mkdir "$source_tree"
git -C "$root" archive "$base" | tar -xf - -C "$source_tree"
mkdir -p "$source_tree/$(dirname "$acp_test")" "$source_tree/$(dirname "$fixture")"
cp "$root/$acp_test" "$source_tree/$acp_test"
cp "$root/$daemon_test" "$source_tree/$daemon_test"
printf '{}\n' > "$source_tree/$fixture"

export CARGO_BUILD_JOBS=8
export CARGO_TARGET_DIR="$root/target"
profile=approval-baseline
profile_config="profile.$profile.inherits=\"test\""
printf 'Capturing %s; logs: %s\n' "$base" "$work"
(
    cd "$source_tree"
    git apply --unidiff-zero "$root/$adapter"
    cargo --config "$profile_config" test --profile "$profile" --locked \
        -p fleet-harness-acp --lib approval_projection_preserves_main_raw_trace:: \
        -- --test-threads=1 --nocapture > "$work/acp.log" 2>&1
    cargo --config "$profile_config" test --profile "$profile" --locked \
        -p fleet-daemon --lib approval_projection_preserves_main_raw_trace_native_wait \
        -- --test-threads=1 --nocapture > "$work/daemon.log" 2>&1
)

awk 'index($0, "MAIN_TRACE ") { print substr($0, index($0, "MAIN_TRACE ") + 11) }' \
    "$work/acp.log" "$work/daemon.log" |
    jq -Rn --arg base "$base" '
        [inputs | capture("^(?<key>[^ ]+) (?<value>.*)$") | .value |= fromjson] as $traces |
        if ($traces | map(.key) | sort) == ["blocked", "byte_cap", "count_cap", "daemon_native_wait",
            "display_blocked", "reannounced", "router_byte_cap", "send_failure", "unannounced", "withdrawal"]
        then {base: $base} + ($traces | from_entries)
        else error("missing or duplicate trace") end
    ' > "$work/trace.json"

jq -r '
    "{\n  \"base\": \(.base | tojson),\n" +
    (del(.base) | to_entries | sort_by(.key) | map(
        "  \(.key | tojson): [\n" + (.value | map("    \(tojson)") | join(",\n")) + "\n  ]"
    ) | join(",\n")) + "\n}"
' "$work/trace.json" > "$work/fixture.json"
cp "$work/fixture.json" "$root/$fixture"
