#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"

"$ZKHA_ROOT/scripts/zkha/stop_nodes.sh" || true
if [[ -d "$ZKHA_RUNTIME" ]]; then
    rm -rf -- "$ZKHA_RUNTIME/data" "$ZKHA_RUNTIME/logs" "$ZKHA_RUNTIME/pids"
fi
mkdir -p "$ZKHA_RUNTIME/pids" "$ZKHA_RUNTIME/logs" "$ZKHA_RUNTIME/data"

if [[ -n "${ZK_CLI:-}" && -x "$ZK_CLI" ]]; then
    printf 'deleteall %s\nquit\n' "${ZK_ELECTION_PATH:-/valkey/leader}" | "$ZK_CLI" -server "$ZK_CONNECT" >/dev/null 2>&1 || true
fi
