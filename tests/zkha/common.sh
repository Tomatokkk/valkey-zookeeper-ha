#!/usr/bin/env bash
set -euo pipefail

TEST_ROOT="${TEST_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
source "$TEST_ROOT/scripts/zkha/common.sh"

dump_logs() {
    for log in "$ZKHA_RUNTIME"/logs/*.log; do
        [[ -f "$log" ]] || continue
        echo "===== $log =====" >&2
        tail -n 120 "$log" >&2 || true
    done
}

start_test_cluster() {
    "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true
    "$TEST_ROOT/scripts/zkha/start_nodes.sh"
}

leader_port() {
    local port
    for port in $ZKHA_PORTS; do [[ "$(role_for_port "$port" || true)" == leader ]] && { echo "$port"; return 0; }; done
    return 1
}

follower_port() {
    local port
    for port in $ZKHA_PORTS; do [[ "$(role_for_port "$port" || true)" == follower ]] && { echo "$port"; return 0; }; done
    return 1
}

assert_eq() {
    [[ "$1" == "$2" ]] || { echo "assertion failed: expected '$2', got '$1'" >&2; dump_logs; return 1; }
}
