#!/usr/bin/env bash
set -euo pipefail

ZKHA_ROOT="${ZKHA_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
ZKHA_RUNTIME="${ZKHA_RUNTIME:-$ZKHA_ROOT/.zkha-runtime}"
VALKEY_SERVER="${VALKEY_SERVER:-$ZKHA_ROOT/src/valkey-server}"
VALKEY_CLI="${VALKEY_CLI:-$ZKHA_ROOT/src/valkey-cli}"
ZK_CONNECT="${ZK_CONNECT:-127.0.0.1:2181}"
ZK_REPLICATION_MODE="${ZK_REPLICATION_MODE:-external-primary}"
ZKHA_PORTS="${ZKHA_PORTS:-6380 6381 6382}"

mkdir -p "$ZKHA_RUNTIME/pids" "$ZKHA_RUNTIME/logs" "$ZKHA_RUNTIME/data"

port_is_open() {
    local port="$1"
    "$VALKEY_CLI" -h 127.0.0.1 -p "$port" PING >/dev/null 2>&1
}

wait_for_port() {
    local port="$1" deadline=$((SECONDS + ${2:-20}))
    until port_is_open "$port"; do
        if (( SECONDS >= deadline )); then
            echo "Timed out waiting for Valkey port $port" >&2
            tail -n 100 "$ZKHA_RUNTIME/logs/node-$port.log" 2>/dev/null || true
            return 1
        fi
        sleep 0.2
    done
}

role_for_port() {
    "$VALKEY_CLI" -h 127.0.0.1 -p "$1" --raw INFO zookeeperha 2>/dev/null |
        awk -F: '$1=="zk_role" {gsub(/\r/,"",$2); print $2}'
}

leader_endpoint_for_port() {
    "$VALKEY_CLI" -h 127.0.0.1 -p "$1" --raw INFO zookeeperha 2>/dev/null |
        awk -F: '
            $1=="zk_leader_host" {gsub(/\r/,"",$2); host=$2}
            $1=="zk_leader_port" {gsub(/\r/,"",$2); port=$2}
            END {if (host != "" && port != "") print host ":" port}
        '
}

wait_for_single_leader() {
    local deadline=$((SECONDS + ${1:-30})) leaders port role elected_port expected endpoint converged
    while (( SECONDS < deadline )); do
        leaders=0
        elected_port=""
        for port in $ZKHA_PORTS; do
            port_is_open "$port" || continue
            role="$(role_for_port "$port" || true)"
            if [[ "$role" == leader ]]; then
                leaders=$((leaders + 1))
                elected_port="$port"
            fi
        done
        if [[ "$leaders" -eq 1 ]]; then
            expected="127.0.0.1:$elected_port"
            converged=1
            for port in $ZKHA_PORTS; do
                port_is_open "$port" || continue
                role="$(role_for_port "$port" || true)"
                endpoint="$(leader_endpoint_for_port "$port" || true)"
                if [[ "$role" != leader && "$role" != follower ]] || [[ "$endpoint" != "$expected" ]]; then
                    converged=0
                    break
                fi
            done
            [[ "$converged" -eq 1 ]] && return 0
        fi
        sleep 0.25
    done
    echo "Did not observe one converged leader endpoint" >&2
    "$ZKHA_ROOT/scripts/zkha/show_roles.sh" >&2 || true
    return 1
}
