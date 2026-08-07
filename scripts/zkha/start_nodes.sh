#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"

[[ -x "$VALKEY_SERVER" ]] || { echo "Missing $VALKEY_SERVER; build with BUILD_ZK_HA=yes first" >&2; exit 1; }

index=1
for port in $ZKHA_PORTS; do
    pidfile="$ZKHA_RUNTIME/pids/node-$port.pid"
    if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
        echo "node$index already running on port $port"
        index=$((index + 1))
        continue
    fi
    if port_is_open "$port"; then
        echo "Port $port is already in use" >&2
        exit 1
    fi
    rm -f "$pidfile"
    mkdir -p "$ZKHA_RUNTIME/data/node$index"
    "$VALKEY_SERVER" "$ZKHA_ROOT/conf/valkey-zk-node$index.conf" \
        --port "$port" \
        --zk-connect "$ZK_CONNECT" \
        --zk-announce-port "$port" \
        --zk-replication-mode "$ZK_REPLICATION_MODE" \
        --daemonize yes \
        --pidfile "$pidfile" \
        --logfile "$ZKHA_RUNTIME/logs/node-$port.log" \
        --dir "$ZKHA_RUNTIME/data/node$index"
    wait_for_port "$port" 20
    index=$((index + 1))
done

wait_for_single_leader 30
"$ZKHA_ROOT/scripts/zkha/show_roles.sh"
