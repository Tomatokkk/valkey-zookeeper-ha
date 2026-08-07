#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"

for port in $ZKHA_PORTS; do
    pidfile="$ZKHA_RUNTIME/pids/node-$port.pid"
    pid=""
    if [[ -f "$pidfile" ]]; then
        pid="$(cat "$pidfile")"
    fi

    # A previous SIGKILL or interrupted test can remove the pid file while a
    # replacement process is already listening. Always clean the test port.
    "$VALKEY_CLI" -h 127.0.0.1 -p "$port" SHUTDOWN NOSAVE >/dev/null 2>&1 || true
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        for _ in {1..50}; do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
        kill -9 "$pid" 2>/dev/null || true
    fi
    rm -f "$pidfile"
done
