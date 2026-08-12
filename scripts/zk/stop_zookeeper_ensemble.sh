#!/usr/bin/env bash
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
ZK_ENSEMBLE_RUNTIME="${ZK_ENSEMBLE_RUNTIME:-$ROOT/.zk/ensemble-runtime}"

for i in 1 2 3; do
    pidfile="$ZK_ENSEMBLE_RUNTIME/node$i/zookeeper.pid"
    [[ -f "$pidfile" ]] || continue
    pid="$(cat "$pidfile")"
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
        for _ in {1..100}; do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
        kill -9 "$pid" 2>/dev/null || true
    fi
    rm -f "$pidfile"
done
