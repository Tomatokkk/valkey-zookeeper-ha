#!/usr/bin/env bash
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
trap '"$ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; "$ROOT/scripts/zk/stop_zookeeper_ensemble.sh" >/dev/null 2>&1 || true' EXIT

"$ROOT/scripts/zk/stop_zookeeper.sh" >/dev/null 2>&1 || true
"$ROOT/scripts/zk/stop_zookeeper_ensemble.sh" >/dev/null 2>&1 || true
"$ROOT/scripts/zk/start_zookeeper_ensemble.sh"
ZK_REPLICATION_MODE="${ZK_REPLICATION_MODE:-disabled}" "$ROOT/tests/zkha/test_ensemble_reconnect.sh"
"$ROOT/scripts/zk/start_zookeeper_ensemble.sh"
ZK_REPLICATION_MODE="${ZK_REPLICATION_MODE:-disabled}" "$ROOT/tests/zkha/test_ensemble_session_expire.sh"
