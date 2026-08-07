#!/usr/bin/env bash
set -euo pipefail
export ZK_REPLICATION_MODE=valkey-replica
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leader="$(leader_port)"
assert_eq "$($VALKEY_CLI -p "$leader" --raw SET replicated:value before-failover)" OK
for port in $ZKHA_PORTS; do
    [[ "$port" == "$leader" ]] && continue
    for _ in {1..100}; do
        [[ "$($VALKEY_CLI -p "$port" --raw GET replicated:value 2>/dev/null || true)" == before-failover ]] && break
        sleep 0.1
    done
    assert_eq "$($VALKEY_CLI -p "$port" --raw GET replicated:value)" before-failover
done
kill -9 "$(cat "$ZKHA_RUNTIME/pids/node-$leader.pid")"
rm -f "$ZKHA_RUNTIME/pids/node-$leader.pid"
wait_for_single_leader 30
new="$(leader_port)"
assert_eq "$($VALKEY_CLI -p "$new" --raw GET replicated:value)" before-failover
echo "PASS (Valkey replication is asynchronous; this test does not prove zero RPO)"
