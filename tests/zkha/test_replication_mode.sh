#!/usr/bin/env bash
set -euo pipefail
export ZK_REPLICATION_MODE=valkey-replica
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leader="$(leader_port)"
assert_eq "$($VALKEY_CLI -p "$leader" --raw SET replicated:value before-failover)" OK
leader_offset="$($VALKEY_CLI -p "$leader" --raw INFO replication | awk -F: '$1=="primary_repl_offset" {gsub(/\r/,"",$2);print $2}')"
for port in $ZKHA_PORTS; do
    [[ "$port" == "$leader" ]] && continue
    for _ in {1..100}; do
        replica_offset="$($VALKEY_CLI -p "$port" --raw INFO replication | awk -F: '$1=="slave_repl_offset" || $1=="primary_repl_offset" {gsub(/\r/,"",$2);print $2;exit}')"
        [[ -n "$replica_offset" && "$replica_offset" -ge "$leader_offset" ]] && break
        sleep 0.1
    done
    [[ -n "${replica_offset:-}" && "$replica_offset" -ge "$leader_offset" ]] || {
        echo "replica $port did not reach leader offset $leader_offset" >&2
        exit 1
    }
done
kill -9 "$(cat "$ZKHA_RUNTIME/pids/node-$leader.pid")"
rm -f "$ZKHA_RUNTIME/pids/node-$leader.pid"
wait_for_single_leader 30
new="$(leader_port)"
assert_eq "$($VALKEY_CLI -p "$new" --raw GET replicated:value)" before-failover
echo "PASS (Valkey replication is asynchronous; this test does not prove zero RPO)"
