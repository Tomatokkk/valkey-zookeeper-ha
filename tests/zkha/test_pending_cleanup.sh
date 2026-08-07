#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leader="$(leader_port)" follower="$(follower_port)"
python3 "$TEST_ROOT/tests/zkha/pipeline_fifo.py" "$follower" "${PENDING_PIPELINE_COUNT:-5000}" >/dev/null 2>&1 &
load_pid=$!
sleep 0.05
kill -9 "$(cat "$ZKHA_RUNTIME/pids/node-$leader.pid")"
rm -f "$ZKHA_RUNTIME/pids/node-$leader.pid"
wait "$load_pid" || true
wait_for_single_leader 30
for _ in {1..100}; do
    pending="$($VALKEY_CLI -p "$follower" --raw INFO zookeeperha 2>/dev/null | awk -F: '$1=="zk_forward_pending" {gsub(/\r/,"",$2);print $2}')"
    [[ "$pending" == 0 ]] && { echo PASS; exit 0; }
    sleep 0.1
done
echo "pending requests did not drain" >&2
exit 1
