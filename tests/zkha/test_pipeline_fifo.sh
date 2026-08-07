#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
python3 "$TEST_ROOT/tests/zkha/pipeline_fifo.py" "$(follower_port)" "${PIPELINE_COUNT:-1000}"
pending="$($VALKEY_CLI -p "$(follower_port)" --raw INFO zookeeperha | awk -F: '$1=="zk_forward_pending" {gsub(/\r/,"",$2);print $2}')"
assert_eq "$pending" 0
