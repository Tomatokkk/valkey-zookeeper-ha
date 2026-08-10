#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
follower="$(follower_port)"
info_field() {
    $VALKEY_CLI -p "$follower" --raw INFO zookeeperha |
        awk -F: -v field="$1" '$1==field {gsub(/\r/,"",$2);print $2}'
}

batch_before="$(info_field zk_forward_batch_total)"
flush_before="$(info_field zk_forward_before_sleep_flush_total)"

# A single forwarded command cannot fill the configured batch and therefore
# must be flushed by beforeSleep.
$VALKEY_CLI -p "$follower" SET zkha:before-sleep-flush ok >/dev/null
python3 "$TEST_ROOT/tests/zkha/pipeline_fifo.py" "$follower" "${PIPELINE_COUNT:-250}" "${PIPELINE_CLIENTS:-8}"

pending="$(info_field zk_forward_pending)"
queued="$(info_field zk_forward_queued)"
batch_after="$(info_field zk_forward_batch_total)"
flush_after="$(info_field zk_forward_before_sleep_flush_total)"
assert_eq "$pending" 0
assert_eq "$queued" 0
(( batch_after > batch_before )) || { echo "batch counter did not advance" >&2; exit 1; }
(( flush_after > flush_before )) || { echo "beforeSleep flush counter did not advance" >&2; exit 1; }
