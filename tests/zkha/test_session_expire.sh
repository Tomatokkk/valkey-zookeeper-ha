#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; [[ -n "${ZKHA_SESSION_RESTORE_CMD:-}" ]] && eval "$ZKHA_SESSION_RESTORE_CMD" >/dev/null 2>&1 || true; ((rc && rc != 77)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

if [[ -z "${ZKHA_SESSION_EXPIRE_CMD:-}" || -z "${ZKHA_SESSION_RESTORE_CMD:-}" ]]; then
    echo "SKIP: set ZKHA_SESSION_EXPIRE_CMD and ZKHA_SESSION_RESTORE_CMD to isolate only the leader from ZooKeeper" >&2
    exit 77
fi
start_test_cluster
old="$(leader_port)"
export ZKHA_LEADER_PORT="$old"
export ZKHA_LEADER_PID="$(cat "$ZKHA_RUNTIME/pids/node-$old.pid")"
eval "$ZKHA_SESSION_EXPIRE_CMD"
sleep "${ZKHA_SESSION_EXPIRE_WAIT_SECONDS:-14}"
gate="$($VALKEY_CLI -p "$old" --raw INFO zookeeperha | awk -F: '$1=="zk_write_gate" {gsub(/\r/,"",$2);print $2}')"
assert_eq "$gate" 0
eval "$ZKHA_SESSION_RESTORE_CMD"
unset ZKHA_SESSION_RESTORE_CMD
wait_for_single_leader 30
echo PASS
