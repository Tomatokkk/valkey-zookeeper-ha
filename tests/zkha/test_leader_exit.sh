#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
old="$(leader_port)"
pidfile="$ZKHA_RUNTIME/pids/node-$old.pid"
kill -9 "$(cat "$pidfile")"
rm -f "$pidfile"
wait_for_single_leader 30
new="$(leader_port)"
[[ "$new" != "$old" ]] || { echo "leader did not change" >&2; exit 1; }
assert_eq "$($VALKEY_CLI -p "$new" --raw SET failover:test ok)" OK
"$TEST_ROOT/scripts/zkha/start_nodes.sh" >/dev/null
assert_eq "$(role_for_port "$old")" follower
echo PASS
