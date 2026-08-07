#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leaders=0 followers=0
for port in $ZKHA_PORTS; do
    role="$(role_for_port "$port")"
    [[ "$role" == leader ]] && leaders=$((leaders + 1))
    [[ "$role" == follower ]] && followers=$((followers + 1))
done
assert_eq "$leaders" 1
assert_eq "$followers" 2

leader="$(leader_port)"
assert_eq "$($VALKEY_CLI -p "$leader" --raw SET election:test ok)" OK
assert_eq "$($VALKEY_CLI -p "$leader" --raw GET election:test)" ok
echo PASS
