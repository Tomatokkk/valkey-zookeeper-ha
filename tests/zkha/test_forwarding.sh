#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leader="$(leader_port)" follower="$(follower_port)"
assert_eq "$($VALKEY_CLI -p "$follower" --raw SET forwarded:value 10)" OK
assert_eq "$($VALKEY_CLI -p "$follower" --raw INCR forwarded:value)" 11
assert_eq "$($VALKEY_CLI -p "$leader" --raw GET forwarded:value)" 11
assert_eq "$($VALKEY_CLI -p "$follower" --raw DEL forwarded:value)" 1
assert_eq "$($VALKEY_CLI -p "$leader" --raw EXISTS forwarded:value)" 0
pending="$($VALKEY_CLI -p "$follower" --raw INFO zookeeperha | awk -F: '$1=="zk_forward_pending" {gsub(/\r/,"",$2);print $2}')"
assert_eq "$pending" 0
echo PASS
