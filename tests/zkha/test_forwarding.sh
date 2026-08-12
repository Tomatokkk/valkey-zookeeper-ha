#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leader="$(leader_port)" follower="$(follower_port)"
assert_eq "$($VALKEY_CLI -p "$follower" --raw SET forwarded:value 10)" OK
assert_eq "$($VALKEY_CLI -p "$follower" --raw INCR forwarded:value)" 11
assert_eq "$($VALKEY_CLI -p "$leader" --raw GET forwarded:value)" 11
assert_eq "$($VALKEY_CLI -p "$follower" --raw GET forwarded:value)" 11
assert_eq "$($VALKEY_CLI -p "$follower" --raw INCRBY forwarded:value 5)" 16
assert_eq "$($VALKEY_CLI -p "$leader" --raw GET forwarded:value)" 16

# Representative non-blocking data families must all execute on the Leader.
assert_eq "$($VALKEY_CLI -p "$follower" --raw HSET forwarded:hash field value)" 1
assert_eq "$($VALKEY_CLI -p "$leader" --raw HGET forwarded:hash field)" value
assert_eq "$($VALKEY_CLI -p "$follower" --raw LPUSH forwarded:list one)" 1
assert_eq "$($VALKEY_CLI -p "$leader" --raw LPOP forwarded:list)" one
assert_eq "$($VALKEY_CLI -p "$follower" --raw SADD forwarded:set member)" 1
assert_eq "$($VALKEY_CLI -p "$leader" --raw SISMEMBER forwarded:set member)" 1
assert_eq "$($VALKEY_CLI -p "$follower" --raw ZADD forwarded:zset 1 member)" 1
assert_eq "$($VALKEY_CLI -p "$leader" --raw ZSCORE forwarded:zset member)" 1
assert_eq "$($VALKEY_CLI -p "$follower" --raw SETBIT forwarded:bitmap 9 1)" 0
assert_eq "$($VALKEY_CLI -p "$leader" --raw GETBIT forwarded:bitmap 9)" 1
assert_eq "$($VALKEY_CLI -p "$follower" --raw PFADD forwarded:hll one two)" 1
assert_eq "$($VALKEY_CLI -p "$leader" --raw PFCOUNT forwarded:hll)" 2
assert_eq "$($VALKEY_CLI -p "$follower" --raw GEOADD forwarded:geo 116.397 39.908 beijing)" 1
mapfile -t geopos < <($VALKEY_CLI -p "$leader" --raw GEOPOS forwarded:geo beijing)
[[ -n "${geopos[0]:-}" && -n "${geopos[1]:-}" ]] || { echo "GEOADD was not forwarded" >&2; exit 1; }
assert_eq "$($VALKEY_CLI -p "$follower" --raw MSET forwarded:m1 one forwarded:m2 two)" OK
mapfile -t mget_values < <($VALKEY_CLI -p "$leader" --raw MGET forwarded:m1 forwarded:m2)
assert_eq "${mget_values[0]}" one
assert_eq "${mget_values[1]}" two
stream_id="$($VALKEY_CLI -p "$follower" --raw XADD forwarded:stream '*' field value)"
[[ "$stream_id" == *-* ]] || { echo "XADD was not forwarded: $stream_id" >&2; exit 1; }
assert_eq "$($VALKEY_CLI -p "$leader" --raw XLEN forwarded:stream)" 1
assert_eq "$($VALKEY_CLI -p "$follower" --raw COPY forwarded:hash forwarded:hash-copy)" 1
assert_eq "$($VALKEY_CLI -p "$leader" --raw HGET forwarded:hash-copy field)" value
assert_eq "$($VALKEY_CLI -p "$follower" --raw RPUSH forwarded:sortable 3 1 2)" 3
assert_eq "$($VALKEY_CLI -p "$follower" --raw SORT forwarded:sortable STORE forwarded:sorted)" 3
mapfile -t sorted_values < <($VALKEY_CLI -p "$leader" --raw LRANGE forwarded:sorted 0 -1)
assert_eq "${sorted_values[*]}" "1 2 3"
assert_eq "$($VALKEY_CLI -p "$follower" --raw DEL forwarded:value)" 1
assert_eq "$($VALKEY_CLI -p "$leader" --raw EXISTS forwarded:value)" 0
pending="$($VALKEY_CLI -p "$follower" --raw INFO zookeeperha | awk -F: '$1=="zk_forward_pending" {gsub(/\r/,"",$2);print $2}')"
assert_eq "$pending" 0
echo PASS
