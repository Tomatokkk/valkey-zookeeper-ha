#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leader="$(leader_port)" follower="$(follower_port)"

assert_unsupported() {
    local port="$1"
    shift
    local reply
    reply="$($VALKEY_CLI -p "$port" --raw "$@" 2>&1 || true)"
    [[ "$reply" == *ZKHA_UNSUPPORTED* ]] || {
        echo "expected ZKHA_UNSUPPORTED on port $port for '$*', got: $reply" >&2
        return 1
    }
}

# Complex commands are rejected consistently even when their arguments would
# otherwise return immediately. They must never enter a shared batch channel.
for port in "$leader" "$follower"; do
    assert_unsupported "$port" BLPOP zkha:missing-list 0.01
    assert_unsupported "$port" BRPOP zkha:missing-list 0.01
    assert_unsupported "$port" BLMOVE zkha:source zkha:destination LEFT RIGHT 0.01
    assert_unsupported "$port" BZPOPMIN zkha:missing-zset 0.01
    assert_unsupported "$port" BZMPOP 0.01 1 zkha:missing-zset MIN
    assert_unsupported "$port" XREAD BLOCK 1 STREAMS zkha:missing-stream '$'
    assert_unsupported "$port" XREADGROUP GROUP zkha:group zkha:consumer BLOCK 1 STREAMS zkha:missing-stream '>'
    assert_unsupported "$port" WAIT 1 1
    assert_unsupported "$port" WAITAOF 1 0 1
    assert_unsupported "$port" MULTI
    assert_unsupported "$port" EXEC
    assert_unsupported "$port" DISCARD
    assert_unsupported "$port" WATCH zkha:watched
    assert_unsupported "$port" UNWATCH
    assert_unsupported "$port" EVAL 'return 1' 0
    assert_unsupported "$port" EVALSHA 0000000000000000000000000000000000000000 0
    assert_unsupported "$port" SCRIPT LOAD 'return 1'
    assert_unsupported "$port" FCALL zkha:function 0
    assert_unsupported "$port" SUBSCRIBE zkha:channel
    assert_unsupported "$port" PSUBSCRIBE 'zkha:*'
    assert_unsupported "$port" SSUBSCRIBE zkha:channel
    assert_unsupported "$port" UNSUBSCRIBE zkha:channel
    assert_unsupported "$port" PUBLISH zkha:channel payload
    assert_unsupported "$port" SPUBLISH zkha:channel payload
    assert_unsupported "$port" CLIENT SETNAME zkha-test
    assert_unsupported "$port" CLIENT TRACKING ON
    assert_unsupported "$port" HELLO 3
    assert_unsupported "$port" READONLY
    assert_unsupported "$port" READWRITE
    assert_unsupported "$port" ASKING
    assert_unsupported "$port" RESET
    assert_unsupported "$port" MOVE zkha:key 1
    assert_unsupported "$port" COPY zkha:key zkha:copy DB 1
done

# SELECT is frontend-local. It changes only this client connection's c->db;
# subsequent data commands use a DB-dedicated forwarding pool.
assert_eq "$($VALKEY_CLI -p "$leader" --raw SELECT 1)" OK
assert_eq "$($VALKEY_CLI -p "$follower" --raw SELECT 1)" OK

# Node-local protocol and administration queries remain local and usable.
assert_eq "$($VALKEY_CLI -p "$follower" --raw PING)" PONG
role="$($VALKEY_CLI -p "$follower" --raw INFO zookeeperha | awk -F: '$1=="zk_role" {gsub(/\r/,"",$2);print $2}')"
assert_eq "$role" follower
mapfile -t local_config < <($VALKEY_CLI -p "$follower" --raw CONFIG GET port)
assert_eq "${local_config[1]}" "$follower"

# Destructive server commands are rejected rather than proxied or applied to
# one node locally.
assert_unsupported "$leader" FLUSHDB
assert_unsupported "$follower" FLUSHDB
assert_unsupported "$leader" FLUSHALL
assert_unsupported "$follower" FLUSHALL

pending="$($VALKEY_CLI -p "$follower" --raw INFO zookeeperha | awk -F: '$1=="zk_forward_pending" {gsub(/\r/,"",$2);print $2}')"
assert_eq "$pending" 0
echo PASS
