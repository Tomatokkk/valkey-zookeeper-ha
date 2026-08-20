#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leader="$(leader_port)"
follower="$(follower_port)"
follower_log="$ZKHA_RUNTIME/logs/node-$follower.log"

retry_set() {
    local port="$1" db="$2" key="$3" value="$4" deadline=$((SECONDS + 15)) reply
    while (( SECONDS < deadline )); do
        reply="$($VALKEY_CLI -p "$port" -n "$db" --raw SET "$key" "$value" 2>/dev/null || true)"
        [[ "$reply" == OK ]] && return 0
        sleep 0.1
    done
    echo "SET through port $port did not recover for DB $db: $reply" >&2
    return 1
}

assert_unsupported() {
    local port="$1" reply
    shift
    reply="$($VALKEY_CLI -p "$port" -n 1 --raw "$@" 2>&1 || true)"
    [[ "$reply" == *ZKHA_UNSUPPORTED* ]] || {
        echo "expected cross-DB command to be rejected, got: $reply" >&2
        return 1
    }
}

# One frontend connection switches DB repeatedly, then concurrent clients fill
# DB 1/2/3 pools. Identical key names in DB 1 and DB 2 must stay isolated.
python3 "$TEST_ROOT/tests/zkha/multi_db_forwarding.py" "$follower" 12 40
assert_eq "$($VALKEY_CLI -p "$leader" -n 1 --raw GET zkha:db-switch)" db-one
assert_eq "$($VALKEY_CLI -p "$leader" -n 2 --raw GET zkha:db-switch)" db-two
assert_eq "$($VALKEY_CLI -p "$leader" -n 0 --raw GET zkha:db-switch)" ""

assert_unsupported "$follower" MOVE zkha:db-switch 2
assert_unsupported "$follower" SWAPDB 1 2
assert_unsupported "$follower" COPY zkha:db-switch zkha:db-copy DB 2
assert_unsupported "$follower" MIGRATE 127.0.0.1 1 zkha:db-switch 2 1000

# Restart the Follower so every upstream connection is rebuilt. A DB pool is
# lazy-created by the first post-restart request and must SELECT its fixed DB
# before that request can reach the Leader.
ready_before="$(grep -c 'forward database ready:.*db=1 ' "$follower_log" || true)"
kill -9 "$(cat "$ZKHA_RUNTIME/pids/node-$follower.pid")"
rm -f "$ZKHA_RUNTIME/pids/node-$follower.pid"
"$TEST_ROOT/scripts/zkha/start_nodes.sh" >/dev/null
assert_eq "$(role_for_port "$follower")" follower
retry_set "$follower" 1 zkha:db-reconnect db-one-reconnected
deadline=$((SECONDS + 15))
while (( $(grep -c 'forward database ready:.*db=1 ' "$follower_log" || true) <= ready_before )); do
    (( SECONDS < deadline )) || { echo "DB 1 connection did not repeat SELECT after reconnect" >&2; exit 1; }
    sleep 0.1
done
retry_set "$follower" 2 zkha:db-reconnect db-two-reconnected
assert_eq "$($VALKEY_CLI -p "$leader" -n 1 --raw GET zkha:db-reconnect)" db-one-reconnected
assert_eq "$($VALKEY_CLI -p "$leader" -n 2 --raw GET zkha:db-reconnect)" db-two-reconnected

# A global Leader change invalidates every DB pool. A surviving Follower must
# establish fresh connections and repeat SELECT against the new Leader.
old_leader="$leader"
kill -9 "$(cat "$ZKHA_RUNTIME/pids/node-$old_leader.pid")"
rm -f "$ZKHA_RUNTIME/pids/node-$old_leader.pid"
wait_for_single_leader 30
leader="$(leader_port)"
follower="$(follower_port)"
[[ "$leader" != "$old_leader" ]] || { echo "leader did not change" >&2; exit 1; }
retry_set "$follower" 1 zkha:db-new-leader db-one-new-leader
retry_set "$follower" 2 zkha:db-new-leader db-two-new-leader
assert_eq "$($VALKEY_CLI -p "$leader" -n 1 --raw GET zkha:db-new-leader)" db-one-new-leader
assert_eq "$($VALKEY_CLI -p "$leader" -n 2 --raw GET zkha:db-new-leader)" db-two-new-leader

pending="$($VALKEY_CLI -p "$follower" --raw INFO zookeeperha | awk -F: '$1=="zk_forward_pending" {gsub(/\r/,"",$2);print $2}')"
queued="$($VALKEY_CLI -p "$follower" --raw INFO zookeeperha | awk -F: '$1=="zk_forward_queued" {gsub(/\r/,"",$2);print $2}')"
assert_eq "$pending" 0
assert_eq "$queued" 0
echo "PASS old_leader=$old_leader new_leader=$leader"
