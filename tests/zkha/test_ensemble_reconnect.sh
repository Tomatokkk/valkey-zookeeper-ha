#!/usr/bin/env bash
set -euo pipefail

export ZK_CONNECT="${ZK_CONNECT:-127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183}"
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
ZK_ENSEMBLE_RUNTIME="${ZK_ENSEMBLE_RUNTIME:-$TEST_ROOT/.zk/ensemble-runtime}"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

info_field() {
    $VALKEY_CLI -p "$1" --raw INFO zookeeperha |
        awk -F: -v field="$2" '$1==field {gsub(/\r/,"",$2);print $2}'
}

start_test_cluster
leader="$(leader_port)"
old_session="$(info_field "$leader" zk_session_id)"
old_session_generation="$(info_field "$leader" zk_session_generation)"
old_election_node="$(info_field "$leader" zk_election_node)"
session_hex="$(printf '%x' "$old_session")"

connected_node=""
for i in 1 2 3; do
    port=$((2180 + i))
    if timeout 2 bash -c "exec 3<>/dev/tcp/127.0.0.1/$port; printf cons >&3; cat <&3" 2>/dev/null |
        grep -qi "sid=0x$session_hex"; then
        connected_node="$i"
        break
    fi
done
[[ -n "$connected_node" ]] || { echo "unable to locate Leader Session in ZooKeeper ensemble" >&2; exit 1; }

pidfile="$ZK_ENSEMBLE_RUNTIME/node$connected_node/zookeeper.pid"
[[ -f "$pidfile" ]] || { echo "missing ensemble pidfile $pidfile" >&2; exit 1; }
stopped_pid="$(cat "$pidfile")"
kill "$stopped_pid"
rm -f "$pidfile"
for _ in {1..100}; do
    kill -0 "$stopped_pid" 2>/dev/null || break
    sleep 0.05
done
kill -0 "$stopped_pid" 2>/dev/null && { echo "ZooKeeper member $connected_node did not stop" >&2; exit 1; }

# Give libzookeeper time to leave the dead socket and attach the same Session
# to one of the two surviving quorum members before checking identity.
sleep 2

deadline=$((SECONDS + 20))
while [[ "$(info_field "$leader" zk_authority_valid)" != 1 ||
         "$(role_for_port "$leader" || true)" != leader ]]; do
    (( SECONDS < deadline )) || { echo "Leader did not recover on a surviving ZooKeeper member" >&2; exit 1; }
    sleep 0.05
done

assert_eq "$(info_field "$leader" zk_session_id)" "$old_session"
assert_eq "$(info_field "$leader" zk_session_generation)" "$old_session_generation"
assert_eq "$(info_field "$leader" zk_election_node)" "$old_election_node"
assert_eq "$(leader_port)" "$leader"
assert_eq "$($VALKEY_CLI -p "$leader" --raw SET zkha:ensemble-reconnect ok)" OK
echo "PASS session=$old_session election_node=$old_election_node stopped_zk_node=$connected_node"
