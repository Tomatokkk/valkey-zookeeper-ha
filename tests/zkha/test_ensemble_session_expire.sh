#!/usr/bin/env bash
set -euo pipefail

export ZK_CONNECT="${ZK_CONNECT:-127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183}"
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
isolate_rule=(-p tcp --dport 2181:2183 -m comment --comment zkha-session-expire-test -j REJECT --reject-with tcp-reset)
cleanup() {
    local rc=$?
    iptables -D OUTPUT "${isolate_rule[@]}" >/dev/null 2>&1 || true
    ((rc)) && dump_logs
    "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true
    exit "$rc"
}
trap cleanup EXIT

info_field() {
    $VALKEY_CLI -p "$1" --raw INFO zookeeperha |
        awk -F: -v field="$2" '$1==field {gsub(/\r/,"",$2);print $2}'
}

start_test_cluster
old_leader="$(leader_port)"
old_session="$(info_field "$old_leader" zk_session_id)"
old_election_node="$(info_field "$old_leader" zk_election_node)"

iptables -C OUTPUT "${isolate_rule[@]}" >/dev/null 2>&1 || iptables -I OUTPUT 1 "${isolate_rule[@]}"
deadline=$((SECONDS + 5))
while [[ "$(info_field "$old_leader" zk_authority_valid)" != 0 ]]; do
    (( SECONDS < deadline )) || { echo "Leader did not fail closed after losing the ensemble" >&2; exit 1; }
    sleep 0.05
done
reply="$($VALKEY_CLI -p "$old_leader" --raw SET zkha:expired-session rejected 2>&1 || true)"
[[ "$reply" == *NOT_LEADER* ]] || { echo "SET was not fenced while ZooKeeper authority was unavailable: $reply" >&2; exit 1; }
reply="$($VALKEY_CLI -p "$old_leader" --raw INCR zkha:expired-session-counter 2>&1 || true)"
[[ "$reply" == *NOT_LEADER* ]] || { echo "INCR was not fenced while ZooKeeper authority was unavailable: $reply" >&2; exit 1; }
reply="$($VALKEY_CLI -p "$old_leader" --raw HSET zkha:expired-hash field rejected 2>&1 || true)"
[[ "$reply" == *NOT_LEADER* ]] || { echo "HSET was not fenced while ZooKeeper authority was unavailable: $reply" >&2; exit 1; }
reply="$($VALKEY_CLI -p "$old_leader" --raw GET zkha:expired-session 2>&1 || true)"
[[ "$reply" == *NOT_LEADER* ]] || { echo "GET fell back to local data without ZooKeeper authority: $reply" >&2; exit 1; }

# Keep ZooKeeper quorum running while this client is isolated beyond the
# negotiated 10s Session timeout, then restore client connectivity.
sleep "${ZKHA_EXPIRE_WAIT_SECONDS:-16}"
iptables -D OUTPUT "${isolate_rule[@]}"
wait_for_single_leader 40
new_leader="$(leader_port)"
new_session="$(info_field "$new_leader" zk_session_id)"
new_election_node="$(info_field "$new_leader" zk_election_node)"

[[ "$new_session" != "$old_session" ]] || { echo "expired ZooKeeper Session was reused" >&2; exit 1; }
[[ "$new_election_node" != "$old_election_node" ]] || { echo "expired election node was reused" >&2; exit 1; }
assert_eq "$($VALKEY_CLI -p "$new_leader" --raw INCR zkha:after-session-expire)" 1
echo "PASS old_session=$old_session new_session=$new_session old_node=$old_election_node new_node=$new_election_node"
