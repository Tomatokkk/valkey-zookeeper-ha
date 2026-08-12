#!/usr/bin/env bash
set -euo pipefail
export ZK_REPLICATION_MODE=external-primary
source "$(cd "$(dirname "$0")" && pwd)/common.sh"
trap 'rc=$?; ((rc)) && dump_logs; "$TEST_ROOT/scripts/zkha/stop_nodes.sh" >/dev/null 2>&1 || true; exit $rc' EXIT

start_test_cluster
leader="$(leader_port)"
replicas=()
for port in $ZKHA_PORTS; do
    [[ "$port" == "$leader" ]] || replicas+=("$port")
done
replica="${replicas[0]}"
info_field() {
    $VALKEY_CLI -p "$1" --raw INFO zookeeperha |
        awk -F: -v field="$2" '$1==field {gsub(/\r/,"",$2);print $2}'
}

# A fast demotion/promotion must never reuse the old low sequence. Role-change
# commands install a registration barrier before Valkey mutates its local role.
bounced="${replicas[0]}"
old_election_node="$(info_field "$bounced" zk_election_node)"
assert_eq "$($VALKEY_CLI -p "$bounced" --raw REPLICAOF 127.0.0.1 "$leader")" OK
assert_eq "$($VALKEY_CLI -p "$bounced" --raw REPLICAOF NO ONE)" OK
assert_eq "$(info_field "$bounced" zk_write_gate)" 0
[[ "$(role_for_port "$bounced" || true)" != leader ]] || {
    echo "rapidly promoted node retained stale Leader authority" >&2
    exit 1
}
deadline=$((SECONDS + 15))
while [[ "$(info_field "$bounced" zk_election_eligible)" != 1 ||
         -z "$(info_field "$bounced" zk_election_node)" ||
         "$(info_field "$bounced" zk_election_node)" == "$old_election_node" ]]; do
    (( SECONDS < deadline )) || { echo "rapid role bounce reused or failed to create a fresh candidate" >&2; exit 1; }
    sleep 0.05
done
assert_eq "$(role_for_port "$leader")" leader
assert_eq "$(role_for_port "$bounced")" follower

# Model one center-local primary with two replicas. Once demoted, replicas must
# withdraw from the global candidate set even though their processes stay up.
for port in "${replicas[@]}"; do
    assert_eq "$($VALKEY_CLI -p "$port" --raw REPLICAOF 127.0.0.1 "$leader")" OK
done
deadline=$((SECONDS + 10))
for port in "${replicas[@]}"; do
    while [[ "$(role_for_port "$port" || true)" == leader ]]; do
        (( SECONDS < deadline )) || { echo "replica $port did not withdraw from election" >&2; exit 1; }
        sleep 0.05
    done
    while [[ "$(info_field "$port" zk_election_eligible)" != 0 || -n "$(info_field "$port" zk_election_node)" ]]; do
        (( SECONDS < deadline )) || { echo "replica $port remained registered as a candidate" >&2; exit 1; }
        sleep 0.05
    done
done

# External HA demotes the old center primary. ZKHA must fence it and withdraw
# its election node without waiting for a ZooKeeper session timeout.
assert_eq "$($VALKEY_CLI -p "$leader" --raw REPLICAOF 127.0.0.1 "$replica")" OK
deadline=$((SECONDS + 10))
while [[ "$(role_for_port "$leader" || true)" == leader ]]; do
    (( SECONDS < deadline )) || { echo "demoted primary did not withdraw from election" >&2; exit 1; }
    sleep 0.05
done
assert_eq "$(info_field "$leader" zk_election_eligible)" 0
reply="$($VALKEY_CLI -p "$leader" --raw SET zkha:demoted rejected 2>&1 || true)"
[[ "$reply" == *NOT_LEADER* || "$reply" == *READONLY* ]] || {
    echo "demoted node accepted or unexpectedly handled a write: $reply" >&2
    exit 1
}

# Until a center-local failover promotes another node, no candidate exists and
# every write remains fenced. No observer may retain a stale Leader endpoint.
for port in $ZKHA_PORTS; do
    role="$(role_for_port "$port" || true)"
    [[ "$role" != leader ]] || { echo "replica became ZooKeeper leader before local promotion" >&2; exit 1; }
    assert_eq "$(info_field "$port" zk_leader_host)" ""
    assert_eq "$(info_field "$port" zk_leader_port)" 0
    reply="$($VALKEY_CLI -p "$port" --raw SET "zkha:no-leader:$port" rejected 2>&1 || true)"
    [[ "$reply" != OK ]] || { echo "node $port accepted a write without a global Leader" >&2; exit 1; }
done

# Simulate completion of center-local failover. The new primary must register a
# fresh ZooKeeper sequential node and become writable only after election.
assert_eq "$($VALKEY_CLI -p "$replica" --raw REPLICAOF NO ONE)" OK
deadline=$((SECONDS + 15))
while [[ "$(role_for_port "$replica" || true)" != leader ]]; do
    (( SECONDS < deadline )) || { echo "promoted external primary did not join and win election" >&2; exit 1; }
    sleep 0.05
done
assert_eq "$(info_field "$replica" zk_election_eligible)" 1
assert_eq "$($VALKEY_CLI -p "$replica" --raw SET zkha:external-primary ok)" OK

# A replica that was never promoted must remain outside the candidate set.
for port in $ZKHA_PORTS; do
    [[ "$port" == "$replica" ]] && continue
    [[ "$(role_for_port "$port" || true)" != leader ]] || { echo "non-primary won ZooKeeper election" >&2; exit 1; }
done

# Two-center model: two local primaries are global candidates, while a replica
# in the active center is not. If the global Leader dies, the other center's
# primary takes over. The failed center's newly promoted primary joins with a
# newer ZooKeeper sequence and must not preempt the healthy global Leader.
start_test_cluster
leader="$(leader_port)"
others=()
for port in $ZKHA_PORTS; do
    [[ "$port" == "$leader" ]] || others+=("$port")
done
remote_primary="${others[0]}"
local_replica="${others[1]}"
assert_eq "$($VALKEY_CLI -p "$local_replica" --raw REPLICAOF 127.0.0.1 "$leader")" OK
deadline=$((SECONDS + 10))
while [[ "$(info_field "$local_replica" zk_election_eligible)" != 0 ||
         -n "$(info_field "$local_replica" zk_election_node)" ]]; do
    (( SECONDS < deadline )) || { echo "center replica remained a global candidate" >&2; exit 1; }
    sleep 0.05
done

kill -9 "$(cat "$ZKHA_RUNTIME/pids/node-$leader.pid")"
rm -f "$ZKHA_RUNTIME/pids/node-$leader.pid"
deadline=$((SECONDS + 20))
while [[ "$(role_for_port "$remote_primary" || true)" != leader ]]; do
    (( SECONDS < deadline )) || { echo "other center primary did not take over" >&2; exit 1; }
    sleep 0.05
done
assert_eq "$($VALKEY_CLI -p "$remote_primary" --raw SET zkha:center-failover remote-won)" OK

assert_eq "$($VALKEY_CLI -p "$local_replica" --raw REPLICAOF NO ONE)" OK
deadline=$((SECONDS + 15))
while [[ "$(info_field "$local_replica" zk_election_eligible)" != 1 ||
         -z "$(info_field "$local_replica" zk_election_node)" ]]; do
    (( SECONDS < deadline )) || { echo "new center primary did not register a fresh candidate" >&2; exit 1; }
    sleep 0.05
done
assert_eq "$(role_for_port "$remote_primary")" leader
assert_eq "$(role_for_port "$local_replica")" follower
assert_eq "$(info_field "$local_replica" zk_leader_port)" "$remote_primary"
echo PASS
