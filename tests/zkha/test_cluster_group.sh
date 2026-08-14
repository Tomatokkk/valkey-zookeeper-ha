#!/usr/bin/env bash
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
VALKEY_SERVER="${VALKEY_SERVER:-$ROOT/src/valkey-server}"
VALKEY_CLI="${VALKEY_CLI:-$ROOT/src/valkey-cli}"
RUNTIME="$ROOT/.zkha-cluster-runtime"
ZK_CONNECT="${ZK_CONNECT:-127.0.0.1:2181}"
ELECTION_PATH="${ZK_ELECTION_PATH:-/valkey/cluster-group-test}"
A_PORTS=(7300 7301 7302 7303 7304 7305)
B_PORTS=(7400 7401 7402 7403 7404 7405)

cleanup() {
    local rc=$?
    for pidfile in "$RUNTIME"/*/valkey.pid; do
        [[ -f "$pidfile" ]] || continue
        kill "$(cat "$pidfile")" >/dev/null 2>&1 || true
    done
    wait >/dev/null 2>&1 || true
    if [[ -x "$ROOT/.zk/dist/bin/zkCli.sh" ]]; then
        "$ROOT/.zk/dist/bin/zkCli.sh" -server "$ZK_CONNECT" deleteall "$ELECTION_PATH" >/dev/null 2>&1 || true
    fi
    ((rc)) && {
        for logfile in "$RUNTIME"/*/valkey.log; do
            [[ -f "$logfile" ]] || continue
            echo "===== $logfile =====" >&2
            tail -n 100 "$logfile" >&2 || true
        done
    }
    exit "$rc"
}
trap cleanup EXIT

info_field() {
    "$VALKEY_CLI" -p "$1" --raw INFO zookeeperha |
        awk -F: -v field="$2" '$1==field {gsub(/\r/,"",$2);print $2}'
}

wait_cluster_ok() {
    local port="$1" deadline=$((SECONDS + 30))
    while ! "$VALKEY_CLI" -p "$port" --raw CLUSTER INFO 2>/dev/null | grep -q '^cluster_state:ok'; do
        (( SECONDS < deadline )) || { echo "cluster on port $port did not become healthy" >&2; return 1; }
        sleep 0.1
    done
}

wait_group() {
    local port="$1" expected="$2" deadline=$((SECONDS + 30))
    while [[ "$(info_field "$port" zk_authority_valid)" != 1 ||
             "$(info_field "$port" zk_leader_group_id)" != "$expected" ]]; do
        (( SECONDS < deadline )) || { echo "port $port did not observe leader group $expected" >&2; return 1; }
        sleep 0.1
    done
}

write_config() {
    local group="$1" port="$2" node_dir="$RUNTIME/$port"
    mkdir -p "$node_dir"
    cat >"$node_dir/valkey.conf" <<EOF
bind 127.0.0.1
protected-mode no
port $port
daemonize yes
pidfile $node_dir/valkey.pid
logfile $node_dir/valkey.log
dir $node_dir
dbfilename dump.rdb
appendonly no
save ""
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 1500
cluster-require-full-coverage yes
zk-ha-enabled yes
zk-connect $ZK_CONNECT
zk-session-timeout-ms 10000
zk-election-path $ELECTION_PATH
zk-node-id $group-$port
zk-cluster-group $group
zk-announce-host 127.0.0.1
zk-announce-port $port
zk-forward-writes yes
zk-forward-pool-size 2
zk-forward-batch-max-requests 16
zk-forward-batch-max-bytes 65536
zk-forward-batch-delay-us 200
zk-forward-request-timeout-ms 3000
zk-forward-connect-timeout-ms 1000
zk-forward-reconnect-delay-ms 200
zk-replication-mode external-primary
EOF
}

start_group_nodes() {
    local group="$1"
    shift
    local port
    for port in "$@"; do
        write_config "$group" "$port"
        "$VALKEY_SERVER" "$RUNTIME/$port/valkey.conf"
    done
}

create_cluster() {
    local endpoints=() port
    for port in "$@"; do endpoints+=("127.0.0.1:$port"); done
    "$VALKEY_CLI" --cluster create "${endpoints[@]}" --cluster-replicas 1 --cluster-yes >/dev/null
}

rm -rf "$RUNTIME"
mkdir -p "$RUNTIME"
"$ROOT/scripts/zk/start_zookeeper.sh" >/dev/null
if [[ -x "$ROOT/.zk/dist/bin/zkCli.sh" ]]; then
    "$ROOT/.zk/dist/bin/zkCli.sh" -server "$ZK_CONNECT" deleteall "$ELECTION_PATH" >/dev/null 2>&1 || true
fi

start_group_nodes center-a "${A_PORTS[@]}"
start_group_nodes center-b "${B_PORTS[@]}"

# Form center A first so its logical group receives the earlier ZooKeeper
# sequence. Center B becomes the standby group regardless of its node count.
create_cluster "${A_PORTS[@]}"
wait_cluster_ok "${A_PORTS[0]}"
wait_group "${A_PORTS[0]}" center-a
create_cluster "${B_PORTS[@]}"
wait_cluster_ok "${B_PORTS[0]}"
wait_group "${B_PORTS[0]}" center-a

eligible_a=0
write_eligible_a=0
registered_a=0
gates_a=0
for port in "${A_PORTS[@]}"; do
    wait_group "$port" center-a
    [[ "$(info_field "$port" zk_cluster_group)" == center-a ]]
    [[ "$(info_field "$port" zk_role)" == leader ]]
    eligible_a=$((eligible_a + $(info_field "$port" zk_election_eligible)))
    write_eligible_a=$((write_eligible_a + $(info_field "$port" zk_write_eligible)))
    [[ -n "$(info_field "$port" zk_election_node)" ]] && registered_a=$((registered_a + 1))
    gates_a=$((gates_a + $(info_field "$port" zk_write_gate)))
done

eligible_b=0
write_eligible_b=0
registered_b=0
gates_b=0
for port in "${B_PORTS[@]}"; do
    wait_group "$port" center-a
    [[ "$(info_field "$port" zk_cluster_group)" == center-b ]]
    [[ "$(info_field "$port" zk_role)" == follower ]]
    eligible_b=$((eligible_b + $(info_field "$port" zk_election_eligible)))
    write_eligible_b=$((write_eligible_b + $(info_field "$port" zk_write_eligible)))
    [[ -n "$(info_field "$port" zk_election_node)" ]] && registered_b=$((registered_b + 1))
    gates_b=$((gates_b + $(info_field "$port" zk_write_gate)))
done

[[ "$eligible_a" == 6 && "$write_eligible_a" == 3 && "$registered_a" == 1 && "$gates_a" == 3 ]] || {
    echo "center-a expected 6 owner-eligible members, 3 writable primaries, 1 candidate and 3 open gates; got eligible=$eligible_a write_eligible=$write_eligible_a registered=$registered_a gates=$gates_a" >&2
    exit 1
}
[[ "$eligible_b" == 6 && "$write_eligible_b" == 3 && "$registered_b" == 1 && "$gates_b" == 0 ]] || {
    echo "center-b expected 6 owner-eligible members, 3 writable primaries, 1 candidate and closed gates; got eligible=$eligible_b write_eligible=$write_eligible_b registered=$registered_b gates=$gates_b" >&2
    exit 1
}

[[ "$($VALKEY_CLI -p "${A_PORTS[0]}" --raw ASKING)" == OK ]]
reply="$($VALKEY_CLI -p "${B_PORTS[0]}" --raw ASKING 2>&1 || true)"
[[ "$reply" == *NOT_LEADER* ]] || { echo "losing group accepted ASKING: $reply" >&2; exit 1; }

# ZKHA forwards before the losing center's native slot redirect. The winning
# seed may return MOVED, which a standard Cluster client follows to the slot
# primary inside center A.
reply="$($VALKEY_CLI -c -p "${B_PORTS[0]}" --raw SET '{zkha-group}:key' value 2>/dev/null | tail -n 1)"
[[ "$reply" == OK ]] || { echo "cross-center cluster write failed: $reply" >&2; exit 1; }
reply="$($VALKEY_CLI -c -p "${A_PORTS[1]}" --raw GET '{zkha-group}:key' 2>/dev/null | tail -n 1)"
[[ "$reply" == value ]] || { echo "winning cluster did not contain forwarded value: $reply" >&2; exit 1; }

# Fail over one shard inside center-a. Group ownership is independent of the
# shard's native primary role, so the logical candidate and its ZK sequence
# remain stable while write eligibility moves to the promoted replica.
old_seed_port="$(info_field "${A_PORTS[0]}" zk_leader_port)"
old_election_node="$(info_field "$old_seed_port" zk_election_node)"
read -r primary_id old_primary_port < <($VALKEY_CLI -p "${A_PORTS[0]}" --raw CLUSTER NODES |
    awk '$3 ~ /master/ {split($2,a,":"); split(a[2],b,"@"); print $1, b[1]; exit}')
replica_port="$($VALKEY_CLI -p "${A_PORTS[0]}" --raw CLUSTER NODES |
    awk -v primary="$primary_id" '$4==primary {split($2,a,":"); split(a[2],b,"@"); print b[1]; exit}')"
[[ -n "$primary_id" && -n "$old_primary_port" && -n "$replica_port" ]] || {
    echo "unable to locate a primary/replica pair for center-local failover" >&2
    exit 1
}

deadline=$((SECONDS + 30))
while ! $VALKEY_CLI -p "$replica_port" --raw INFO replication |
    grep -q '^master_link_status:up'; do
    (( SECONDS < deadline )) || { echo "replica $replica_port did not synchronize" >&2; exit 1; }
    sleep 0.1
done
[[ "$($VALKEY_CLI -p "$replica_port" --raw CLUSTER FAILOVER)" == OK ]]

deadline=$((SECONDS + 30))
while [[ "$(info_field "$old_primary_port" zk_write_eligible)" != 0 ||
         "$(info_field "$replica_port" zk_write_eligible)" != 1 ||
         "$(info_field "$old_primary_port" zk_write_gate)" != 0 ||
         "$(info_field "$replica_port" zk_write_gate)" != 1 ||
         "$(info_field "${B_PORTS[0]}" zk_leader_group_id)" != center-a ||
         "$(info_field "$old_seed_port" zk_election_node)" != "$old_election_node" ]]; do
    (( SECONDS < deadline )) || { echo "center-local failover did not converge without changing leader group" >&2; exit 1; }
    sleep 0.1
done
reply="$($VALKEY_CLI -c -p "${B_PORTS[1]}" --raw INCR '{zkha-group}:counter' 2>/dev/null | tail -n 1)"
[[ "$reply" == 1 ]] || { echo "write after center-local failover failed: $reply" >&2; exit 1; }

# Removing the whole winning cluster removes every member lease. Only then
# does ZooKeeper promote center-b as the new logical Leader group.
for port in "${A_PORTS[@]}"; do
    [[ -f "$RUNTIME/$port/valkey.pid" ]] || continue
    kill "$(cat "$RUNTIME/$port/valkey.pid")"
done
deadline=$((SECONDS + 30))
while [[ "$(info_field "${B_PORTS[0]}" zk_leader_group_id)" != center-b ]]; do
    (( SECONDS < deadline )) || { echo "standby cluster did not become leader after center-a stopped" >&2; exit 1; }
    sleep 0.1
done

gates_b_after=0
for port in "${B_PORTS[@]}"; do
    wait_group "$port" center-b
    [[ "$(info_field "$port" zk_role)" == leader ]]
    gates_b_after=$((gates_b_after + $(info_field "$port" zk_write_gate)))
done
[[ "$gates_b_after" == 3 ]] || {
    echo "center-b expected 3 open primary gates after group failover, got $gates_b_after" >&2
    exit 1
}
reply="$($VALKEY_CLI -c -p "${B_PORTS[0]}" --raw SET '{zkha-group}:after-global-failover' ok 2>/dev/null | tail -n 1)"
[[ "$reply" == OK ]] || { echo "new leader cluster rejected write: $reply" >&2; exit 1; }

echo "PASS initial_leader=center-a new_leader=center-b center_a_registered=$registered_a center_b_registered=$registered_b old_seed=$old_seed_port promoted=$replica_port"
