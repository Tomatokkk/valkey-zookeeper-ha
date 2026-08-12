#!/usr/bin/env bash
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
ZK_ENSEMBLE_RUNTIME="${ZK_ENSEMBLE_RUNTIME:-$ROOT/.zk/ensemble-runtime}"
ZK_HOME="${ZK_HOME:-$ROOT/.zk/dist}"
ZK_CLIENT_PORTS="${ZK_CLIENT_PORTS:-2181 2182 2183}"
ZK_PEER_PORT_BASE="${ZK_PEER_PORT_BASE:-2888}"
ZK_ELECTION_PORT_BASE="${ZK_ELECTION_PORT_BASE:-3888}"

[[ -x "$ZK_HOME/bin/zkServer.sh" ]] || {
    echo "Missing $ZK_HOME/bin/zkServer.sh; build ZooKeeper first or set ZK_HOME" >&2
    exit 1
}

read -r -a client_ports <<<"$ZK_CLIENT_PORTS"
[[ "${#client_ports[@]}" -eq 3 ]] || { echo "ZK_CLIENT_PORTS must contain exactly three ports" >&2; exit 1; }

members=""
for i in 1 2 3; do
    peer_port=$((ZK_PEER_PORT_BASE + i - 1))
    election_port=$((ZK_ELECTION_PORT_BASE + i - 1))
    members+="server.$i=127.0.0.1:$peer_port:$election_port"$'\n'
done

mkdir -p "$ZK_ENSEMBLE_RUNTIME"
for i in 1 2 3; do
    port="${client_ports[$((i - 1))]}"
    node="$ZK_ENSEMBLE_RUNTIME/node$i"
    pidfile="$node/zookeeper.pid"
    if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
        echo "ZooKeeper ensemble node$i already running on port $port"
        continue
    fi
    if (echo >"/dev/tcp/127.0.0.1/$port") >/dev/null 2>&1; then
        echo "Port $port is already in use" >&2
        exit 1
    fi
    mkdir -p "$node/data" "$node/logs" "$node/conf"
    printf '%s\n' "$i" >"$node/data/myid"
    cat >"$node/conf/zoo.cfg" <<EOF
tickTime=2000
initLimit=10
syncLimit=5
dataDir=$node/data
clientPort=$port
maxClientCnxns=0
admin.enableServer=false
4lw.commands.whitelist=ruok,srvr,mntr,cons
$members
EOF
    ZOO_LOG_DIR="$node/logs" "$ZK_HOME/bin/zkServer.sh" start-foreground "$node/conf/zoo.cfg" \
        >"$node/logs/zookeeper.log" 2>&1 &
    echo $! >"$pidfile"
done

for port in "${client_ports[@]}"; do
    ready=0
    for _ in {1..150}; do
        if timeout 1 bash -c "exec 3<>/dev/tcp/127.0.0.1/$port; printf ruok >&3; head -c 4 <&3" 2>/dev/null |
            grep -q imok; then
            ready=1
            break
        fi
        sleep 0.2
    done
    [[ "$ready" -eq 1 ]] || { echo "ZooKeeper ensemble member on port $port did not become ready" >&2; exit 1; }
done
echo "ZooKeeper ensemble ready: $(IFS=,; echo "${client_ports[*]}")"
