#!/usr/bin/env bash
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
ZK_RUNTIME="${ZK_RUNTIME:-$ROOT/.zk/runtime}"
ZK_HOME="${ZK_HOME:-$ROOT/.zk/dist}"
ZK_CLIENT_PORT="${ZK_CLIENT_PORT:-2181}"
PIDFILE="$ZK_RUNTIME/zookeeper.pid"

[[ -x "$ZK_HOME/bin/zkServer.sh" ]] || { echo "Missing $ZK_HOME/bin/zkServer.sh; run build_zookeeper_3.8.4.sh or set ZK_HOME" >&2; exit 1; }
if [[ -f "$PIDFILE" ]] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then
    echo "ZooKeeper already running with PID $(cat "$PIDFILE")"
    exit 0
fi
if (echo >"/dev/tcp/127.0.0.1/$ZK_CLIENT_PORT") >/dev/null 2>&1; then
    echo "Port $ZK_CLIENT_PORT is already in use" >&2
    exit 1
fi

mkdir -p "$ZK_RUNTIME/data" "$ZK_RUNTIME/logs" "$ZK_RUNTIME/conf"
cat >"$ZK_RUNTIME/conf/zoo.cfg" <<EOF
tickTime=2000
initLimit=10
syncLimit=5
dataDir=$ZK_RUNTIME/data
clientPort=$ZK_CLIENT_PORT
maxClientCnxns=0
admin.enableServer=false
4lw.commands.whitelist=ruok,srvr,mntr
EOF

ZOO_LOG_DIR="$ZK_RUNTIME/logs" "$ZK_HOME/bin/zkServer.sh" start-foreground "$ZK_RUNTIME/conf/zoo.cfg" \
    >"$ZK_RUNTIME/logs/zookeeper.log" 2>&1 &
echo $! >"$PIDFILE"
for _ in {1..100}; do
    if timeout 1 bash -c "exec 3<>/dev/tcp/127.0.0.1/$ZK_CLIENT_PORT; printf ruok >&3; head -c 4 <&3" 2>/dev/null | grep -q imok; then
        echo "ZooKeeper ready on 127.0.0.1:$ZK_CLIENT_PORT"
        exit 0
    fi
    kill -0 "$(cat "$PIDFILE")" 2>/dev/null || { tail -n 100 "$ZK_RUNTIME/logs/zookeeper.log"; exit 1; }
    sleep 0.2
done
tail -n 100 "$ZK_RUNTIME/logs/zookeeper.log" >&2
echo "ZooKeeper did not become ready" >&2
exit 1
