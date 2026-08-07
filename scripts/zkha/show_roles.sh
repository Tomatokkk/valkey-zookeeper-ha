#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"

printf '%-8s %-12s %-12s %-22s %-8s\n' PORT ROLE WRITE_GATE LEADER PENDING
for port in $ZKHA_PORTS; do
    info="$($VALKEY_CLI -h 127.0.0.1 -p "$port" --raw INFO zookeeperha 2>/dev/null || true)"
    value() { awk -F: -v key="$1" '$1==key {gsub(/\r/,"",$2); print $2}' <<<"$info"; }
    printf '%-8s %-12s %-12s %-22s %-8s\n' "$port" "$(value zk_role)" "$(value zk_write_gate)" \
        "$(value zk_leader_host):$(value zk_leader_port)" "$(value zk_forward_pending)"
done
