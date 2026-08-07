#include "server.h"
#include "zk_replication.h"

static int replication_ready;

void zkhaReplicationInit(void) {
    replication_ready = 0;
}

void zkhaReplicationApplyRole(zkhaRole role, const char *leader_host, int leader_port) {
    replication_ready = 0;
    if (server.zk_replication_mode == ZKHA_REPLICATION_DISABLED) {
        if (role == ZK_ROLE_LEADER) zkhaOpenWriteGate("ZooKeeper leader elected; replication coordination disabled");
        return;
    }

    if (role == ZK_ROLE_LEADER) {
        zkhaCloseWriteGate("promoting Valkey replication role");
        replicationUnsetPrimary();
        replication_ready = server.primary_host == NULL;
        if (replication_ready) {
            serverLog(LL_NOTICE, "ZooKeeperHA replication role: node_id=%s role=primary", server.zk_node_id);
            zkhaOpenWriteGate("Valkey primary promotion complete");
        }
    } else if (role == ZK_ROLE_FOLLOWER && leader_host && leader_host[0] && leader_port > 0) {
        zkhaCloseWriteGate("configuring Valkey replica source");
        if (!server.primary_host || strcasecmp(server.primary_host, leader_host) || server.primary_port != leader_port) {
            replicationSetPrimary((char *)leader_host, leader_port, 0);
            serverLog(LL_NOTICE, "ZooKeeperHA replication role: node_id=%s role=replica primary=%s:%d",
                      server.zk_node_id, leader_host, leader_port);
        }
    }
}

void zkhaReplicationCron(void) {
    if (!server.zk_ha_enabled || server.zk_replication_mode == ZKHA_REPLICATION_DISABLED) return;
    if (zkhaCurrentRole() == ZK_ROLE_LEADER) {
        int ready = server.primary_host == NULL;
        if (ready && !replication_ready) zkhaOpenWriteGate("Valkey primary ready");
        replication_ready = ready;
    } else if (zkhaCurrentRole() == ZK_ROLE_FOLLOWER) {
        replication_ready = server.primary_host && server.repl_state == REPL_STATE_CONNECTED;
    } else {
        replication_ready = 0;
    }
}

int zkhaReplicationReady(void) {
    return replication_ready;
}
