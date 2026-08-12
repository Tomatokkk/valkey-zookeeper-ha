#include "server.h"
#include "zk_adapter.h"
#include "zk_replication.h"

static int replication_ready;
static int adapter_election_eligible;

void zkhaReplicationInit(void) {
    replication_ready = 0;
    adapter_election_eligible = zkhaReplicationElectionEligible();
}

int zkhaReplicationElectionEligible(void) {
    if (server.zk_replication_mode != ZKHA_REPLICATION_EXTERNAL_PRIMARY) return 1;
    return server.primary_host == NULL && !server.loading;
}

void zkhaReplicationPrepareRoleChange(void) {
    if (server.zk_replication_mode != ZKHA_REPLICATION_EXTERNAL_PRIMARY) return;
    /* Invalidate the main-thread authority before Valkey applies REPLICAOF.
     * Otherwise a rapid demotion/promotion could leave the old LEADER role in
     * memory and reopen the gate before the fresh sequential node is elected. */
    zkhaSetConnecting(zkhaSessionGeneration(), zkhaSessionId());
    replication_ready = 0;
    adapter_election_eligible = 0;
    zkhaAdapterResetElectionRegistration();
}

void zkhaReplicationApplyRole(zkhaRole role, const char *leader_host, int leader_port) {
    replication_ready = 0;
    if (server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY) {
        int eligible = zkhaReplicationElectionEligible();
        replication_ready = eligible;
        if (role == ZK_ROLE_LEADER && eligible)
            zkhaOpenWriteGate("external HA primary elected ZooKeeper leader");
        return;
    }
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
    if (!server.zk_ha_enabled) return;
    if (server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY) {
        int eligible = zkhaReplicationElectionEligible();
        if (eligible && zkhaAdapterRegistrationResetPending()) eligible = 0;
        if (eligible != adapter_election_eligible) {
            zkhaCloseWriteGate(eligible ? "external HA primary joining ZooKeeper election"
                                        : "external HA demoted this node from primary");
            adapter_election_eligible = eligible;
            replication_ready = eligible;
            zkhaAdapterSetElectionEligible(eligible);
            serverLog(LL_NOTICE, "ZooKeeperHA external primary eligibility: node_id=%s eligible=%d",
                      server.zk_node_id, eligible);
        }
        if (eligible && zkhaCurrentRole() == ZK_ROLE_LEADER)
            zkhaOpenWriteGate("external HA primary remains ZooKeeper leader");
        return;
    }
    if (server.zk_replication_mode == ZKHA_REPLICATION_DISABLED) return;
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
