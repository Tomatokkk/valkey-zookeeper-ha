#include "server.h"
#include "zkha.h"
#include "zk_adapter.h"
#include "zk_forwarder.h"
#include "zk_leader_state.h"
#include "zk_replication.h"

#include <ctype.h>
#include <string.h>

static int zkha_started;

static int validIdentity(const char *value) {
    if (!value || !value[0]) return 0;
    for (const unsigned char *p = (const unsigned char *)value; *p; p++)
        if (!isalnum(*p) && *p != '-' && *p != '_' && *p != '.' && *p != ':') return 0;
    return 1;
}

int zkhaValidateConfig(void) {
    if (!server.zk_ha_enabled) return C_OK;
    if (!server.zk_connect || !server.zk_connect[0]) {
        serverLog(LL_WARNING, "ZooKeeperHA configuration error: zk-connect must not be empty");
        return C_ERR;
    }
    if (!validIdentity(server.zk_node_id)) {
        serverLog(LL_WARNING, "ZooKeeperHA configuration error: zk-node-id is empty or contains unsafe characters");
        return C_ERR;
    }
    if (!validIdentity(server.zk_announce_host) || server.zk_announce_port <= 0 || server.zk_announce_port > 65535) {
        serverLog(LL_WARNING, "ZooKeeperHA configuration error: zk-announce-host/port is invalid");
        return C_ERR;
    }
    size_t pathlen = server.zk_election_path ? strlen(server.zk_election_path) : 0;
    if (pathlen < 2 || pathlen >= 480 || server.zk_election_path[0] != '/' ||
        server.zk_election_path[pathlen - 1] == '/' || strstr(server.zk_election_path, "//")) {
        serverLog(LL_WARNING, "ZooKeeperHA configuration error: zk-election-path must be an absolute canonical path");
        return C_ERR;
    }
    if (server.cluster_enabled) {
        serverLog(LL_WARNING, "ZooKeeperHA configuration error: cluster-enabled and zk-ha-enabled cannot be combined");
        return C_ERR;
    }
    return C_OK;
}

int zkhaInit(void) {
    zkhaLeaderStateInit();
    if (!server.zk_ha_enabled) return C_OK;
    zkhaReplicationInit();
    zkhaForwarderInit();
    zkha_started = 1;
    if (zkhaAdapterStart(zkhaReplicationElectionEligible()) == C_ERR) {
        serverLog(LL_WARNING, "ZooKeeperHA failed to initialize adapter; writes remain fenced");
        return C_ERR;
    }
    return C_OK;
}

void zkhaCron(void) {
    if (zkha_started) zkhaReplicationCron();
}

void zkhaBeforeSleep(void) {
    if (zkha_started) zkhaForwarderBeforeSleep();
}

void zkhaBeginShutdown(void) {
    if (!zkha_started) return;
    zkhaSetStopping();
    zkhaForwarderShutdown();
    zkhaAdapterShutdown();
    zkha_started = 0;
}

void zkhaClientDisconnected(uint64_t client_id) {
    if (zkha_started) zkhaForwarderCancelClient(client_id);
}

static int followerStatefulCommand(client *c) {
    const char *name = c->cmd->fullname;
    static const char *unsupported[] = {
        "multi", "exec", "discard", "watch", "unwatch", "eval",
        "evalsha", "eval_ro", "evalsha_ro", "fcall", "fcall_ro", "subscribe",
        "psubscribe", "ssubscribe", "unsubscribe", "punsubscribe", "sunsubscribe", "monitor",
        "client", "config", "cluster", "module", "replicaof", "slaveof",
        "select", NULL};
    for (int i = 0; unsupported[i]; i++)
        if (!strcasecmp(name, unsupported[i])) return 1;
    return 0;
}

int zkhaHandleCommand(client *c, int is_write_command, int is_read_command) {
    if (!server.zk_ha_enabled) return 0;
    if (server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY &&
        (!strcasecmp(c->cmd->fullname, "replicaof") || !strcasecmp(c->cmd->fullname, "slaveof"))) {
        zkhaCloseWriteGate("external HA requested local replication role change");
        zkhaReplicationPrepareRoleChange();
        return 0;
    }
    zkhaRole role = zkhaCurrentRole();

    if (role == ZK_ROLE_LEADER) {
        if (!strcasecmp(c->cmd->fullname, "multi")) c->zkha_role_generation = zkhaRoleGeneration();
        if (is_write_command && !zkhaCanAcceptWrite()) {
            addReplyError(c, "-NOT_LEADER no valid leader");
            return 1;
        }
        if (is_write_command && c->flag.multi && c->zkha_role_generation != zkhaRoleGeneration()) {
            discardTransaction(c);
            addReplyError(c, "-NOT_LEADER leader changed");
            return 1;
        }
        return 0;
    }

    if (role == ZK_ROLE_FOLLOWER) {
        if (followerStatefulCommand(c)) {
            addReplyError(c, "-NOT_LEADER command is stateful or unsupported on follower");
            return 1;
        }
        if (is_write_command && !server.zk_forward_writes) {
            addReplyError(c, "-NOT_LEADER write forwarding disabled");
            return 1;
        }
        int forward = (is_write_command && server.zk_forward_writes) ||
                      (is_read_command && server.zk_forward_reads) || zkhaForwarderHasPending(c->id);
        if (forward) {
            zkhaForwarderEnqueue(c);
            return 1;
        }
        return 0;
    }

    if (is_write_command || (is_read_command && server.zk_forward_reads)) {
        addReplyError(c, "-NOT_LEADER no valid leader");
        return 1;
    }
    return 0;
}

int zkhaVerifyLocalWrite(client *c, int is_write_command) {
    if (!server.zk_ha_enabled || !is_write_command) return 0;
    if (server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY &&
        (!strcasecmp(c->cmd->fullname, "replicaof") || !strcasecmp(c->cmd->fullname, "slaveof")))
        return 0;
    if (server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY &&
        !zkhaReplicationElectionEligible()) {
        addReplyError(c, "-NOT_LEADER local node is not external primary");
        return 1;
    }
    if (!zkhaCanAcceptWrite()) {
        addReplyError(c, "-NOT_LEADER leader changed");
        return 1;
    }
    return 0;
}

sds zkhaAppendInfo(sds info) {
    const char *state_name = (zkhaCurrentRole() == ZK_ROLE_LEADER || zkhaCurrentRole() == ZK_ROLE_FOLLOWER)
                                 ? "connected"
                                 : zkhaRoleName(zkhaCurrentRole());
    char host[256] = "";
    int port = 0;
    zkhaGetLeaderEndpoint(host, sizeof(host), &port, NULL);
    return sdscatprintf(info,
                        "# ZooKeeperHA\r\n"
                        "zk_ha_enabled:%d\r\n"
                        "zk_state:%s\r\n"
                        "zk_session_id:%llu\r\n"
                        "zk_election_path:%s\r\n"
                        "zk_election_node:%s\r\n"
                        "zk_role:%s\r\n"
                        "zk_session_generation:%llu\r\n"
                        "zk_role_generation:%llu\r\n"
                        "zk_write_gate:%d\r\n"
                        "zk_leader_node_id:%s\r\n"
                        "zk_leader_host:%s\r\n"
                        "zk_leader_port:%d\r\n"
                        "zk_forward_connections:%lld\r\n"
                        "zk_forward_pending:%lld\r\n"
                        "zk_forward_queued:%lld\r\n"
                        "zk_forward_batch_total:%lld\r\n"
                        "zk_forward_before_sleep_flush_total:%lld\r\n"
                        "zk_forward_timeout_total:%lld\r\n"
                        "zk_leader_change_total:%lld\r\n"
                        "zk_replication_mode:%s\r\n"
                        "zk_election_eligible:%d\r\n"
                        "zk_replication_ready:%d\r\n",
                        server.zk_ha_enabled, state_name, zkhaSessionId(),
                        server.zk_election_path ? server.zk_election_path : "", zkhaElectionNode(),
                        zkhaRoleName(zkhaCurrentRole()), (unsigned long long)zkhaSessionGeneration(),
                        (unsigned long long)zkhaRoleGeneration(), zkhaCanAcceptWrite(), zkhaLeaderNodeId(), host, port,
                        zkhaForwarderConnectionCount(), zkhaForwarderPendingCount(), zkhaForwarderQueuedCount(),
                        zkhaForwarderBatchTotal(), zkhaForwarderBeforeSleepFlushTotal(),
                        zkhaForwarderTimeoutTotal(), zkhaLeaderChangeTotal(),
                        server.zk_replication_mode == ZKHA_REPLICATION_VALKEY_REPLICA
                            ? "valkey-replica"
                            : server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY ? "external-primary"
                                                                                              : "disabled",
                        zkhaReplicationElectionEligible(),
                        zkhaReplicationReady());
}
