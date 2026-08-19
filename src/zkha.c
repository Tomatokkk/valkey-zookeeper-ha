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
        if (!validIdentity(server.zk_cluster_group) || strlen(server.zk_cluster_group) >= 128 ||
            pathlen + strlen(server.zk_cluster_group) + strlen("/groups/") >= 512) {
            serverLog(LL_WARNING,
                      "ZooKeeperHA configuration error: cluster mode requires a safe non-empty zk-cluster-group");
            return C_ERR;
        }
        if (server.zk_replication_mode != ZKHA_REPLICATION_EXTERNAL_PRIMARY) {
            serverLog(LL_WARNING,
                      "ZooKeeperHA configuration error: cluster mode requires zk-replication-mode external-primary");
            return C_ERR;
        }
    } else if (server.zk_cluster_group && server.zk_cluster_group[0]) {
        serverLog(LL_WARNING, "ZooKeeperHA configuration error: zk-cluster-group requires cluster-enabled yes");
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

static const char *zkhaUnsupportedCommandReason(client *c) {
    uint64_t categories = c->cmd->acl_categories;
    const char *name = c->cmd->fullname;
    if (c->cmd->flags & CMD_BLOCKING) return "blocking command";
    if (c->cmd->flags & CMD_PUBSUB) return "Pub/Sub command";
    if (c->cmd->flags & CMD_MODULE) return "module command";
    if (categories & ACL_CATEGORY_TRANSACTION) return "transaction command";
    if (categories & ACL_CATEGORY_SCRIPTING) return "scripting command";
    if (!strcasecmp(name, "flushdb") || !strcasecmp(name, "flushall"))
        return "destructive server command";
    if (!strcasecmp(name, "copy")) {
        for (int i = 3; i < c->argc; i++) {
            if (!strcasecmp(c->argv[i]->ptr, "db")) return "cross-database or remote-data command";
        }
    }
    if (!strcasecmp(name, "move") || !strcasecmp(name, "swapdb") || !strcasecmp(name, "migrate"))
        return "cross-database or remote-data command";

    /* Authentication and harmless stateless protocol commands remain
     * available on every node. HELLO/RESET and other connection-state
     * commands would require a client-affine upstream protocol session. */
    if (!strcasecmp(name, "auth") || !strcasecmp(name, "ping") || !strcasecmp(name, "echo") ||
        !strcasecmp(name, "quit"))
        return NULL;
    if ((categories & ACL_CATEGORY_CONNECTION) &&
        (strstr(name, "client|") == name || !strcasecmp(name, "readonly") ||
         !strcasecmp(name, "readwrite") || !strcasecmp(name, "asking") || !strcasecmp(name, "hello") ||
         !strcasecmp(name, "reset")))
        return "connection-state command";
    if (!strcasecmp(name, "monitor")) return "streaming command";
    return NULL;
}

int zkhaCommandForwardable(client *c) {
    if (zkhaUnsupportedCommandReason(c)) return 0;
    if (c->cmd->flags & CMD_ADMIN) return 0;
    return c->cmd->flags & (CMD_WRITE | CMD_READONLY | CMD_MAY_REPLICATE);
}

int zkhaHandleCommand(client *c, int is_write_command, int is_read_command) {
    if (!server.zk_ha_enabled) return 0;
    if (server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY &&
        (!strcasecmp(c->cmd->fullname, "replicaof") || !strcasecmp(c->cmd->fullname, "slaveof"))) {
        zkhaCloseWriteGate("external HA requested local replication role change");
        zkhaReplicationPrepareRoleChange();
        return 0;
    }

    /* Do not let any local reply overtake an earlier asynchronous forwarded
     * reply on the same RESP connection. Once forwarding drains, re-run this
     * command through the classifier. */
    if (zkhaForwarderHasPending(c->id)) {
        c->zkha_waiting_forward = 1;
        blockPostponeClient(c);
        return 1;
    }

    /* SELECT changes only the frontend client's database. Forwarded data
     * requests snapshot c->db->id and use a DB-dedicated upstream pool. */
    if (!strcasecmp(c->cmd->fullname, "select")) return 0;

    /* ASKING and MIGRATE are required by native Cluster slot migration. They
     * are never sent through the shared forwarding pool, and only the current
     * winning cluster group may execute them locally. */
    if (server.cluster_enabled &&
        (!strcasecmp(c->cmd->fullname, "asking") || !strcasecmp(c->cmd->fullname, "migrate"))) {
        if (!zkhaAuthorityValid() || zkhaCurrentRole() != ZK_ROLE_LEADER) {
            addReplyError(c, "-NOT_LEADER cluster maintenance command is allowed only in the leader group");
            return 1;
        }
        return 0;
    }

    const char *unsupported_reason = zkhaUnsupportedCommandReason(c);
    if (unsupported_reason) {
        addReplyErrorFormat(c, "-ZKHA_UNSUPPORTED %s is unsupported while ZooKeeper HA is enabled",
                            unsupported_reason);
        return 1;
    }

    int forwardable = zkhaCommandForwardable(c);
    if (!forwardable) {
        /* Authentication/protocol commands and node-local administration are
         * deliberately never sent through the business-command proxy. */
        return 0;
    }

    if (!zkhaAuthorityValid()) {
        addReplyError(c, "-NOT_LEADER no valid leader");
        return 1;
    }

    zkhaRole role = zkhaCurrentRole();

    if (role == ZK_ROLE_LEADER) {
        if (!strcasecmp(c->cmd->fullname, "multi")) c->zkha_role_generation = zkhaRoleGeneration();
        if (is_write_command && !zkhaCanAcceptWrite()) {
            /* A cluster-group owner may become a native replica after a
             * shard failover while remaining a valid group seed. Let normal
             * Cluster routing return MOVED to the new slot primary; the final
             * local-write check still fences any command that does not move. */
            if (server.cluster_enabled && !zkhaReplicationWriteEligible()) return 0;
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
        if (is_write_command && !server.zk_forward_writes) {
            addReplyError(c, "-NOT_LEADER write forwarding disabled");
            return 1;
        }
        zkhaForwarderEnqueue(c);
        return 1;
    }

    UNUSED(is_write_command);
    UNUSED(is_read_command);
    addReplyError(c, "-NOT_LEADER no valid leader");
    return 1;
}

int zkhaVerifyLocalWrite(client *c, int is_write_command) {
    if (!server.zk_ha_enabled || !is_write_command) return 0;
    if (server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY &&
        (!strcasecmp(c->cmd->fullname, "replicaof") || !strcasecmp(c->cmd->fullname, "slaveof")))
        return 0;
    if (server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY &&
        !zkhaReplicationWriteEligible()) {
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
                        "zk_cluster_group:%s\r\n"
                        "zk_role:%s\r\n"
                        "zk_session_generation:%llu\r\n"
                        "zk_role_generation:%llu\r\n"
                        "zk_authority_valid:%d\r\n"
                        "zk_write_gate:%d\r\n"
                        "zk_leader_node_id:%s\r\n"
                        "zk_leader_group_id:%s\r\n"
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
                        "zk_write_eligible:%d\r\n"
                        "zk_replication_ready:%d\r\n",
                        server.zk_ha_enabled, state_name, zkhaSessionId(),
                        server.zk_election_path ? server.zk_election_path : "", zkhaElectionNode(),
                        server.zk_cluster_group ? server.zk_cluster_group : "",
                        zkhaRoleName(zkhaCurrentRole()), (unsigned long long)zkhaSessionGeneration(),
                        (unsigned long long)zkhaRoleGeneration(), zkhaAuthorityValid(), zkhaCanAcceptWrite(),
                        zkhaLeaderNodeId(), zkhaLeaderGroupId(), host, port,
                        zkhaForwarderConnectionCount(), zkhaForwarderPendingCount(), zkhaForwarderQueuedCount(),
                        zkhaForwarderBatchTotal(), zkhaForwarderBeforeSleepFlushTotal(),
                        zkhaForwarderTimeoutTotal(), zkhaLeaderChangeTotal(),
                        server.zk_replication_mode == ZKHA_REPLICATION_VALKEY_REPLICA
                            ? "valkey-replica"
                            : server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY ? "external-primary"
                                                                                              : "disabled",
                        zkhaReplicationElectionEligible(),
                        zkhaReplicationWriteEligible(),
                        zkhaReplicationReady());
}
