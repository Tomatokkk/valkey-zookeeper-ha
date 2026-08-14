#include "server.h"
#include "zk_leader_state.h"
#include "zk_forwarder.h"
#include "zk_replication.h"

#include <stdatomic.h>
#include <string.h>

typedef struct zkhaLeaderState {
    _Atomic int role;
    _Atomic int write_gate;
    _Atomic int authority_valid;
    _Atomic uint64_t session_generation;
    _Atomic uint64_t role_generation;
    _Atomic uint64_t endpoint_generation;
    unsigned long long session_id;
    char election_node[512];
    char leader_node_id[128];
    char leader_group_id[128];
    char leader_host[256];
    int leader_port;
    long long leader_change_total;
} zkhaLeaderState;

static zkhaLeaderState state;

const char *zkhaRoleName(zkhaRole role) {
    switch (role) {
    case ZK_ROLE_DISABLED: return "disabled";
    case ZK_ROLE_CONNECTING: return "connecting";
    case ZK_ROLE_CANDIDATE: return "candidate";
    case ZK_ROLE_FOLLOWER: return "follower";
    case ZK_ROLE_LEADER: return "leader";
    case ZK_ROLE_STOPPING: return "stopping";
    }
    return "unknown";
}

void zkhaLeaderStateInit(void) {
    memset(&state, 0, sizeof(state));
    atomic_store_explicit(&state.role, server.zk_ha_enabled ? ZK_ROLE_CONNECTING : ZK_ROLE_DISABLED,
                          memory_order_release);
}

void zkhaLeaderStateReset(void) {
    zkhaCloseWriteGate("state reset");
    atomic_store_explicit(&state.role, ZK_ROLE_DISABLED, memory_order_release);
}

void zkhaCloseWriteGate(const char *reason) {
    int old = atomic_exchange_explicit(&state.write_gate, 0, memory_order_acq_rel);
    if (old) {
        serverLog(LL_NOTICE,
                  "ZooKeeperHA write gate closed: node_id=%s role=%s session_generation=%llu role_generation=%llu reason=%s",
                  server.zk_node_id ? server.zk_node_id : "", zkhaRoleName(zkhaCurrentRole()),
                  (unsigned long long)zkhaSessionGeneration(), (unsigned long long)zkhaRoleGeneration(),
                  reason ? reason : "unspecified");
    }
}

void zkhaFenceWritesFromAnyThread(void) {
    atomic_store_explicit(&state.write_gate, 0, memory_order_release);
}

void zkhaSuspendAuthorityFromAnyThread(void) {
    atomic_store_explicit(&state.authority_valid, 0, memory_order_release);
    atomic_store_explicit(&state.write_gate, 0, memory_order_release);
}

void zkhaInvalidateSessionFromAnyThread(void) {
    zkhaSuspendAuthorityFromAnyThread();
    atomic_fetch_add_explicit(&state.session_generation, 1, memory_order_acq_rel);
}

void zkhaOpenWriteGate(const char *reason) {
    if (zkhaCurrentRole() != ZK_ROLE_LEADER || !zkhaAuthorityValid()) return;
    int old = atomic_exchange_explicit(&state.write_gate, 1, memory_order_acq_rel);
    if (!old) {
        serverLog(LL_NOTICE,
                  "ZooKeeperHA write gate opened: node_id=%s role=leader session_generation=%llu role_generation=%llu reason=%s",
                  server.zk_node_id ? server.zk_node_id : "", (unsigned long long)zkhaSessionGeneration(),
                  (unsigned long long)zkhaRoleGeneration(), reason ? reason : "unspecified");
    }
}

void zkhaSetConnecting(uint64_t session_generation, unsigned long long session_id) {
    if (session_generation < zkhaSessionGeneration()) return;
    atomic_store_explicit(&state.authority_valid, 0, memory_order_release);
    zkhaCloseWriteGate("ZooKeeper connection not authoritative");
    zkhaRole oldrole = zkhaCurrentRole();
    atomic_store_explicit(&state.session_generation, session_generation, memory_order_release);
    state.session_id = session_id;
    if (oldrole != ZK_ROLE_STOPPING) {
        int had_endpoint = state.leader_port > 0 || state.leader_host[0] != '\0';
        state.election_node[0] = '\0';
        state.leader_node_id[0] = '\0';
        state.leader_group_id[0] = '\0';
        state.leader_host[0] = '\0';
        state.leader_port = 0;
        atomic_store_explicit(&state.role, ZK_ROLE_CONNECTING, memory_order_release);
        if (oldrole != ZK_ROLE_CONNECTING) {
            atomic_fetch_add_explicit(&state.role_generation, 1, memory_order_acq_rel);
            if (had_endpoint) {
                atomic_fetch_add_explicit(&state.endpoint_generation, 1, memory_order_acq_rel);
                state.leader_change_total++;
            }
            serverLog(LL_NOTICE,
                      "ZooKeeperHA authority lost: node_id=%s previous_role=%s session_generation=%llu role_generation=%llu",
                      server.zk_node_id, zkhaRoleName(oldrole), (unsigned long long)session_generation,
                      (unsigned long long)zkhaRoleGeneration());
            zkhaForwarderOnLeaderChange();
            zkhaReplicationApplyRole(ZK_ROLE_CONNECTING, NULL, 0);
        }
    }
}

static int endpointChanged(const char *group_id, const char *host, int port) {
    return state.leader_port != port || strcmp(state.leader_group_id, group_id ? group_id : "") != 0 ||
           strcmp(state.leader_host, host ? host : "") != 0;
}

void zkhaSetRole(zkhaRole role,
                 uint64_t session_generation,
                 const char *election_node,
                 const char *leader_node_id,
                 const char *leader_group_id,
                 const char *leader_host,
                 int leader_port) {
    if (zkhaCurrentRole() == ZK_ROLE_STOPPING) return;
    if (session_generation != zkhaSessionGeneration()) return;
    if (role == ZK_ROLE_LEADER && !server.cluster_enabled &&
        server.zk_replication_mode == ZKHA_REPLICATION_EXTERNAL_PRIMARY &&
        !zkhaReplicationWriteEligible()) {
        zkhaCloseWriteGate("stale ZooKeeper leader event for non-primary node");
        return;
    }

    zkhaRole oldrole = zkhaCurrentRole();
    int authority_changed = !zkhaAuthorityValid();
    int endpoint_changed = endpointChanged(leader_group_id, leader_host, leader_port);
    if (oldrole != role || endpoint_changed || authority_changed) {
        zkhaCloseWriteGate("role or leader endpoint changed");
        atomic_fetch_add_explicit(&state.role_generation, 1, memory_order_acq_rel);
        if (endpoint_changed) {
            atomic_fetch_add_explicit(&state.endpoint_generation, 1, memory_order_acq_rel);
            state.leader_change_total++;
        }
    }

    snprintf(state.election_node, sizeof(state.election_node), "%s", election_node ? election_node : "");
    snprintf(state.leader_node_id, sizeof(state.leader_node_id), "%s", leader_node_id ? leader_node_id : "");
    snprintf(state.leader_group_id, sizeof(state.leader_group_id), "%s", leader_group_id ? leader_group_id : "");
    snprintf(state.leader_host, sizeof(state.leader_host), "%s", leader_host ? leader_host : "");
    state.leader_port = leader_port;
    atomic_store_explicit(&state.role, role, memory_order_release);
    atomic_store_explicit(&state.authority_valid, 1, memory_order_release);

    if (oldrole != role || endpoint_changed || authority_changed) {
        serverLog(LL_NOTICE,
                  "ZooKeeperHA role update: node_id=%s role=%s session_generation=%llu role_generation=%llu election_node=%s leader_group=%s leader=%s:%d",
                  server.zk_node_id, zkhaRoleName(role), (unsigned long long)session_generation,
                  (unsigned long long)zkhaRoleGeneration(), state.election_node, state.leader_group_id,
                  state.leader_host, state.leader_port);
        zkhaForwarderOnLeaderChange();
        zkhaReplicationApplyRole(role, state.leader_host, state.leader_port);
    }
}

void zkhaSetStopping(void) {
    zkhaCloseWriteGate("server stopping");
    atomic_store_explicit(&state.role, ZK_ROLE_STOPPING, memory_order_release);
    atomic_fetch_add_explicit(&state.role_generation, 1, memory_order_acq_rel);
}

int zkhaCanAcceptWrite(void) {
    return zkhaAuthorityValid() && atomic_load_explicit(&state.write_gate, memory_order_acquire) && zkhaIsLeader();
}

int zkhaAuthorityValid(void) {
    return atomic_load_explicit(&state.authority_valid, memory_order_acquire);
}

int zkhaIsLeader(void) {
    return atomic_load_explicit(&state.role, memory_order_acquire) == ZK_ROLE_LEADER;
}

zkhaRole zkhaCurrentRole(void) {
    return atomic_load_explicit(&state.role, memory_order_acquire);
}

uint64_t zkhaRoleGeneration(void) {
    return atomic_load_explicit(&state.role_generation, memory_order_acquire);
}

uint64_t zkhaSessionGeneration(void) {
    return atomic_load_explicit(&state.session_generation, memory_order_acquire);
}

uint64_t zkhaEndpointGeneration(void) {
    return atomic_load_explicit(&state.endpoint_generation, memory_order_acquire);
}

int zkhaGetLeaderEndpoint(char *host, int hostlen, int *port, uint64_t *generation) {
    if (state.leader_port <= 0 || state.leader_host[0] == '\0') return C_ERR;
    snprintf(host, hostlen, "%s", state.leader_host);
    if (port) *port = state.leader_port;
    if (generation) *generation = zkhaEndpointGeneration();
    return C_OK;
}

unsigned long long zkhaSessionId(void) {
    return state.session_id;
}

const char *zkhaElectionNode(void) {
    return state.election_node;
}

const char *zkhaLeaderNodeId(void) {
    return state.leader_node_id;
}

const char *zkhaLeaderGroupId(void) {
    return state.leader_group_id;
}

long long zkhaLeaderChangeTotal(void) {
    return state.leader_change_total;
}
