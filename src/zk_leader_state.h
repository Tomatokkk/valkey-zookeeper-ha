#ifndef VALKEY_ZK_LEADER_STATE_H
#define VALKEY_ZK_LEADER_STATE_H

#include <stdint.h>

typedef enum zkhaRole {
    ZK_ROLE_DISABLED = 0,
    ZK_ROLE_CONNECTING,
    ZK_ROLE_CANDIDATE,
    ZK_ROLE_FOLLOWER,
    ZK_ROLE_LEADER,
    ZK_ROLE_STOPPING
} zkhaRole;

void zkhaLeaderStateInit(void);
void zkhaLeaderStateReset(void);
void zkhaCloseWriteGate(const char *reason);
void zkhaFenceWritesFromAnyThread(void);
void zkhaSuspendAuthorityFromAnyThread(void);
void zkhaInvalidateSessionFromAnyThread(void);
void zkhaOpenWriteGate(const char *reason);
void zkhaSetConnecting(uint64_t session_generation, unsigned long long session_id);
void zkhaSetRole(zkhaRole role,
                 uint64_t session_generation,
                 const char *election_node,
                 const char *leader_node_id,
                 const char *leader_group_id,
                 const char *leader_host,
                 int leader_port);
void zkhaSetStopping(void);

int zkhaCanAcceptWrite(void);
int zkhaAuthorityValid(void);
int zkhaIsLeader(void);
zkhaRole zkhaCurrentRole(void);
uint64_t zkhaRoleGeneration(void);
uint64_t zkhaSessionGeneration(void);
uint64_t zkhaEndpointGeneration(void);
int zkhaGetLeaderEndpoint(char *host, int hostlen, int *port, uint64_t *generation);
const char *zkhaRoleName(zkhaRole role);

unsigned long long zkhaSessionId(void);
const char *zkhaElectionNode(void);
const char *zkhaLeaderNodeId(void);
const char *zkhaLeaderGroupId(void);
long long zkhaLeaderChangeTotal(void);

#endif
