#ifndef VALKEY_ZK_REPLICATION_H
#define VALKEY_ZK_REPLICATION_H

#include "zk_leader_state.h"

void zkhaReplicationInit(void);
int zkhaReplicationElectionEligible(void);
int zkhaReplicationWriteEligible(void);
void zkhaReplicationPrepareRoleChange(void);
void zkhaReplicationApplyRole(zkhaRole role, const char *leader_host, int leader_port);
void zkhaReplicationCron(void);
int zkhaReplicationReady(void);

#endif
