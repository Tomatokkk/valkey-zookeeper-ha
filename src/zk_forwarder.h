#ifndef VALKEY_ZK_FORWARDER_H
#define VALKEY_ZK_FORWARDER_H

#include "server.h"

void zkhaForwarderInit(void);
void zkhaForwarderShutdown(void);
void zkhaForwarderOnLeaderChange(void);
int zkhaForwarderEnqueue(client *c);
int zkhaForwarderHasPending(uint64_t client_id);
void zkhaForwarderCancelClient(uint64_t client_id);
int zkhaForwarderCommandSupported(client *c);
long long zkhaForwarderPendingCount(void);
long long zkhaForwarderConnectionCount(void);
long long zkhaForwarderTimeoutTotal(void);

#endif
