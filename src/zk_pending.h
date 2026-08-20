#ifndef VALKEY_ZK_PENDING_H
#define VALKEY_ZK_PENDING_H

#include "server.h"

typedef enum zkhaPendingState {
    ZKHA_PENDING_BATCHED = 0,
    ZKHA_PENDING_SENT,
    ZKHA_PENDING_CANCELLED
} zkhaPendingState;

typedef struct zkhaPendingRequest {
    uint64_t client_id;
    mstime_t created_at;
    mstime_t sent_at;
    mstime_t deadline;
    uint64_t role_generation;
    uint64_t endpoint_generation;
    int db_id;
    int connection_index;
    zkhaPendingState state;
    sds request;
} zkhaPendingRequest;

zkhaPendingRequest *zkhaPendingCreate(client *c,
                                      uint64_t role_generation,
                                      uint64_t endpoint_generation,
                                      int connection_index,
                                      mstime_t timeout_ms);
void zkhaPendingFree(zkhaPendingRequest *request);
sds zkhaSerializeRequest(client *c);
long long zkhaRespFrameLength(const char *buf, size_t len);

#endif
