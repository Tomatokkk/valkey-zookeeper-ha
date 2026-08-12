#include "server.h"
#include "connection.h"
#include "zk_forwarder.h"
#include "zk_leader_state.h"
#include "zk_pending.h"

#include <string.h>

typedef enum zkhaForwardConnState {
    ZKHA_FCONN_DISCONNECTED = 0,
    ZKHA_FCONN_CONNECTING,
    ZKHA_FCONN_CONNECTED
} zkhaForwardConnState;

typedef struct zkhaForwardConn {
    int index;
    connection *conn;
    zkhaForwardConnState state;
    mstime_t connect_started;
    mstime_t reconnect_at;
    sds outbuf;
    size_t outpos;
    sds inbuf;
    list *queue;
    size_t queued_requests;
    size_t queued_bytes;
    list *pending;
} zkhaForwardConn;

typedef struct zkhaForwarderState {
    int initialized;
    int stopping;
    char host[256];
    int port;
    uint64_t endpoint_generation;
    zkhaForwardConn *pool;
    int pool_size;
    size_t queued_requests;
    size_t queued_bytes;
    long long pending_count;
    long long connection_count;
    long long timeout_total;
    long long batch_total;
    long long before_sleep_flush_total;
} zkhaForwarderState;

static zkhaForwarderState forwarder;

static void zkhaForwardWriteHandler(connection *conn);
static void zkhaForwardReadHandler(connection *conn);

static void resumeClientIfForwardingDrained(uint64_t client_id) {
    client *c = lookupClientByID(client_id);
    if (!c || !c->zkha_waiting_forward || zkhaForwarderHasPending(client_id)) return;
    c->zkha_waiting_forward = 0;
    if (c->flag.blocked && c->bstate->btype == BLOCKED_POSTPONE) unblockClient(c, 1);
}

static void replyPendingError(zkhaPendingRequest *request, const char *error) {
    if (request->state == ZKHA_PENDING_CANCELLED) return;
    client *c = lookupClientByID(request->client_id);
    if (c) addReplyError(c, error);
}

static void clearQueued(zkhaForwardConn *fc, const char *error, int timeout) {
    unsigned long cleared = 0;
    while (listLength(fc->queue)) {
        listNode *ln = listFirst(fc->queue);
        zkhaPendingRequest *request = listNodeValue(ln);
        replyPendingError(request, error);
        size_t request_bytes = sdslen(request->request);
        fc->queued_bytes -= request_bytes;
        fc->queued_requests--;
        forwarder.queued_bytes -= request_bytes;
        forwarder.queued_requests--;
        listDelNode(fc->queue, ln);
        uint64_t client_id = request->client_id;
        zkhaPendingFree(request);
        forwarder.pending_count--;
        resumeClientIfForwardingDrained(client_id);
        cleared++;
    }
    if (timeout && cleared) forwarder.timeout_total += cleared;
    if (cleared) {
        serverLog(LL_NOTICE,
                  "ZooKeeperHA queued cleanup: node_id=%s role=%s connection=%d count=%lu reason=%s",
                  server.zk_node_id, zkhaRoleName(zkhaCurrentRole()), fc->index, cleared, error);
    }
}

static void clearPending(zkhaForwardConn *fc, const char *error, int timeout) {
    unsigned long cleared = 0;
    while (listLength(fc->pending)) {
        listNode *ln = listFirst(fc->pending);
        zkhaPendingRequest *request = listNodeValue(ln);
        replyPendingError(request, error);
        listDelNode(fc->pending, ln);
        uint64_t client_id = request->client_id;
        zkhaPendingFree(request);
        forwarder.pending_count--;
        resumeClientIfForwardingDrained(client_id);
        cleared++;
    }
    if (timeout && cleared) forwarder.timeout_total += cleared;
    sdsclear(fc->outbuf);
    fc->outpos = 0;
    sdsclear(fc->inbuf);
    if (cleared) {
        serverLog(LL_NOTICE,
                  "ZooKeeperHA pending cleanup: node_id=%s role=%s connection=%d count=%lu reason=%s",
                  server.zk_node_id, zkhaRoleName(zkhaCurrentRole()), fc->index, cleared, error);
    }
}

static void closeForwardConnection(zkhaForwardConn *fc, const char *error, int timeout) {
    if (fc->conn) {
        connection *conn = fc->conn;
        fc->conn = NULL;
        connSetPrivateData(conn, NULL);
        connClose(conn);
    }
    if (fc->state == ZKHA_FCONN_CONNECTED && forwarder.connection_count > 0) forwarder.connection_count--;
    fc->state = ZKHA_FCONN_DISCONNECTED;
    fc->reconnect_at = mstime() + server.zk_forward_reconnect_delay_ms;
    clearPending(fc, error, timeout);
}

static void connectHandler(connection *conn) {
    zkhaForwardConn *fc = connGetPrivateData(conn);
    if (!fc || fc->conn != conn || forwarder.stopping) return;
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        serverLog(LL_WARNING, "ZooKeeperHA forward connection failed: node_id=%s leader=%s:%d error=%s",
                  server.zk_node_id, forwarder.host, forwarder.port, connGetLastError(conn));
        closeForwardConnection(fc, "-NOT_LEADER no valid leader", 0);
        return;
    }
    fc->state = ZKHA_FCONN_CONNECTED;
    forwarder.connection_count++;
    connSetReadHandler(conn, zkhaForwardReadHandler);
    serverLog(LL_NOTICE, "ZooKeeperHA forward connection established: node_id=%s leader=%s:%d connection=%d",
              server.zk_node_id, forwarder.host, forwarder.port, fc->index);
    if (sdslen(fc->outbuf) > fc->outpos) connSetWriteHandler(conn, zkhaForwardWriteHandler);
}

static void startForwardConnection(zkhaForwardConn *fc) {
    if (forwarder.stopping || fc->conn || zkhaCurrentRole() != ZK_ROLE_FOLLOWER || !forwarder.host[0] ||
        forwarder.port <= 0)
        return;
    fc->conn = connCreate(connectionTypeTcp());
    connSetPrivateData(fc->conn, fc);
    fc->state = ZKHA_FCONN_CONNECTING;
    fc->connect_started = mstime();
    if (connConnect(fc->conn, forwarder.host, forwarder.port, server.bind_source_addr, connectHandler) == C_ERR) {
        serverLog(LL_WARNING, "ZooKeeperHA unable to start forward connection: node_id=%s leader=%s:%d error=%s",
                  server.zk_node_id, forwarder.host, forwarder.port, connGetLastError(fc->conn));
        closeForwardConnection(fc, "-NOT_LEADER no valid leader", 0);
    }
}

static void markBatchedSent(zkhaForwardConn *fc) {
    mstime_t now = mstime();
    listIter li;
    listNode *ln;
    listRewind(fc->pending, &li);
    while ((ln = listNext(&li)) != NULL) {
        zkhaPendingRequest *request = listNodeValue(ln);
        if (request->state == ZKHA_PENDING_BATCHED) {
            request->state = ZKHA_PENDING_SENT;
            request->sent_at = now;
        }
    }
}

static void zkhaForwardWriteHandler(connection *conn) {
    zkhaForwardConn *fc = connGetPrivateData(conn);
    if (!fc || fc->conn != conn) return;
    if (!zkhaAuthorityValid() || zkhaCurrentRole() != ZK_ROLE_FOLLOWER) {
        closeForwardConnection(fc, "-NOT_LEADER ZooKeeper authority unavailable", 0);
        return;
    }
    markBatchedSent(fc);
    while (fc->outpos < sdslen(fc->outbuf)) {
        int nwritten = connWrite(conn, fc->outbuf + fc->outpos, sdslen(fc->outbuf) - fc->outpos);
        if (nwritten <= 0) {
            if (connGetState(conn) == CONN_STATE_CONNECTED) return;
            serverLog(LL_WARNING, "ZooKeeperHA forward connection write failed: node_id=%s connection=%d error=%s",
                      server.zk_node_id, fc->index, connGetLastError(conn));
            closeForwardConnection(fc, "-NOT_LEADER no valid leader", 0);
            return;
        }
        fc->outpos += (size_t)nwritten;
    }
    sdsclear(fc->outbuf);
    fc->outpos = 0;
    connSetWriteHandler(conn, NULL);
}

static void consumeReplies(zkhaForwardConn *fc) {
    while (sdslen(fc->inbuf)) {
        long long frame_len = zkhaRespFrameLength(fc->inbuf, sdslen(fc->inbuf));
        if (frame_len == 0) return;
        if (frame_len < 0 || !listLength(fc->pending)) {
            closeForwardConnection(fc, "-NOT_LEADER invalid leader response", 0);
            return;
        }

        listNode *ln = listFirst(fc->pending);
        zkhaPendingRequest *request = listNodeValue(ln);
        if (request->state != ZKHA_PENDING_CANCELLED) {
            client *c = lookupClientByID(request->client_id);
            if (c) {
                if (request->role_generation != zkhaRoleGeneration() ||
                    request->endpoint_generation != zkhaEndpointGeneration() ||
                    zkhaCurrentRole() != ZK_ROLE_FOLLOWER || !zkhaAuthorityValid()) {
                    addReplyError(c, "-NOT_LEADER leader changed");
                } else {
                    addReplyProto(c, fc->inbuf, (size_t)frame_len);
                }
            }
        }
        listDelNode(fc->pending, ln);
        uint64_t client_id = request->client_id;
        zkhaPendingFree(request);
        forwarder.pending_count--;
        sdsrange(fc->inbuf, frame_len, -1);
        resumeClientIfForwardingDrained(client_id);
    }
}

static void dispatchQueuedBatch(zkhaForwardConn *fc, int before_sleep) {
    if (!listLength(fc->queue) || !zkhaAuthorityValid() || zkhaCurrentRole() != ZK_ROLE_FOLLOWER) return;

    size_t requests = 0;
    size_t bytes = 0;
    size_t max_bytes = (size_t)server.zk_forward_batch_max_bytes;
    while (listLength(fc->queue) && requests < (size_t)server.zk_forward_batch_max_requests) {
        listNode *ln = listFirst(fc->queue);
        zkhaPendingRequest *request = listNodeValue(ln);
        size_t request_bytes = sdslen(request->request);
        if (requests && (bytes >= max_bytes || request_bytes > max_bytes - bytes)) break;

        listDelNode(fc->queue, ln);
        fc->queued_requests--;
        fc->queued_bytes -= request_bytes;
        forwarder.queued_requests--;
        forwarder.queued_bytes -= request_bytes;
        request->connection_index = fc->index;
        listAddNodeTail(fc->pending, request);
        fc->outbuf = sdscatlen(fc->outbuf, request->request, request_bytes);
        requests++;
        bytes += request_bytes;
    }

    forwarder.batch_total++;
    if (before_sleep) forwarder.before_sleep_flush_total++;
    if (fc->state == ZKHA_FCONN_DISCONNECTED) startForwardConnection(fc);
    if (fc->state == ZKHA_FCONN_CONNECTED) connSetWriteHandler(fc->conn, zkhaForwardWriteHandler);
}

static void dispatchReadyBatchesForConnection(zkhaForwardConn *fc, int before_sleep) {
    while (listLength(fc->queue)) {
        if (!before_sleep &&
            fc->queued_requests < (size_t)server.zk_forward_batch_max_requests &&
            fc->queued_bytes < (size_t)server.zk_forward_batch_max_bytes)
            break;
        dispatchQueuedBatch(fc, before_sleep);
    }
}

static void dispatchReadyBatches(int before_sleep) {
    for (int i = 0; i < forwarder.pool_size; i++)
        dispatchReadyBatchesForConnection(&forwarder.pool[i], before_sleep);
}

static void zkhaForwardReadHandler(connection *conn) {
    zkhaForwardConn *fc = connGetPrivateData(conn);
    if (!fc || fc->conn != conn) return;
    char buf[PROTO_IOBUF_LEN];
    while (1) {
        int nread = connRead(conn, buf, sizeof(buf));
        if (nread > 0) {
            fc->inbuf = sdscatlen(fc->inbuf, buf, nread);
            consumeReplies(fc);
            if (!fc->conn) return;
            continue;
        }
        if (nread == 0 || connGetState(conn) != CONN_STATE_CONNECTED) {
            serverLog(LL_WARNING, "ZooKeeperHA forward connection disconnected: node_id=%s connection=%d error=%s",
                      server.zk_node_id, fc->index, connGetLastError(conn));
            closeForwardConnection(fc, "-NOT_LEADER no valid leader", 0);
        }
        return;
    }
}

static long long forwarderTimeProc(struct aeEventLoop *eventLoop, long long id, void *clientData) {
    UNUSED(eventLoop);
    UNUSED(id);
    UNUSED(clientData);
    if (forwarder.stopping) return AE_NOMORE;
    mstime_t now = mstime();
    for (int i = 0; i < forwarder.pool_size; i++) {
        zkhaForwardConn *fc = &forwarder.pool[i];
        if (fc->state == ZKHA_FCONN_CONNECTING && now - fc->connect_started >= server.zk_forward_connect_timeout_ms) {
            closeForwardConnection(fc, "-NOT_LEADER no valid leader", 0);
            continue;
        }
        if (fc->state == ZKHA_FCONN_DISCONNECTED && now >= fc->reconnect_at) startForwardConnection(fc);
        if (listLength(fc->pending)) {
            zkhaPendingRequest *first = listNodeValue(listFirst(fc->pending));
            if (now >= first->deadline) {
                serverLog(LL_WARNING, "ZooKeeperHA pending timeout: node_id=%s connection=%d client_id=%llu",
                          server.zk_node_id, fc->index, (unsigned long long)first->client_id);
                closeForwardConnection(fc, "-NOT_LEADER request timeout", 1);
            }
        }
    }
    for (int i = 0; i < forwarder.pool_size; i++) {
        zkhaForwardConn *fc = &forwarder.pool[i];
        while (listLength(fc->queue)) {
            listNode *ln = listFirst(fc->queue);
            zkhaPendingRequest *request = listNodeValue(ln);
            if (now < request->deadline) break;
            serverLog(LL_WARNING, "ZooKeeperHA queued timeout: node_id=%s connection=%d client_id=%llu",
                      server.zk_node_id, fc->index, (unsigned long long)request->client_id);
            replyPendingError(request, "-NOT_LEADER request timeout");
            size_t request_bytes = sdslen(request->request);
            fc->queued_bytes -= request_bytes;
            fc->queued_requests--;
            forwarder.queued_bytes -= request_bytes;
            forwarder.queued_requests--;
            listDelNode(fc->queue, ln);
            uint64_t client_id = request->client_id;
            zkhaPendingFree(request);
            forwarder.pending_count--;
            forwarder.timeout_total++;
            resumeClientIfForwardingDrained(client_id);
        }
    }
    return 1;
}

void zkhaForwarderInit(void) {
    memset(&forwarder, 0, sizeof(forwarder));
    if (!server.zk_ha_enabled) return;
    forwarder.pool_size = server.zk_forward_pool_size;
    forwarder.pool = zcalloc(sizeof(*forwarder.pool) * forwarder.pool_size);
    for (int i = 0; i < forwarder.pool_size; i++) {
        zkhaForwardConn *fc = &forwarder.pool[i];
        fc->index = i;
        fc->outbuf = sdsempty();
        fc->inbuf = sdsempty();
        fc->queue = listCreate();
        fc->pending = listCreate();
    }
    forwarder.initialized = 1;
    if (aeCreateTimeEvent(server.el, 1, forwarderTimeProc, NULL, NULL) == AE_ERR)
        serverPanic("Unable to create ZooKeeperHA forwarder timer");
}

void zkhaForwarderOnLeaderChange(void) {
    if (!forwarder.initialized) return;
    char host[256] = "";
    int port = 0;
    uint64_t generation = 0;
    int have_endpoint = zkhaGetLeaderEndpoint(host, sizeof(host), &port, &generation) == C_OK;
    int changed = !have_endpoint || strcmp(host, forwarder.host) || port != forwarder.port ||
                  generation != forwarder.endpoint_generation || zkhaCurrentRole() != ZK_ROLE_FOLLOWER;
    if (!changed) return;
    for (int i = 0; i < forwarder.pool_size; i++) {
        closeForwardConnection(&forwarder.pool[i], "-NOT_LEADER leader changed", 0);
        clearQueued(&forwarder.pool[i], "-NOT_LEADER leader changed", 0);
    }
    snprintf(forwarder.host, sizeof(forwarder.host), "%s", have_endpoint ? host : "");
    forwarder.port = have_endpoint ? port : 0;
    forwarder.endpoint_generation = generation;
    if (zkhaCurrentRole() == ZK_ROLE_FOLLOWER && have_endpoint) {
        for (int i = 0; i < forwarder.pool_size; i++) forwarder.pool[i].reconnect_at = 0;
    }
}

int zkhaForwarderCommandSupported(client *c) {
    if (strcasecmp(c->cmd->fullname, "set") && strcasecmp(c->cmd->fullname, "incr")) return 0;
    if (c->flag.multi) return 0;
    if (c->db->id != 0) return 0;
    return 1;
}

int zkhaForwarderEnqueue(client *c) {
    if (!forwarder.initialized || !zkhaAuthorityValid() || zkhaCurrentRole() != ZK_ROLE_FOLLOWER ||
        !forwarder.host[0]) {
        addReplyError(c, "-NOT_LEADER no valid leader");
        return C_ERR;
    }
    if (!zkhaForwarderCommandSupported(c)) {
        addReplyError(c, "-NOT_LEADER command is stateful or unsupported on follower");
        return C_ERR;
    }
    int connection_index = (int)(c->id % (uint64_t)forwarder.pool_size);
    zkhaForwardConn *fc = &forwarder.pool[connection_index];
    zkhaPendingRequest *request = zkhaPendingCreate(c, zkhaRoleGeneration(), zkhaEndpointGeneration(), connection_index,
                                                    server.zk_forward_request_timeout_ms);
    listAddNodeTail(fc->queue, request);
    fc->queued_requests++;
    fc->queued_bytes += sdslen(request->request);
    forwarder.queued_requests++;
    forwarder.queued_bytes += sdslen(request->request);
    forwarder.pending_count++;
    dispatchReadyBatchesForConnection(fc, 0);
    return C_OK;
}

void zkhaForwarderBeforeSleep(void) {
    if (!forwarder.initialized || forwarder.stopping || zkhaCurrentRole() != ZK_ROLE_FOLLOWER ||
        !forwarder.host[0])
        return;
    dispatchReadyBatches(1);
}

int zkhaForwarderHasPending(uint64_t client_id) {
    if (!forwarder.initialized) return 0;
    int connection_index = (int)(client_id % (uint64_t)forwarder.pool_size);
    zkhaForwardConn *fc = &forwarder.pool[connection_index];
    listIter queued_iter;
    listNode *queued_node;
    listRewind(fc->queue, &queued_iter);
    while ((queued_node = listNext(&queued_iter)) != NULL) {
        zkhaPendingRequest *request = listNodeValue(queued_node);
        if (request->client_id == client_id && request->state != ZKHA_PENDING_CANCELLED) return 1;
    }
    {
        listIter li;
        listNode *ln;
        listRewind(fc->pending, &li);
        while ((ln = listNext(&li)) != NULL) {
            zkhaPendingRequest *request = listNodeValue(ln);
            if (request->client_id == client_id && request->state != ZKHA_PENDING_CANCELLED) return 1;
        }
    }
    return 0;
}

void zkhaForwarderCancelClient(uint64_t client_id) {
    if (!forwarder.initialized) return;
    int connection_index = (int)(client_id % (uint64_t)forwarder.pool_size);
    zkhaForwardConn *fc = &forwarder.pool[connection_index];
    listIter queued_iter;
    listNode *queued_node;
    listRewind(fc->queue, &queued_iter);
    while ((queued_node = listNext(&queued_iter)) != NULL) {
        zkhaPendingRequest *request = listNodeValue(queued_node);
        if (request->client_id == client_id) request->state = ZKHA_PENDING_CANCELLED;
    }
    {
        listIter li;
        listNode *ln;
        listRewind(fc->pending, &li);
        while ((ln = listNext(&li)) != NULL) {
            zkhaPendingRequest *request = listNodeValue(ln);
            if (request->client_id == client_id) request->state = ZKHA_PENDING_CANCELLED;
        }
    }
}

void zkhaForwarderShutdown(void) {
    if (!forwarder.initialized || forwarder.stopping) return;
    forwarder.stopping = 1;
    for (int i = 0; i < forwarder.pool_size; i++) {
        closeForwardConnection(&forwarder.pool[i], "-NOT_LEADER server stopping", 0);
        clearQueued(&forwarder.pool[i], "-NOT_LEADER server stopping", 0);
        listRelease(forwarder.pool[i].queue);
        listRelease(forwarder.pool[i].pending);
        sdsfree(forwarder.pool[i].outbuf);
        sdsfree(forwarder.pool[i].inbuf);
    }
    zfree(forwarder.pool);
    forwarder.pool = NULL;
    forwarder.initialized = 0;
}

long long zkhaForwarderPendingCount(void) {
    return forwarder.pending_count;
}

long long zkhaForwarderConnectionCount(void) {
    return forwarder.connection_count;
}

long long zkhaForwarderTimeoutTotal(void) {
    return forwarder.timeout_total;
}

long long zkhaForwarderQueuedCount(void) {
    return (long long)forwarder.queued_requests;
}

long long zkhaForwarderBatchTotal(void) {
    return forwarder.batch_total;
}

long long zkhaForwarderBeforeSleepFlushTotal(void) {
    return forwarder.before_sleep_flush_total;
}
