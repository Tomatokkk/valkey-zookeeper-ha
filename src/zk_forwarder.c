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
    mstime_t first_batch_at;
    sds outbuf;
    size_t outpos;
    sds inbuf;
    list *pending;
    size_t batched_requests;
    size_t batched_bytes;
} zkhaForwardConn;

typedef struct zkhaForwarderState {
    int initialized;
    int stopping;
    char host[256];
    int port;
    uint64_t endpoint_generation;
    zkhaForwardConn *pool;
    int pool_size;
    long long pending_count;
    long long connection_count;
    long long timeout_total;
} zkhaForwarderState;

static zkhaForwarderState forwarder;

static void zkhaForwardWriteHandler(connection *conn);
static void zkhaForwardReadHandler(connection *conn);

static void replyPendingError(zkhaPendingRequest *request, const char *error) {
    if (request->state == ZKHA_PENDING_CANCELLED) return;
    client *c = lookupClientByID(request->client_id);
    if (c) addReplyError(c, error);
}

static void clearPending(zkhaForwardConn *fc, const char *error, int timeout) {
    unsigned long cleared = 0;
    while (listLength(fc->pending)) {
        listNode *ln = listFirst(fc->pending);
        zkhaPendingRequest *request = listNodeValue(ln);
        replyPendingError(request, error);
        listDelNode(fc->pending, ln);
        zkhaPendingFree(request);
        forwarder.pending_count--;
        cleared++;
    }
    if (timeout && cleared) forwarder.timeout_total += cleared;
    fc->batched_requests = 0;
    fc->batched_bytes = 0;
    fc->first_batch_at = 0;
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
    fc->batched_requests = 0;
    fc->batched_bytes = 0;
    fc->first_batch_at = 0;
}

static void zkhaForwardWriteHandler(connection *conn) {
    zkhaForwardConn *fc = connGetPrivateData(conn);
    if (!fc || fc->conn != conn) return;
    if (fc->outpos == 0) markBatchedSent(fc);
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
                    zkhaCurrentRole() != ZK_ROLE_FOLLOWER) {
                    addReplyError(c, "-NOT_LEADER leader changed");
                } else {
                    addReplyProto(c, fc->inbuf, (size_t)frame_len);
                }
            }
        }
        listDelNode(fc->pending, ln);
        zkhaPendingFree(request);
        forwarder.pending_count--;
        sdsrange(fc->inbuf, frame_len, -1);
    }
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
        if (fc->state == ZKHA_FCONN_CONNECTED && fc->batched_requests &&
            (now - fc->first_batch_at) * 1000 >= server.zk_forward_batch_delay_us) {
            connSetWriteHandler(fc->conn, zkhaForwardWriteHandler);
        }
        if (listLength(fc->pending)) {
            zkhaPendingRequest *first = listNodeValue(listFirst(fc->pending));
            if (now >= first->deadline) {
                serverLog(LL_WARNING, "ZooKeeperHA pending timeout: node_id=%s connection=%d client_id=%llu",
                          server.zk_node_id, fc->index, (unsigned long long)first->client_id);
                closeForwardConnection(fc, "-NOT_LEADER request timeout", 1);
            }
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
    for (int i = 0; i < forwarder.pool_size; i++)
        closeForwardConnection(&forwarder.pool[i], "-NOT_LEADER leader changed", 0);
    snprintf(forwarder.host, sizeof(forwarder.host), "%s", have_endpoint ? host : "");
    forwarder.port = have_endpoint ? port : 0;
    forwarder.endpoint_generation = generation;
    if (zkhaCurrentRole() == ZK_ROLE_FOLLOWER && have_endpoint) {
        for (int i = 0; i < forwarder.pool_size; i++) forwarder.pool[i].reconnect_at = 0;
    }
}

int zkhaForwarderCommandSupported(client *c) {
    uint64_t unsafe_categories = ACL_CATEGORY_TRANSACTION | ACL_CATEGORY_SCRIPTING | ACL_CATEGORY_PUBSUB |
                                 ACL_CATEGORY_ADMIN | ACL_CATEGORY_CONNECTION;
    if (c->cmd->flags & (CMD_BLOCKING | CMD_PUBSUB | CMD_ADMIN | CMD_MODULE)) return 0;
    if (c->cmd->acl_categories & unsafe_categories) return 0;
    if (c->db->id != 0) return 0;
    return 1;
}

int zkhaForwarderEnqueue(client *c) {
    if (!forwarder.initialized || zkhaCurrentRole() != ZK_ROLE_FOLLOWER || !forwarder.host[0]) {
        addReplyError(c, "-NOT_LEADER no valid leader");
        return C_ERR;
    }
    if (!zkhaForwarderCommandSupported(c)) {
        addReplyError(c, "-NOT_LEADER command is stateful or unsupported on follower");
        return C_ERR;
    }
    int index = (int)(c->id % (uint64_t)forwarder.pool_size);
    zkhaForwardConn *fc = &forwarder.pool[index];
    zkhaPendingRequest *request = zkhaPendingCreate(c, zkhaRoleGeneration(), zkhaEndpointGeneration(), index,
                                                    server.zk_forward_request_timeout_ms);
    listAddNodeTail(fc->pending, request);
    fc->outbuf = sdscatlen(fc->outbuf, request->request, sdslen(request->request));
    if (!fc->batched_requests) fc->first_batch_at = mstime();
    fc->batched_requests++;
    fc->batched_bytes += sdslen(request->request);
    forwarder.pending_count++;

    if (fc->state == ZKHA_FCONN_DISCONNECTED) startForwardConnection(fc);
    if (fc->state == ZKHA_FCONN_CONNECTED &&
        (fc->batched_requests >= (size_t)server.zk_forward_batch_max_requests ||
         fc->batched_bytes >= (size_t)server.zk_forward_batch_max_bytes))
        connSetWriteHandler(fc->conn, zkhaForwardWriteHandler);
    return C_OK;
}

int zkhaForwarderHasPending(uint64_t client_id) {
    if (!forwarder.initialized) return 0;
    for (int i = 0; i < forwarder.pool_size; i++) {
        listIter li;
        listNode *ln;
        listRewind(forwarder.pool[i].pending, &li);
        while ((ln = listNext(&li)) != NULL) {
            zkhaPendingRequest *request = listNodeValue(ln);
            if (request->client_id == client_id && request->state != ZKHA_PENDING_CANCELLED) return 1;
        }
    }
    return 0;
}

void zkhaForwarderCancelClient(uint64_t client_id) {
    if (!forwarder.initialized) return;
    for (int i = 0; i < forwarder.pool_size; i++) {
        listIter li;
        listNode *ln;
        listRewind(forwarder.pool[i].pending, &li);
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
