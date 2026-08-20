#include "zk_pending.h"

#include <limits.h>
#include <string.h>

sds zkhaSerializeRequest(client *c) {
    sds out = sdscatprintf(sdsempty(), "*%d\r\n", c->argc);
    for (int i = 0; i < c->argc; i++) {
        robj *decoded = getDecodedObject(c->argv[i]);
        size_t len = sdslen(decoded->ptr);
        out = sdscatprintf(out, "$%zu\r\n", len);
        out = sdscatlen(out, decoded->ptr, len);
        out = sdscatlen(out, "\r\n", 2);
        decrRefCount(decoded);
    }
    return out;
}

zkhaPendingRequest *zkhaPendingCreate(client *c,
                                      uint64_t role_generation,
                                      uint64_t endpoint_generation,
                                      int connection_index,
                                      mstime_t timeout_ms) {
    zkhaPendingRequest *request = zmalloc(sizeof(*request));
    request->client_id = c->id;
    request->created_at = mstime();
    request->sent_at = 0;
    request->deadline = request->created_at + timeout_ms;
    request->role_generation = role_generation;
    request->endpoint_generation = endpoint_generation;
    request->db_id = c->db->id;
    request->connection_index = connection_index;
    request->state = ZKHA_PENDING_BATCHED;
    request->request = zkhaSerializeRequest(c);
    return request;
}

void zkhaPendingFree(zkhaPendingRequest *request) {
    if (!request) return;
    sdsfree(request->request);
    zfree(request);
}

static int parseSignedLength(const char *p, size_t len, long long *value) {
    if (!len || len > 21) return C_ERR;
    int negative = 0;
    size_t i = 0;
    if (p[0] == '-') {
        negative = 1;
        i++;
    }
    if (i == len) return C_ERR;
    unsigned long long n = 0;
    for (; i < len; i++) {
        if (p[i] < '0' || p[i] > '9') return C_ERR;
        if (n > (ULLONG_MAX - (unsigned)(p[i] - '0')) / 10) return C_ERR;
        n = n * 10 + (unsigned)(p[i] - '0');
    }
    if ((!negative && n > LLONG_MAX) || (negative && n > (unsigned long long)LLONG_MAX + 1)) return C_ERR;
    *value = negative ? -(long long)n : (long long)n;
    return C_OK;
}

static long long findCrlf(const char *buf, size_t len, size_t start) {
    for (size_t i = start; i + 1 < len; i++)
        if (buf[i] == '\r' && buf[i + 1] == '\n') return (long long)i;
    return -1;
}

/* Returns a positive frame length, zero for an incomplete frame, and -1 for
 * malformed or deliberately unsupported streamed RESP3 data. */
static long long parseFrame(const char *buf, size_t len, unsigned depth) {
    if (!len) return 0;
    if (depth > 128) return -1;
    char type = buf[0];
    long long line_end = findCrlf(buf, len, 1);
    if (line_end < 0) return 0;
    size_t header_len = (size_t)line_end + 2;

    switch (type) {
    case '+':
    case '-':
    case ':':
    case ',':
    case '(':
    case '_':
    case '#':
        return (long long)header_len;
    case '$':
    case '!':
    case '=': {
        long long bulklen;
        if (parseSignedLength(buf + 1, (size_t)line_end - 1, &bulklen) == C_ERR) return -1;
        if (bulklen == -1) return (long long)header_len;
        if (bulklen < 0 || (unsigned long long)bulklen > SIZE_MAX - header_len - 2) return -1;
        size_t total = header_len + (size_t)bulklen + 2;
        if (len < total) return 0;
        if (buf[total - 2] != '\r' || buf[total - 1] != '\n') return -1;
        return (long long)total;
    }
    case '*':
    case '~':
    case '>':
    case '%':
    case '|': {
        long long count;
        if (parseSignedLength(buf + 1, (size_t)line_end - 1, &count) == C_ERR) return -1;
        if (count == -1) return (long long)header_len;
        if (count < 0) return -1;
        unsigned long long elements = (unsigned long long)count;
        if (type == '%' || type == '|') elements *= 2;
        size_t pos = header_len;
        for (unsigned long long i = 0; i < elements; i++) {
            long long part = parseFrame(buf + pos, len - pos, depth + 1);
            if (part <= 0) return part;
            pos += (size_t)part;
        }
        /* RESP3 attributes decorate the following response and therefore form
         * one request response together with it. */
        if (type == '|') {
            long long value = parseFrame(buf + pos, len - pos, depth + 1);
            if (value <= 0) return value;
            pos += (size_t)value;
        }
        return (long long)pos;
    }
    default: return -1;
    }
}

long long zkhaRespFrameLength(const char *buf, size_t len) {
    return parseFrame(buf, len, 0);
}
