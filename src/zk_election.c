#include "server.h"
#include "zk_election.h"

#include <string.h>

static int compareNodeNames(const void *a, const void *b) {
    const char *const *sa = a;
    const char *const *sb = b;
    return strcmp(*sa, *sb);
}

static const char *localCandidateGroup(void) {
    if (server.cluster_enabled) return server.zk_cluster_group;
    return server.zk_node_id;
}

int zkhaEnsureElectionPath(zhandle_t *zh, const char *path) {
    char current[512];
    size_t len = strlen(path);
    if (!len || len >= sizeof(current) || path[0] != '/') return ZBADARGUMENTS;
    memcpy(current, path, len + 1);
    for (char *p = current + 1;; p++) {
        if (*p != '/' && *p != '\0') continue;
        char saved = *p;
        *p = '\0';
        int rc = zoo_exists(zh, current, 0, NULL);
        if (rc == ZNONODE) rc = zoo_create(zh, current, "", 0, &ZOO_OPEN_ACL_UNSAFE, 0, NULL, 0);
        if (rc != ZOK && rc != ZNODEEXISTS) return rc;
        *p = saved;
        if (saved == '\0') break;
    }
    return ZOK;
}

int zkhaCreateElectionNode(zhandle_t *zh, char *created_path, size_t created_path_len) {
    char prefix[512];
    char metadata[1024];
    int n = snprintf(prefix, sizeof(prefix), "%s/node-", server.zk_election_path);
    if (n < 0 || (size_t)n >= sizeof(prefix)) return ZBADARGUMENTS;
    n = snprintf(metadata, sizeof(metadata),
                 "{\"version\":2,\"node_id\":\"%s\",\"group_id\":\"%s\",\"host\":\"%s\",\"port\":%d,\"pid\":%d,\"start_time\":%lld}",
                 server.zk_node_id, localCandidateGroup(), server.zk_announce_host, server.zk_announce_port,
                 (int)server.pid, (long long)server.stat_starttime);
    if (n < 0 || (size_t)n >= sizeof(metadata)) return ZBADARGUMENTS;
    return zoo_create(zh, prefix, metadata, n, &ZOO_OPEN_ACL_UNSAFE, ZOO_EPHEMERAL | ZOO_SEQUENCE, created_path,
                      (int)created_path_len);
}

static int extractJsonString(const char *json, const char *key, char *out, size_t outlen) {
    char needle[80];
    int n = snprintf(needle, sizeof(needle), "\"%s\":\"", key);
    if (n < 0 || (size_t)n >= sizeof(needle)) return C_ERR;
    const char *start = strstr(json, needle);
    if (!start) return C_ERR;
    start += strlen(needle);
    const char *end = strchr(start, '\"');
    if (!end || end == start || (size_t)(end - start) >= outlen) return C_ERR;
    memcpy(out, start, end - start);
    out[end - start] = '\0';
    return C_OK;
}

static int extractJsonPort(const char *json, int *port) {
    const char *start = strstr(json, "\"port\":");
    if (!start) return C_ERR;
    start += strlen("\"port\":");
    char *end = NULL;
    long value = strtol(start, &end, 10);
    if (end == start || value <= 0 || value > 65535) return C_ERR;
    *port = (int)value;
    return C_OK;
}

static int extractLeaderMetadata(const char *metadata, zkhaElectionResult *result) {
    if (extractJsonString(metadata, "node_id", result->leader_node_id, sizeof(result->leader_node_id)) == C_ERR ||
        extractJsonString(metadata, "host", result->leader_host, sizeof(result->leader_host)) == C_ERR ||
        extractJsonPort(metadata, &result->leader_port) == C_ERR)
        return C_ERR;

    /* Version 1 nodes predate logical cluster groups. Treat their node ID as
     * a one-member group so rolling upgrades preserve standalone semantics. */
    if (extractJsonString(metadata, "group_id", result->leader_group_id, sizeof(result->leader_group_id)) == C_ERR)
        snprintf(result->leader_group_id, sizeof(result->leader_group_id), "%s", result->leader_node_id);
    return C_OK;
}

int zkhaRunElection(zhandle_t *zh, const char *self_path, zkhaElectionResult *result) {
    struct String_vector children = {0};
    int rc = zoo_get_children(zh, server.zk_election_path, 0, &children);
    if (rc != ZOK) return rc;

    char *self_name = strrchr(self_path, '/');
    self_name = self_name ? self_name + 1 : (char *)self_path;
    char **nodes = zcalloc((size_t)children.count * sizeof(*nodes));
    if (!nodes) {
        deallocate_String_vector(&children);
        return ZSYSTEMERROR;
    }
    int count = 0;
    for (int i = 0; i < children.count; i++) {
        if (!strncmp(children.data[i], "node-", 5)) nodes[count++] = children.data[i];
    }
    qsort(nodes, (size_t)count, sizeof(*nodes), compareNodeNames);

    int self_index = -1;
    for (int i = 0; i < count; i++)
        if (!strcmp(nodes[i], self_name)) self_index = i;
    if (count == 0 || self_index < 0) {
        zfree(nodes);
        deallocate_String_vector(&children);
        return ZNONODE;
    }

    memset(result, 0, sizeof(*result));
    result->has_leader = 1;
    snprintf(result->election_node, sizeof(result->election_node), "%s", self_name);
    if (self_index > 0)
        snprintf(result->predecessor, sizeof(result->predecessor), "%s/%s", server.zk_election_path,
                 nodes[self_index - 1]);

    char leader_path[512];
    snprintf(leader_path, sizeof(leader_path), "%s/%s", server.zk_election_path, nodes[0]);
    char metadata[1024];
    int metadata_len = sizeof(metadata) - 1;
    rc = zoo_get(zh, leader_path, 0, metadata, &metadata_len, NULL);
    if (rc == ZOK) {
        metadata[metadata_len] = '\0';
        if (extractLeaderMetadata(metadata, result) == C_ERR)
            rc = ZBADARGUMENTS;
        else
            result->is_leader = !strcmp(localCandidateGroup(), result->leader_group_id);
    }

    zfree(nodes);
    deallocate_String_vector(&children);
    return rc;
}

int zkhaObserveElection(zhandle_t *zh, watcher_fn watcher, void *watcher_ctx, zkhaElectionResult *result) {
    struct String_vector children = {0};
    int rc = zoo_wget_children(zh, server.zk_election_path, watcher, watcher_ctx, &children);
    if (rc != ZOK) return rc;

    char *leader_name = NULL;
    for (int i = 0; i < children.count; i++) {
        if (strncmp(children.data[i], "node-", 5)) continue;
        if (!leader_name || strcmp(children.data[i], leader_name) < 0) leader_name = children.data[i];
    }

    memset(result, 0, sizeof(*result));
    if (!leader_name) {
        deallocate_String_vector(&children);
        return ZOK;
    }

    char leader_path[512];
    int path_len = snprintf(leader_path, sizeof(leader_path), "%s/%s", server.zk_election_path, leader_name);
    if (path_len < 0 || (size_t)path_len >= sizeof(leader_path)) {
        deallocate_String_vector(&children);
        return ZBADARGUMENTS;
    }

    char metadata[1024];
    int metadata_len = sizeof(metadata) - 1;
    rc = zoo_get(zh, leader_path, 0, metadata, &metadata_len, NULL);
    if (rc == ZOK) {
        metadata[metadata_len] = '\0';
        result->has_leader = 1;
        if (extractLeaderMetadata(metadata, result) == C_ERR)
            rc = ZBADARGUMENTS;
        else
            result->is_leader = !strcmp(localCandidateGroup(), result->leader_group_id);
    }

    deallocate_String_vector(&children);
    return rc;
}
