#ifndef VALKEY_ZK_ELECTION_H
#define VALKEY_ZK_ELECTION_H

#include <stdint.h>
#include <zookeeper/zookeeper.h>

typedef struct zkhaElectionResult {
    int has_leader;
    int is_leader;
    char election_node[512];
    char leader_node_id[128];
    char leader_group_id[128];
    char leader_host[256];
    int leader_port;
    char predecessor[512];
} zkhaElectionResult;

int zkhaEnsureElectionPath(zhandle_t *zh, const char *path);
int zkhaCreateElectionNode(zhandle_t *zh, char *created_path, size_t created_path_len);
int zkhaRunElection(zhandle_t *zh, const char *self_path, zkhaElectionResult *result);
int zkhaObserveElection(zhandle_t *zh, watcher_fn watcher, void *watcher_ctx, zkhaElectionResult *result);

#endif
