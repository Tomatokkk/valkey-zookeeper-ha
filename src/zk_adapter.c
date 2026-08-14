#include "server.h"
#include "ae.h"
#include "zk_adapter.h"
#include "zk_election.h"
#include "zk_leader_state.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <zookeeper/zookeeper.h>

typedef enum zkhaAdapterEventType {
    ZKHA_EVENT_CONNECTING = 0,
    ZKHA_EVENT_ROLE,
    ZKHA_EVENT_ERROR
} zkhaAdapterEventType;

typedef struct zkhaAdapterEvent {
    zkhaAdapterEventType type;
    uint64_t session_generation;
    uint64_t connection_generation;
    uint64_t registration_generation;
    unsigned long long session_id;
    zkhaRole role;
    int zk_error;
    char election_node[512];
    char leader_node_id[128];
    char leader_group_id[128];
    char leader_host[256];
    int leader_port;
    char message[256];
    struct zkhaAdapterEvent *next;
} zkhaAdapterEvent;

typedef struct zkhaAdapterState {
    pthread_t thread;
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    pthread_mutex_t event_mutex;
    int pipefd[2];
    int started;
    int stopping;
    int recheck;
    int session_invalid;
    int election_eligible;
    uint64_t registration_generation;
    uint64_t registration_reset_requested;
    uint64_t registration_reset_completed;
    zhandle_t *zh;
    uint64_t session_generation;
    uint64_t connection_generation;
    char self_path[512];
    char group_owner_path[512];
    int group_owner;
    zkhaAdapterEvent *event_head;
    zkhaAdapterEvent *event_tail;
} zkhaAdapterState;

static zkhaAdapterState adapter;

static void postEvent(zkhaAdapterEvent *event) {
    pthread_mutex_lock(&adapter.event_mutex);
    if (adapter.event_tail)
        adapter.event_tail->next = event;
    else
        adapter.event_head = event;
    adapter.event_tail = event;
    pthread_mutex_unlock(&adapter.event_mutex);
    char byte = 'z';
    ssize_t ignored = write(adapter.pipefd[1], &byte, 1);
    UNUSED(ignored);
}

static void postConnecting(uint64_t generation, uint64_t connection_generation, unsigned long long session_id) {
    zkhaAdapterEvent *event = zcalloc(sizeof(*event));
    event->type = ZKHA_EVENT_CONNECTING;
    event->session_generation = generation;
    event->connection_generation = connection_generation;
    event->session_id = session_id;
    postEvent(event);
}

static void postError(uint64_t generation, int rc, const char *message) {
    zkhaAdapterEvent *event = zcalloc(sizeof(*event));
    event->type = ZKHA_EVENT_ERROR;
    event->session_generation = generation;
    event->zk_error = rc;
    snprintf(event->message, sizeof(event->message), "%s", message);
    postEvent(event);
}

static void postRole(uint64_t generation,
                     uint64_t connection_generation,
                     uint64_t registration_generation,
                     const zkhaElectionResult *result) {
    zkhaAdapterEvent *event = zcalloc(sizeof(*event));
    event->type = ZKHA_EVENT_ROLE;
    event->session_generation = generation;
    event->connection_generation = connection_generation;
    event->registration_generation = registration_generation;
    event->role = result->is_leader ? ZK_ROLE_LEADER : ZK_ROLE_FOLLOWER;
    snprintf(event->election_node, sizeof(event->election_node), "%s", result->election_node);
    snprintf(event->leader_node_id, sizeof(event->leader_node_id), "%s", result->leader_node_id);
    snprintf(event->leader_group_id, sizeof(event->leader_group_id), "%s", result->leader_group_id);
    snprintf(event->leader_host, sizeof(event->leader_host), "%s", result->leader_host);
    event->leader_port = result->leader_port;
    postEvent(event);
}

static void wakeWorker(int invalid) {
    pthread_mutex_lock(&adapter.mutex);
    adapter.recheck = 1;
    if (invalid) adapter.session_invalid = 1;
    pthread_cond_signal(&adapter.cond);
    pthread_mutex_unlock(&adapter.mutex);
}

static int invalidateWorkerSession(void) {
    pthread_mutex_lock(&adapter.mutex);
    int first = !adapter.session_invalid;
    adapter.connection_generation++;
    adapter.recheck = 1;
    adapter.session_invalid = 1;
    pthread_cond_signal(&adapter.cond);
    pthread_mutex_unlock(&adapter.mutex);
    return first;
}

static uint64_t suspendWorkerConnection(void) {
    pthread_mutex_lock(&adapter.mutex);
    uint64_t generation = ++adapter.connection_generation;
    adapter.recheck = 1;
    pthread_cond_signal(&adapter.cond);
    pthread_mutex_unlock(&adapter.mutex);
    return generation;
}

static int isCurrentHandle(zhandle_t *zh) {
    int current;
    pthread_mutex_lock(&adapter.mutex);
    current = !adapter.stopping && adapter.zh == zh;
    pthread_mutex_unlock(&adapter.mutex);
    return current;
}

static void sessionWatcher(zhandle_t *zh, int type, int state, const char *path, void *watcherCtx) {
    UNUSED(path);
    UNUSED(watcherCtx);
    if (type != ZOO_SESSION_EVENT || !isCurrentHandle(zh)) return;
    if (state == ZOO_CONNECTED_STATE) {
        wakeWorker(0);
    } else if (state == ZOO_EXPIRED_SESSION_STATE || state == ZOO_AUTH_FAILED_STATE) {
        /* Only terminal states destroy the zhandle and create a new Session.
         * This guarantees that a genuinely expired owner can never reuse its
         * ephemeral sequential candidate. */
        if (invalidateWorkerSession()) zkhaInvalidateSessionFromAnyThread();
    } else {
        /* CONNECTING/ASSOCIATING/READONLY are recoverable. Fail closed at
         * once, but keep the zhandle alive so libzookeeper can move the same
         * Session to another server in the ensemble. */
        zkhaSuspendAuthorityFromAnyThread();
        pthread_mutex_lock(&adapter.mutex);
        uint64_t generation = adapter.session_generation;
        pthread_mutex_unlock(&adapter.mutex);
        uint64_t connection_generation = suspendWorkerConnection();
        const clientid_t *client_id = zoo_client_id(zh);
        postConnecting(generation, connection_generation,
                       client_id ? (unsigned long long)client_id->client_id : 0);
    }
}

static void predecessorWatcher(zhandle_t *zh, int type, int state, const char *path, void *watcherCtx) {
    UNUSED(state);
    UNUSED(path);
    UNUSED(watcherCtx);
    if (!isCurrentHandle(zh)) return;
    if (type == ZOO_DELETED_EVENT || type == ZOO_CHANGED_EVENT) wakeWorker(0);
}

static void electionChildrenWatcher(zhandle_t *zh, int type, int state, const char *path, void *watcherCtx) {
    UNUSED(state);
    UNUSED(path);
    UNUSED(watcherCtx);
    if (!isCurrentHandle(zh)) return;
    if (type == ZOO_CHILD_EVENT) wakeWorker(0);
}

static void groupOwnerWatcher(zhandle_t *zh, int type, int state, const char *path, void *watcherCtx) {
    UNUSED(state);
    UNUSED(path);
    UNUSED(watcherCtx);
    if (!isCurrentHandle(zh)) return;
    if (type == ZOO_DELETED_EVENT || type == ZOO_CHANGED_EVENT) wakeWorker(0);
}

static int ensureGroupOwnerPath(zhandle_t *zh) {
    char owner_dir[512];
    int n = snprintf(owner_dir, sizeof(owner_dir), "%s/groups", server.zk_election_path);
    if (n < 0 || (size_t)n >= sizeof(owner_dir)) return ZBADARGUMENTS;
    int rc = zkhaEnsureElectionPath(zh, owner_dir);
    if (rc != ZOK) return rc;
    n = snprintf(adapter.group_owner_path, sizeof(adapter.group_owner_path), "%s/%s", owner_dir,
                 server.zk_cluster_group);
    return n < 0 || (size_t)n >= sizeof(adapter.group_owner_path) ? ZBADARGUMENTS : ZOK;
}

/* ZooKeeper can return connection loss after successfully creating a node.
 * Verify ephemeralOwner so a retry recognizes a lease owned by this Session. */
static int acquireGroupOwner(zhandle_t *zh, int *owned) {
    char metadata[256];
    char created_path[512];
    int n = snprintf(metadata, sizeof(metadata), "{\"node_id\":\"%s\"}", server.zk_node_id);
    if (n < 0 || (size_t)n >= sizeof(metadata)) return ZBADARGUMENTS;
    int rc = zoo_create(zh, adapter.group_owner_path, metadata, n, &ZOO_OPEN_ACL_UNSAFE, ZOO_EPHEMERAL,
                        created_path, sizeof(created_path));
    if (rc == ZOK) {
        *owned = 1;
        return ZOK;
    }
    if (rc != ZNODEEXISTS && rc != ZCONNECTIONLOSS && rc != ZOPERATIONTIMEOUT) return rc;

    struct Stat stat;
    rc = zoo_exists(zh, adapter.group_owner_path, 0, &stat);
    if (rc != ZOK) return rc;
    const clientid_t *client_id = zoo_client_id(zh);
    *owned = client_id && stat.ephemeralOwner == client_id->client_id;
    return ZOK;
}

static int releaseGroupOwner(zhandle_t *zh) {
    if (!adapter.group_owner) return ZOK;
    struct Stat stat;
    int rc = zoo_exists(zh, adapter.group_owner_path, 0, &stat);
    if (rc == ZNONODE) {
        adapter.group_owner = 0;
        return ZOK;
    }
    if (rc != ZOK) return rc;
    const clientid_t *client_id = zoo_client_id(zh);
    if (!client_id || stat.ephemeralOwner != client_id->client_id) {
        /* The fixed path may have been deleted and reacquired between watch
         * delivery and cleanup. Never delete another Session's lease. */
        adapter.group_owner = 0;
        return ZOK;
    }
    rc = zoo_delete(zh, adapter.group_owner_path, -1);
    if (rc == ZOK || rc == ZNONODE) {
        adapter.group_owner = 0;
        return ZOK;
    }
    return rc;
}

/* Bump our ephemeral node version after every election evaluation. Successors
 * watch only their immediate predecessor, so this propagates a new leader
 * endpoint down the candidate chain without creating a herd on the leader. */
static int notifySuccessor(zhandle_t *zh, const char *self_path) {
    char data[1024];
    int data_len = sizeof(data);
    int rc = zoo_get(zh, self_path, 0, data, &data_len, NULL);
    if (rc != ZOK) return rc;
    return zoo_set(zh, self_path, data, data_len, -1);
}

static int waitWorker(long milliseconds) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += milliseconds / 1000;
    ts.tv_nsec += (milliseconds % 1000) * 1000000;
    if (ts.tv_nsec >= 1000000000) {
        ts.tv_sec++;
        ts.tv_nsec -= 1000000000;
    }
    pthread_mutex_lock(&adapter.mutex);
    if (!adapter.stopping && !adapter.recheck && !adapter.session_invalid)
        pthread_cond_timedwait(&adapter.cond, &adapter.mutex, &ts);
    int stopping = adapter.stopping;
    adapter.recheck = 0;
    pthread_mutex_unlock(&adapter.mutex);
    return stopping;
}

static int waitElection(int *triggered) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += 1;
    pthread_mutex_lock(&adapter.mutex);
    if (!adapter.stopping && !adapter.recheck && !adapter.session_invalid)
        pthread_cond_timedwait(&adapter.cond, &adapter.mutex, &ts);
    int stopping = adapter.stopping;
    *triggered = adapter.recheck || adapter.session_invalid;
    adapter.recheck = 0;
    pthread_mutex_unlock(&adapter.mutex);
    return stopping;
}

static int sessionInvalid(void) {
    int invalid;
    pthread_mutex_lock(&adapter.mutex);
    invalid = adapter.session_invalid;
    pthread_mutex_unlock(&adapter.mutex);
    return invalid;
}

static int electionEligible(void) {
    int eligible;
    pthread_mutex_lock(&adapter.mutex);
    eligible = adapter.election_eligible;
    pthread_mutex_unlock(&adapter.mutex);
    return eligible;
}

static uint64_t registrationGeneration(void) {
    uint64_t generation;
    pthread_mutex_lock(&adapter.mutex);
    generation = adapter.registration_generation;
    pthread_mutex_unlock(&adapter.mutex);
    return generation;
}

static uint64_t connectionGeneration(void) {
    uint64_t generation;
    pthread_mutex_lock(&adapter.mutex);
    generation = adapter.connection_generation;
    pthread_mutex_unlock(&adapter.mutex);
    return generation;
}

static uint64_t registrationResetPending(void) {
    uint64_t pending;
    pthread_mutex_lock(&adapter.mutex);
    pending = adapter.registration_reset_requested != adapter.registration_reset_completed
                  ? adapter.registration_reset_requested
                  : 0;
    pthread_mutex_unlock(&adapter.mutex);
    return pending;
}

static void registrationResetComplete(uint64_t reset_generation) {
    pthread_mutex_lock(&adapter.mutex);
    if (reset_generation > adapter.registration_reset_completed)
        adapter.registration_reset_completed = reset_generation;
    pthread_mutex_unlock(&adapter.mutex);
}

static void *adapterWorker(void *unused) {
    UNUSED(unused);
    while (1) {
        pthread_mutex_lock(&adapter.mutex);
        if (adapter.stopping) {
            pthread_mutex_unlock(&adapter.mutex);
            break;
        }
        adapter.session_invalid = 0;
        uint64_t generation = ++adapter.session_generation;
        pthread_mutex_unlock(&adapter.mutex);

        postConnecting(generation, connectionGeneration(), 0);
        zhandle_t *zh = zookeeper_init(server.zk_connect, sessionWatcher, server.zk_session_timeout_ms, NULL, NULL, 0);
        if (!zh) {
            postError(generation, ZSYSTEMERROR, "zookeeper_init failed");
            if (waitWorker(server.zk_forward_reconnect_delay_ms)) break;
            continue;
        }
        pthread_mutex_lock(&adapter.mutex);
        adapter.zh = zh;
        pthread_mutex_unlock(&adapter.mutex);

        while (!sessionInvalid() && zoo_state(zh) != ZOO_CONNECTED_STATE) {
            if (waitWorker(250)) goto stop;
        }
        if (sessionInvalid()) goto next_session;

        const clientid_t *client_id = zoo_client_id(zh);
        postConnecting(generation, connectionGeneration(),
                       client_id ? (unsigned long long)client_id->client_id : 0);
        int rc = zkhaEnsureElectionPath(zh, server.zk_election_path);
        if (rc != ZOK) {
            postError(generation, rc, "unable to create election path");
            if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
            goto next_session;
        }
        adapter.self_path[0] = '\0';
        adapter.group_owner_path[0] = '\0';
        adapter.group_owner = 0;
        if (server.cluster_enabled) {
            rc = ensureGroupOwnerPath(zh);
            if (rc != ZOK) {
                postError(generation, rc, "unable to create cluster group owner path");
                if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                goto next_session;
            }
        }

        while (!sessionInvalid()) {
            if (zoo_state(zh) != ZOO_CONNECTED_STATE) {
                if (waitWorker(250)) goto stop;
                continue;
            }
            uint64_t reset_generation = registrationResetPending();
            if (reset_generation) {
                if (adapter.self_path[0]) {
                    rc = zoo_delete(zh, adapter.self_path, -1);
                    if (rc != ZOK && rc != ZNONODE) {
                        postError(generation, rc, "unable to reset election registration");
                        if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                        continue;
                    }
                    adapter.self_path[0] = '\0';
                }
                rc = releaseGroupOwner(zh);
                if (rc != ZOK) {
                    postError(generation, rc, "unable to reset cluster group ownership");
                    if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                    continue;
                }
                registrationResetComplete(reset_generation);
            }
            uint64_t registration_generation = registrationGeneration();
            uint64_t connection_generation = connectionGeneration();
            if (!electionEligible()) {
                if (adapter.self_path[0]) {
                    rc = zoo_delete(zh, adapter.self_path, -1);
                    if (rc != ZOK && rc != ZNONODE) {
                        postError(generation, rc, "unable to withdraw ineligible election node");
                        if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                        continue;
                    }
                    adapter.self_path[0] = '\0';
                }
                rc = releaseGroupOwner(zh);
                if (rc != ZOK) {
                    postError(generation, rc, "unable to withdraw cluster group ownership");
                    if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                    continue;
                }

                zkhaElectionResult observed;
                rc = zkhaObserveElection(zh, electionChildrenWatcher, NULL, &observed);
                if (rc != ZOK) {
                    postError(generation, rc, "unable to observe election candidates");
                    if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                    continue;
                }
                if (observed.has_leader)
                    postRole(generation, connection_generation, registration_generation, &observed);
                else
                    postConnecting(generation, connection_generation,
                                   client_id ? (unsigned long long)client_id->client_id : 0);

                while (!sessionInvalid() && !electionEligible()) {
                    int triggered = 0;
                    if (waitElection(&triggered)) goto stop;
                    if (triggered) break;
                }
                continue;
            }
            if (server.cluster_enabled && !adapter.group_owner) {
                int owned = 0;
                rc = acquireGroupOwner(zh, &owned);
                if (rc != ZOK) {
                    postError(generation, rc, "unable to acquire cluster group ownership");
                    if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                    continue;
                }
                if (!owned) {
                    struct Stat owner_stat;
                    rc = zoo_wexists(zh, adapter.group_owner_path, groupOwnerWatcher, NULL, &owner_stat);
                    if (rc == ZNONODE) continue;
                    if (rc != ZOK) {
                        postError(generation, rc, "unable to watch cluster group owner");
                        if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                        continue;
                    }

                    zkhaElectionResult observed;
                    rc = zkhaObserveElection(zh, electionChildrenWatcher, NULL, &observed);
                    if (rc != ZOK) {
                        postError(generation, rc, "unable to observe election while waiting for group owner");
                        if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                        continue;
                    }
                    if (observed.has_leader)
                        postRole(generation, connection_generation, registration_generation, &observed);
                    else
                        postConnecting(generation, connection_generation,
                                       client_id ? (unsigned long long)client_id->client_id : 0);
                    int triggered = 0;
                    if (waitElection(&triggered)) goto stop;
                    continue;
                }
                adapter.group_owner = 1;
            }
            if (!adapter.self_path[0]) {
                rc = zkhaCreateElectionNode(zh, adapter.self_path, sizeof(adapter.self_path));
                if (rc != ZOK) {
                    postError(generation, rc, "unable to create ephemeral sequential election node");
                    if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                    continue;
                }
            }

            zkhaElectionResult result;
            rc = zkhaRunElection(zh, adapter.self_path, &result);
            if (rc == ZNONODE) {
                adapter.self_path[0] = '\0';
                continue;
            }
            if (rc != ZOK) {
                postError(generation, rc, "election evaluation failed");
                if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                continue;
            }

            /* Every non-minimum logical candidate watches its predecessor so
             * group failover propagates without a herd on the global leader. */
            if (result.predecessor[0]) {
                char predecessor_data[1024];
                int predecessor_data_len = sizeof(predecessor_data);
                rc = zoo_wget(zh, result.predecessor, predecessorWatcher, NULL, predecessor_data,
                              &predecessor_data_len, NULL);
                if (rc == ZNONODE) continue; /* predecessor vanished before watch registration */
                if (rc != ZOK) {
                    postError(generation, rc, "unable to watch predecessor");
                    if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                    continue;
                }
            }
            rc = notifySuccessor(zh, adapter.self_path);
            if (rc == ZNONODE) {
                adapter.self_path[0] = '\0';
                continue;
            }
            if (rc != ZOK) {
                postError(generation, rc, "unable to notify successor after election evaluation");
                if (waitWorker(server.zk_forward_reconnect_delay_ms)) goto stop;
                continue;
            }
            postRole(generation, connection_generation, registration_generation, &result);

            /* Do not re-register the one-shot predecessor watch in a polling
             * loop. Periodically verify only our own ephemeral node and stay
             * parked until a watcher/session event requests a fresh election. */
            while (!sessionInvalid()) {
                int triggered = 0;
                if (waitElection(&triggered)) goto stop;
                rc = zoo_exists(zh, adapter.self_path, 0, NULL);
                if (rc == ZNONODE) {
                    adapter.self_path[0] = '\0';
                    break;
                }
                if (server.cluster_enabled && adapter.group_owner) {
                    struct Stat owner_stat;
                    rc = zoo_exists(zh, adapter.group_owner_path, 0, &owner_stat);
                    const clientid_t *owner_client_id = zoo_client_id(zh);
                    if (rc == ZNONODE ||
                        (rc == ZOK && (!owner_client_id || owner_stat.ephemeralOwner != owner_client_id->client_id))) {
                        adapter.group_owner = 0;
                        if (adapter.self_path[0]) zoo_delete(zh, adapter.self_path, -1);
                        adapter.self_path[0] = '\0';
                        break;
                    }
                    if (rc != ZOK) break;
                }
                if (rc != ZOK || triggered) break;
            }
        }

    next_session:
        pthread_mutex_lock(&adapter.mutex);
        if (adapter.zh == zh) adapter.zh = NULL;
        pthread_mutex_unlock(&adapter.mutex);
        zookeeper_close(zh);
        adapter.self_path[0] = '\0';
        adapter.group_owner_path[0] = '\0';
        adapter.group_owner = 0;
        if (waitWorker(server.zk_forward_reconnect_delay_ms)) break;
        continue;

    stop:
        pthread_mutex_lock(&adapter.mutex);
        if (adapter.zh == zh) adapter.zh = NULL;
        pthread_mutex_unlock(&adapter.mutex);
        zookeeper_close(zh);
        break;
    }
    return NULL;
}

static void adapterPipeReadable(struct aeEventLoop *eventLoop, int fd, void *clientData, int mask) {
    UNUSED(eventLoop);
    UNUSED(clientData);
    UNUSED(mask);
    char buf[256];
    while (read(fd, buf, sizeof(buf)) > 0) {
    }

    while (1) {
        pthread_mutex_lock(&adapter.event_mutex);
        zkhaAdapterEvent *event = adapter.event_head;
        if (event) {
            adapter.event_head = event->next;
            if (!adapter.event_head) adapter.event_tail = NULL;
        }
        pthread_mutex_unlock(&adapter.event_mutex);
        if (!event) break;

        if (event->type == ZKHA_EVENT_CONNECTING) {
            if (event->connection_generation != connectionGeneration()) {
                zfree(event);
                continue;
            }
            zkhaSetConnecting(event->session_generation, event->session_id);
            serverLog(LL_NOTICE,
                      "ZooKeeperHA connecting: node_id=%s session_generation=%llu session_id=%llu connect=%s",
                      server.zk_node_id, (unsigned long long)event->session_generation, event->session_id,
                      server.zk_connect);
        } else if (event->type == ZKHA_EVENT_ROLE) {
            if (event->connection_generation == connectionGeneration() &&
                event->registration_generation == registrationGeneration())
                zkhaSetRole(event->role, event->session_generation, event->election_node, event->leader_node_id,
                            event->leader_group_id, event->leader_host, event->leader_port);
        } else {
            serverLog(LL_WARNING,
                      "ZooKeeperHA adapter error: node_id=%s session_generation=%llu zk_error=%d message=%s",
                      server.zk_node_id, (unsigned long long)event->session_generation, event->zk_error,
                      event->message);
        }
        zfree(event);
    }
}

int zkhaAdapterStart(int election_eligible) {
    memset(&adapter, 0, sizeof(adapter));
    adapter.pipefd[0] = adapter.pipefd[1] = -1;
    pthread_mutex_init(&adapter.mutex, NULL);
    pthread_mutex_init(&adapter.event_mutex, NULL);
    pthread_cond_init(&adapter.cond, NULL);
    adapter.election_eligible = election_eligible;
    adapter.registration_generation = 1;
    if (pipe(adapter.pipefd) == -1) return C_ERR;
    fcntl(adapter.pipefd[0], F_SETFL, fcntl(adapter.pipefd[0], F_GETFL) | O_NONBLOCK);
    fcntl(adapter.pipefd[1], F_SETFL, fcntl(adapter.pipefd[1], F_GETFL) | O_NONBLOCK);
    if (aeCreateFileEvent(server.el, adapter.pipefd[0], AE_READABLE, adapterPipeReadable, NULL) == AE_ERR)
        return C_ERR;
    zoo_set_debug_level(ZOO_LOG_LEVEL_WARN);
    if (pthread_create(&adapter.thread, NULL, adapterWorker, NULL) != 0) return C_ERR;
    adapter.started = 1;
    return C_OK;
}

void zkhaAdapterSetElectionEligible(int election_eligible) {
    if (!adapter.started) return;
    pthread_mutex_lock(&adapter.mutex);
    if (adapter.election_eligible != election_eligible) {
        adapter.election_eligible = election_eligible;
        adapter.recheck = 1;
        pthread_cond_signal(&adapter.cond);
    }
    pthread_mutex_unlock(&adapter.mutex);
    if (!election_eligible) zkhaFenceWritesFromAnyThread();
}

void zkhaAdapterResetElectionRegistration(void) {
    if (!adapter.started) return;
    pthread_mutex_lock(&adapter.mutex);
    adapter.election_eligible = 0;
    adapter.registration_generation++;
    adapter.registration_reset_requested++;
    adapter.recheck = 1;
    pthread_cond_signal(&adapter.cond);
    pthread_mutex_unlock(&adapter.mutex);
    zkhaFenceWritesFromAnyThread();
}

int zkhaAdapterRegistrationResetPending(void) {
    if (!adapter.started) return 0;
    return registrationResetPending();
}

void zkhaAdapterShutdown(void) {
    if (!adapter.started) return;
    pthread_mutex_lock(&adapter.mutex);
    adapter.stopping = 1;
    pthread_cond_signal(&adapter.cond);
    pthread_mutex_unlock(&adapter.mutex);
    pthread_join(adapter.thread, NULL);
    aeDeleteFileEvent(server.el, adapter.pipefd[0], AE_READABLE);
    close(adapter.pipefd[0]);
    close(adapter.pipefd[1]);
    adapter.pipefd[0] = adapter.pipefd[1] = -1;
    pthread_mutex_lock(&adapter.event_mutex);
    while (adapter.event_head) {
        zkhaAdapterEvent *event = adapter.event_head;
        adapter.event_head = event->next;
        zfree(event);
    }
    adapter.event_tail = NULL;
    pthread_mutex_unlock(&adapter.event_mutex);
    adapter.started = 0;
    serverLog(LL_NOTICE, "ZooKeeperHA adapter stopped: node_id=%s", server.zk_node_id);
}
