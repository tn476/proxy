#ifndef SERVER_H
#define SERVER_H

#include <pthread.h>
#include <stdatomic.h>

#include "cache.h"
#include "config.h"

typedef struct session session_t;

typedef struct {
    int kind;
} token_t;

enum {
    TOKEN_LISTEN,
    TOKEN_SIGNAL,
    TOKEN_SESSION
};

typedef struct server {
    const config_t *cfg;
    cache_t *cache;
    int epoll_fd;
    int listen_fd;
    int signal_fd;
    int stop_fd;
    token_t listen_token;
    token_t signal_token;
    pthread_mutex_t sessions_mutex;
    session_t *sessions;
    int session_count;
    atomic_int stopping;
    atomic_int accept_paused;
    pthread_t *workers;
    int workers_started;
} server_t;

int server_run(const config_t *cfg);
void server_rearm_listener(server_t *srv);
int server_session_count(server_t *srv);

#endif
