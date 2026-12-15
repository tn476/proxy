#include "server.h"

#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include "download.h"
#include "log.h"
#include "session.h"

#define LISTEN_BACKLOG 128

static void close_fd(int *fd)
{
    if (*fd >= 0 && close(*fd) < 0) {
        log_msg(LEVEL_WARN, "cannot close fd %d: %m", *fd);
    }
    *fd = -1;
}

static int block_signals(void)
{
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    int err = pthread_sigmask(SIG_BLOCK, &set, NULL);
    if (err != 0) {
        log_msg(LEVEL_ERROR, "cannot block signals: %s", strerror(err));
        return -1;
    }

    struct sigaction ignore;
    memset(&ignore, 0, sizeof(ignore));
    ignore.sa_handler = SIG_IGN;
    if (sigaction(SIGPIPE, &ignore, NULL) < 0) {
        log_msg(LEVEL_ERROR, "cannot ignore SIGPIPE: %m");
        return -1;
    }
    return 0;
}

static void raise_fd_limit(void)
{
    struct rlimit limit;
    if (getrlimit(RLIMIT_NOFILE, &limit) < 0) {
        log_msg(LEVEL_WARN, "cannot read fd limit: %m");
        return;
    }
    limit.rlim_cur = limit.rlim_max;
    if (setrlimit(RLIMIT_NOFILE, &limit) < 0) {
        log_msg(LEVEL_WARN, "cannot raise fd limit: %m");
    }
}

static int create_listener(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        log_msg(LEVEL_ERROR, "cannot create listen socket: %m");
        return -1;
    }

    int yes = 1;
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((uint16_t)port);

    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0
        || bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0
        || listen(fd, LISTEN_BACKLOG) < 0) {
        log_msg(LEVEL_ERROR, "cannot listen on port %d: %m", port);
        close_fd(&fd);
        return -1;
    }
    return fd;
}

static int epoll_register(int epoll_fd, int fd, uint32_t events, void *ptr)
{
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = events;
    ev.data.ptr = ptr;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) {
        log_msg(LEVEL_ERROR, "epoll_ctl add failed for fd %d: %m", fd);
        return -1;
    }
    return 0;
}

static int create_signal_fd(void)
{
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    int fd = signalfd(-1, &set, SFD_NONBLOCK | SFD_CLOEXEC);
    if (fd < 0) {
        log_msg(LEVEL_ERROR, "cannot create signalfd: %m");
    }
    return fd;
}

static void server_cleanup(server_t *srv)
{
    close_fd(&srv->listen_fd);
    close_fd(&srv->signal_fd);
    close_fd(&srv->stop_fd);
    close_fd(&srv->epoll_fd);
    free(srv->workers);
    pthread_mutex_destroy(&srv->sessions_mutex);
}

static int server_init(server_t *srv, const config_t *cfg)
{
    memset(srv, 0, sizeof(*srv));
    srv->cfg = cfg;
    srv->epoll_fd = -1;
    srv->listen_fd = -1;
    srv->signal_fd = -1;
    srv->stop_fd = -1;
    srv->listen_token.kind = TOKEN_LISTEN;
    srv->signal_token.kind = TOKEN_SIGNAL;
    atomic_init(&srv->stopping, 0);
    atomic_init(&srv->accept_paused, 0);

    if (pthread_mutex_init(&srv->sessions_mutex, NULL) != 0) {
        log_msg(LEVEL_ERROR, "cannot create mutex");
        return -1;
    }
    srv->workers = calloc((size_t)cfg->threads, sizeof(*srv->workers));
    if (srv->workers == NULL) {
        log_msg(LEVEL_ERROR, "cannot allocate worker list");
        server_cleanup(srv);
        return -1;
    }

    raise_fd_limit();
    srv->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    srv->stop_fd = eventfd(0, EFD_CLOEXEC);
    srv->signal_fd = create_signal_fd();
    srv->listen_fd = create_listener(cfg->port);
    if (srv->epoll_fd < 0 || srv->stop_fd < 0 || srv->signal_fd < 0 || srv->listen_fd < 0) {
        log_msg(LEVEL_ERROR, "cannot create server descriptors");
        server_cleanup(srv);
        return -1;
    }

    srv->cache = cache_create(cfg, session_wake);
    if (srv->cache == NULL) {
        log_msg(LEVEL_ERROR, "cannot create cache");
        server_cleanup(srv);
        return -1;
    }
    if (epoll_register(srv->epoll_fd, srv->signal_fd, EPOLLIN, &srv->signal_token) < 0
        || epoll_register(srv->epoll_fd, srv->listen_fd, EPOLLIN | EPOLLONESHOT, &srv->listen_token) < 0) {
        cache_destroy(srv->cache);
        server_cleanup(srv);
        return -1;
    }
    return 0;
}

int server_session_count(server_t *srv)
{
    pthread_mutex_lock(&srv->sessions_mutex);
    int count = srv->session_count;
    pthread_mutex_unlock(&srv->sessions_mutex);
    return count;
}

void server_rearm_listener(server_t *srv)
{
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLONESHOT;
    ev.data.ptr = &srv->listen_token;
    if (epoll_ctl(srv->epoll_fd, EPOLL_CTL_MOD, srv->listen_fd, &ev) < 0) {
        log_msg(LEVEL_ERROR, "cannot rearm listen socket: %m");
    }
}

static void pause_accepting(server_t *srv)
{
    log_msg(LEVEL_ERROR, "out of file descriptors, accepting paused");
    atomic_store(&srv->accept_paused, 1);
    if (server_session_count(srv) == 0 && atomic_exchange(&srv->accept_paused, 0)) {
        server_rearm_listener(srv);
    }
}

static void accept_connection(server_t *srv)
{
    int fd = accept4(srv->listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (fd < 0) {
        if (errno == EMFILE || errno == ENFILE) {
            pause_accepting(srv);
            return;
        }
        if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR && errno != ECONNABORTED) {
            log_msg(LEVEL_ERROR, "sock=%d url=-: accept failed: %m", srv->listen_fd);
        }
        server_rearm_listener(srv);
        return;
    }

    log_msg(LEVEL_DEBUG, "sock=%d: client accepted", fd);
    session_start(srv, fd);
    server_rearm_listener(srv);
}

static void handle_signal(server_t *srv)
{
    if (atomic_exchange(&srv->stopping, 1) == 0) {
        log_msg(LEVEL_NOTICE, "Received shutdown signal");
    }
}

static void *worker_main(void *arg)
{
    server_t *srv = arg;
    while (!atomic_load(&srv->stopping)) {
        struct epoll_event ev;
        int count = epoll_wait(srv->epoll_fd, &ev, 1, -1);
        if (count < 0 && errno == EINTR) {
            continue;
        }
        if (count < 0) {
            log_msg(LEVEL_ERROR, "epoll_wait failed: %m");
            atomic_store(&srv->stopping, 1);
            break;
        }

        token_t *token = ev.data.ptr;
        if (token->kind == TOKEN_LISTEN) {
            accept_connection(srv);
        } else if (token->kind == TOKEN_SIGNAL) {
            handle_signal(srv);
        } else {
            session_handle((session_t *)token);
        }
    }
    return NULL;
}

static int start_workers(server_t *srv)
{
    for (int i = 0; i < srv->cfg->threads; i++) {
        int err = pthread_create(&srv->workers[i], NULL, worker_main, srv);
        if (err != 0) {
            log_msg(LEVEL_ERROR, "cannot create worker thread: %s", strerror(err));
            if (kill(getpid(), SIGTERM) < 0) {
                log_msg(LEVEL_ERROR, "cannot request shutdown: %m");
            }
            return -1;
        }
        srv->workers_started++;
    }
    return 0;
}

static void join_workers(server_t *srv)
{
    for (int i = 0; i < srv->workers_started; i++) {
        int err = pthread_join(srv->workers[i], NULL);
        if (err != 0) {
            log_msg(LEVEL_ERROR, "cannot join worker thread: %s", strerror(err));
        }
    }
}

static void stop_downloads(server_t *srv)
{
    uint64_t one = 1;
    cache_stop(srv->cache);
    if (write(srv->stop_fd, &one, sizeof(one)) < 0) {
        log_msg(LEVEL_ERROR, "cannot notify download threads: %m");
    }
    download_join_all();
}

static void server_shutdown(server_t *srv)
{
    atomic_store(&srv->stopping, 1);
    close_fd(&srv->listen_fd);
    log_msg(LEVEL_NOTICE, "Stopped accepting new connections");

    session_destroy_all(srv);
    log_msg(LEVEL_NOTICE, "All connections closed");

    stop_downloads(srv);
    cache_destroy(srv->cache);
    log_msg(LEVEL_NOTICE, "All threads have finished");

    server_cleanup(srv);
    log_msg(LEVEL_NOTICE, "Proxy finished");
}

int server_run(const config_t *cfg)
{
    server_t srv;
    if (block_signals() < 0 || server_init(&srv, cfg) < 0) {
        return 1;
    }

    log_msg(LEVEL_NOTICE, "Proxy listens on port %d, %d worker threads", cfg->port, cfg->threads);
    int status = start_workers(&srv) < 0 ? 1 : 0;
    join_workers(&srv);
    server_shutdown(&srv);
    return status;
}
