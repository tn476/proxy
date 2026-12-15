#include "session.h"

#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include "download.h"
#include "http.h"
#include "log.h"

#define OUT_SIZE 16384
#define ROUNDS_PER_TURN 16
#define KEY_MAX (HOST_MAX + 8 + TARGET_MAX)

typedef enum {
    SESSION_READ_REQUEST,
    SESSION_READ_BODY,
    SESSION_STREAM
} session_state_t;

struct session {
    token_t token;
    waiter_t waiter;
    pthread_mutex_t lock;
    server_t *srv;
    session_t *prev;
    session_t *next;
    int fd;
    int dead;
    session_state_t state;
    char in[HEADER_MAX];
    size_t in_len;
    size_t head_len;
    char *body;
    size_t body_len;
    size_t body_need;
    char out[OUT_SIZE];
    size_t out_off;
    size_t out_len;
    request_t req;
    char key[KEY_MAX];
    entry_t *entry;
    int owner;
    size_t pos;
    int close_after;
};

static const char *session_url(const session_t *s)
{
    return s->key[0] != '\0' ? s->key : "-";
}

static int session_register(session_t *s)
{
    server_t *srv = s->srv;
    int registered = 0;

    pthread_mutex_lock(&srv->sessions_mutex);
    if (srv->session_count < srv->cfg->max_sessions) {
        s->next = srv->sessions;
        if (srv->sessions != NULL) {
            srv->sessions->prev = s;
        }
        srv->sessions = s;
        srv->session_count++;
        registered = 1;
    }
    pthread_mutex_unlock(&srv->sessions_mutex);
    return registered;
}

static void session_unregister(session_t *s)
{
    server_t *srv = s->srv;

    pthread_mutex_lock(&srv->sessions_mutex);
    if (s->prev != NULL) {
        s->prev->next = s->next;
    } else {
        srv->sessions = s->next;
    }
    if (s->next != NULL) {
        s->next->prev = s->prev;
    }
    srv->session_count--;
    pthread_mutex_unlock(&srv->sessions_mutex);
}

static void session_destroy(session_t *s)
{
    server_t *srv = s->srv;

    cache_cancel_wait(srv->cache, &s->waiter);
    if (s->entry != NULL) {
        cache_release(srv->cache, s->entry, s->owner);
    }
    session_unregister(s);
    log_msg(LEVEL_DEBUG, "sock=%d url=%s: session closed", s->fd, session_url(s));
    if (close(s->fd) < 0) {
        log_msg(LEVEL_WARN, "sock=%d: close failed: %m", s->fd);
    }
    pthread_mutex_destroy(&s->lock);
    free(s->body);
    free(s);

    if (atomic_exchange(&srv->accept_paused, 0) && !atomic_load(&srv->stopping)) {
        server_rearm_listener(srv);
    }
}

void session_reject(int fd, int status)
{
    char reply[512];
    size_t len = http_build_error(reply, sizeof(reply), status);
    if (len > 0 && send(fd, reply, len, MSG_NOSIGNAL) < 0) {
        log_msg(LEVEL_DEBUG, "sock=%d: cannot send %d reply: %m", fd, status);
    }
    if (close(fd) < 0) {
        log_msg(LEVEL_WARN, "sock=%d: close failed: %m", fd);
    }
}

int session_start(server_t *srv, int fd)
{
    session_t *s = calloc(1, sizeof(*s));
    if (s == NULL) {
        log_msg(LEVEL_ERROR, "sock=%d url=-: cannot allocate session", fd);
        session_reject(fd, 500);
        return -1;
    }
    if (pthread_mutex_init(&s->lock, NULL) != 0) {
        log_msg(LEVEL_ERROR, "sock=%d url=-: cannot create session lock", fd);
        free(s);
        session_reject(fd, 500);
        return -1;
    }

    s->token.kind = TOKEN_SESSION;
    s->srv = srv;
    s->fd = fd;
    s->state = SESSION_READ_REQUEST;

    if (!session_register(s)) {
        log_msg(LEVEL_WARN, "sock=%d url=-: too many sessions, answering 503", fd);
        pthread_mutex_destroy(&s->lock);
        free(s);
        session_reject(fd, 503);
        return -1;
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLONESHOT;
    ev.data.ptr = s;
    if (epoll_ctl(srv->epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) {
        log_msg(LEVEL_ERROR, "sock=%d url=-: epoll_ctl add failed: %m", fd);
        session_destroy(s);
        return -1;
    }
    return 0;
}

void session_wake(waiter_t *waiter)
{
    session_t *s = (session_t *)((char *)waiter - offsetof(session_t, waiter));
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLOUT | EPOLLONESHOT;
    ev.data.ptr = s;
    if (epoll_ctl(s->srv->epoll_fd, EPOLL_CTL_MOD, s->fd, &ev) < 0) {
        log_msg(LEVEL_ERROR, "sock=%d: cannot wake session: %m", s->fd);
    }
}

static void session_arm(session_t *s, uint32_t events)
{
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = events | EPOLLONESHOT;
    ev.data.ptr = s;
    if (epoll_ctl(s->srv->epoll_fd, EPOLL_CTL_MOD, s->fd, &ev) < 0) {
        log_msg(LEVEL_ERROR, "sock=%d url=%s: epoll_ctl mod failed: %m", s->fd, session_url(s));
        s->dead = 1;
    }
}

static void session_release_entry(session_t *s)
{
    if (s->entry != NULL) {
        cache_release(s->srv->cache, s->entry, s->owner);
        s->entry = NULL;
    }
}

static void session_set_error(session_t *s, int status, const char *what)
{
    log_msg(LEVEL_WARN, "sock=%d url=%s: %s, answering %d", s->fd, session_url(s), what, status);
    session_release_entry(s);
    s->out_off = 0;
    s->out_len = http_build_error(s->out, OUT_SIZE, status);
    s->close_after = 1;
    s->state = SESSION_STREAM;
}

static void session_begin_lookup(session_t *s)
{
    server_t *srv = s->srv;
    int created = 0;

    s->entry = cache_acquire(srv->cache, s->key, &created);
    if (s->entry == NULL) {
        session_set_error(s, 500, "cannot allocate cache entry");
        return;
    }
    s->owner = created;
    s->pos = 0;

    if (!created) {
        log_msg(LEVEL_LOG, "sock=%d url=%s: cache hit", s->fd, s->key);
        return;
    }
    log_msg(LEVEL_LOG, "sock=%d url=%s: cache miss, starting download", s->fd, s->key);
    size_t payload_len = 0;
    char *payload = http_build_upstream_request(&s->req, NULL, 0, NULL, 0, &payload_len);
    if (download_start(srv->cache, srv->stop_fd, s->entry, &s->req, payload, payload_len) < 0) {
        log_msg(LEVEL_DEBUG, "sock=%d url=%s: download was not started", s->fd, s->key);
    }
}

static void session_begin_private(session_t *s)
{
    server_t *srv = s->srv;
    size_t payload_len = 0;
    char *payload = http_build_upstream_request(&s->req, s->in, s->head_len, s->body, s->body_len,
                                                &payload_len);
    free(s->body);
    s->body = NULL;

    s->entry = cache_create_private(srv->cache, s->key);
    if (s->entry == NULL) {
        free(payload);
        session_set_error(s, 500, "cannot allocate entry");
        return;
    }
    s->owner = 1;
    s->pos = 0;
    s->state = SESSION_STREAM;
    log_msg(LEVEL_LOG, "sock=%d url=%s: %s request, not cached", s->fd, s->key, s->req.method);
    if (download_start(srv->cache, srv->stop_fd, s->entry, &s->req, payload, payload_len) < 0) {
        log_msg(LEVEL_DEBUG, "sock=%d url=%s: download was not started", s->fd, s->key);
    }
}

static int session_flush(session_t *s)
{
    while (s->out_off < s->out_len) {
        ssize_t n = send(s->fd, s->out + s->out_off, s->out_len - s->out_off, MSG_NOSIGNAL);
        if (n > 0) {
            s->out_off += (size_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return 0;
        } else {
            log_msg(LEVEL_WARN, "sock=%d url=%s: cannot send to client: %m", s->fd, session_url(s));
            return -1;
        }
    }
    s->out_off = 0;
    s->out_len = 0;
    return 1;
}

static int session_fill(session_t *s)
{
    size_t got = 0;
    int status = 0;
    cache_read_t result = cache_read(s->srv->cache, s->entry, s->owner, s->pos, s->out, OUT_SIZE,
                                     &got, &status, &s->waiter);
    switch (result) {
    case CACHE_DATA:
        s->out_off = 0;
        s->out_len = got;
        s->pos += got;
        return 1;
    case CACHE_WAIT:
        return 0;
    case CACHE_EOF:
        log_msg(LEVEL_LOG, "sock=%d url=%s: response sent, %zu bytes", s->fd, s->key, s->pos);
        s->close_after = 1;
        return 1;
    case CACHE_ERROR:
        session_set_error(s, status, "target server failed");
        return 1;
    case CACHE_RETRY:
        session_release_entry(s);
        session_begin_lookup(s);
        return 1;
    default:
        log_msg(LEVEL_WARN, "sock=%d url=%s: response was interrupted", s->fd, s->key);
        s->dead = 1;
        return -1;
    }
}

static void session_stream(session_t *s)
{
    for (int round = 0; round < ROUNDS_PER_TURN; round++) {
        int flushed = session_flush(s);
        if (flushed < 0) {
            s->dead = 1;
            return;
        }
        if (flushed == 0) {
            session_arm(s, EPOLLOUT);
            return;
        }
        if (s->close_after) {
            s->dead = 1;
            return;
        }
        if (session_fill(s) <= 0) {
            return;
        }
    }
    session_arm(s, EPOLLOUT);
}

static int session_prepare_body(session_t *s, size_t head_len)
{
    if (s->req.chunked) {
        session_set_error(s, 501, "chunked request body is not supported");
        return -1;
    }
    long long need = s->req.content_length < 0 ? 0 : s->req.content_length;
    if (need > BODY_MAX) {
        session_set_error(s, 413, "request body is too large");
        return -1;
    }

    s->head_len = head_len;
    s->body_need = (size_t)need;
    if (need > 0) {
        s->body = malloc(s->body_need);
        if (s->body == NULL) {
            session_set_error(s, 500, "cannot allocate request body");
            return -1;
        }
    }

    size_t leftover = s->in_len - head_len;
    if (leftover > s->body_need) {
        leftover = s->body_need;
    }
    if (leftover > 0) {
        memcpy(s->body, s->in + head_len, leftover);
    }
    s->body_len = leftover;
    s->state = SESSION_READ_BODY;
    return 0;
}

static void session_process_request(session_t *s, size_t head_len)
{
    if (http_parse_request(s->in, head_len, &s->req) < 0) {
        session_set_error(s, 400, "malformed request");
        return;
    }
    if (!http_method_supported(s->req.method)) {
        session_set_error(s, 501, "unsupported method");
        return;
    }

    int written = snprintf(s->key, sizeof(s->key), "%s:%s%s", s->req.host, s->req.port, s->req.path);
    if (written < 0 || (size_t)written >= sizeof(s->key)) {
        s->key[0] = '\0';
        session_set_error(s, 400, "url is too long");
        return;
    }
    if (strcmp(s->req.method, "GET") != 0) {
        session_prepare_body(s, head_len);
        return;
    }
    s->state = SESSION_STREAM;
    session_begin_lookup(s);
}

static void session_read_body(session_t *s)
{
    while (s->body_len < s->body_need) {
        ssize_t n = recv(s->fd, s->body + s->body_len, s->body_need - s->body_len, 0);
        if (n > 0) {
            s->body_len += (size_t)n;
        } else if (n == 0) {
            log_msg(LEVEL_WARN, "sock=%d url=%s: client closed connection during body", s->fd,
                    session_url(s));
            s->dead = 1;
            return;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            session_arm(s, EPOLLIN);
            return;
        } else if (errno != EINTR) {
            log_msg(LEVEL_WARN, "sock=%d url=%s: cannot read body: %m", s->fd, session_url(s));
            s->dead = 1;
            return;
        }
    }
    session_begin_private(s);
    session_stream(s);
}

static void session_after_head(session_t *s)
{
    if (s->state == SESSION_READ_BODY) {
        session_read_body(s);
    } else {
        session_stream(s);
    }
}

static void session_read_request(session_t *s)
{
    for (;;) {
        ssize_t n = recv(s->fd, s->in + s->in_len, sizeof(s->in) - s->in_len, 0);
        if (n > 0) {
            s->in_len += (size_t)n;
            ssize_t end = http_find_header_end(s->in, s->in_len);
            if (end >= 0) {
                session_process_request(s, (size_t)end);
                session_after_head(s);
                return;
            }
            if (s->in_len == sizeof(s->in)) {
                session_set_error(s, 400, "request headers are too large");
                session_stream(s);
                return;
            }
        } else if (n == 0) {
            log_msg(LEVEL_LOG, "sock=%d url=-: client closed connection", s->fd);
            s->dead = 1;
            return;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            session_arm(s, EPOLLIN);
            return;
        } else if (errno != EINTR) {
            log_msg(LEVEL_WARN, "sock=%d url=-: cannot read request: %m", s->fd);
            s->dead = 1;
            return;
        }
    }
}

void session_handle(session_t *s)
{
    pthread_mutex_lock(&s->lock);
    if (s->state == SESSION_READ_REQUEST) {
        session_read_request(s);
    } else if (s->state == SESSION_READ_BODY) {
        session_read_body(s);
    } else {
        session_stream(s);
    }
    int dead = s->dead;
    pthread_mutex_unlock(&s->lock);

    if (dead) {
        session_destroy(s);
    }
}

void session_destroy_all(server_t *srv)
{
    for (;;) {
        pthread_mutex_lock(&srv->sessions_mutex);
        session_t *s = srv->sessions;
        pthread_mutex_unlock(&srv->sessions_mutex);
        if (s == NULL) {
            return;
        }
        session_destroy(s);
    }
}
