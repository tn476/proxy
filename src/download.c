#include "download.h"

#include <errno.h>
#include <netdb.h>
#include <poll.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "log.h"

#define IO_TIMEOUT_MS 10000
#define HEAD_MAX 65536
#define CHUNK_SIZE 16384

typedef struct download {
    pthread_t thread;
    struct download *next;
    int finished;
    cache_t *cache;
    int stop_fd;
    entry_t *entry;
    request_t req;
    char *payload;
    size_t payload_len;
} download_t;

static pthread_mutex_t list_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t finished_cond = PTHREAD_COND_INITIALIZER;
static download_t *active_list = NULL;

static int fail_with(const download_t *job, int fd, int status, const char *what)
{
    log_msg(LEVEL_WARN, "sock=%d url=%s: %s", fd, cache_entry_key(job->entry), what);
    return status;
}

static int fail_errno(const download_t *job, int fd, int status, const char *what)
{
    log_msg(LEVEL_WARN, "sock=%d url=%s: %s: %m", fd, cache_entry_key(job->entry), what);
    return status;
}

static void close_socket(int fd)
{
    if (close(fd) < 0) {
        log_msg(LEVEL_WARN, "sock=%d: close failed: %m", fd);
    }
}

static int wait_fd(int fd, short events, int stop_fd)
{
    struct pollfd fds[2];
    fds[0].fd = fd;
    fds[0].events = events;
    fds[0].revents = 0;
    fds[1].fd = stop_fd;
    fds[1].events = POLLIN;
    fds[1].revents = 0;

    for (;;) {
        int ready = poll(fds, 2, IO_TIMEOUT_MS);
        if (ready < 0 && errno == EINTR) {
            continue;
        }
        if (ready < 0) {
            return -1;
        }
        if (ready == 0) {
            return 0;
        }
        return fds[1].revents != 0 ? -1 : 1;
    }
}

static int connect_one(const download_t *job, const struct addrinfo *ai, int *status)
{
    int fd = socket(ai->ai_family, ai->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, ai->ai_protocol);
    if (fd < 0) {
        *status = fail_errno(job, -1, 500, "cannot create socket");
        return -1;
    }

    if (connect(fd, ai->ai_addr, ai->ai_addrlen) < 0 && errno != EINPROGRESS) {
        *status = fail_errno(job, fd, 502, "connect to target failed");
        close_socket(fd);
        return -1;
    }

    int ready = wait_fd(fd, POLLOUT, job->stop_fd);
    if (ready <= 0) {
        *status = ready == 0 ? fail_with(job, fd, 504, "timeout while connecting to target")
                             : fail_with(job, fd, 500, "connect interrupted");
        close_socket(fd);
        return -1;
    }

    int err = 0;
    socklen_t size = sizeof(err);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &size) < 0) {
        *status = fail_errno(job, fd, 500, "getsockopt failed");
        close_socket(fd);
        return -1;
    }
    if (err != 0) {
        errno = err;
        *status = fail_errno(job, fd, err == ETIMEDOUT ? 504 : 502, "target refused connection");
        close_socket(fd);
        return -1;
    }
    return fd;
}

static int upstream_connect(const download_t *job, int *status)
{
    struct addrinfo hints;
    struct addrinfo *list = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    int rc = getaddrinfo(job->req.host, job->req.port, &hints, &list);
    if (rc != 0) {
        log_msg(LEVEL_WARN, "sock=-1 url=%s: cannot resolve %s: %s", cache_entry_key(job->entry),
                job->req.host, gai_strerror(rc));
        *status = 502;
        return -1;
    }

    int fd = -1;
    *status = 502;
    for (const struct addrinfo *ai = list; ai != NULL && fd < 0; ai = ai->ai_next) {
        fd = connect_one(job, ai, status);
    }
    freeaddrinfo(list);
    return fd;
}

static int send_request(const download_t *job, int fd)
{
    size_t sent = 0;
    while (sent < job->payload_len) {
        ssize_t n = send(fd, job->payload + sent, job->payload_len - sent, MSG_NOSIGNAL);
        if (n > 0) {
            sent += (size_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            int ready = wait_fd(fd, POLLOUT, job->stop_fd);
            if (ready == 0) {
                return fail_with(job, fd, 504, "timeout while sending request to target");
            }
            if (ready < 0) {
                return fail_with(job, fd, 500, "sending request interrupted");
            }
        } else {
            return fail_errno(job, fd, 502, "cannot send request to target");
        }
    }
    return 0;
}

static int read_head(const download_t *job, int fd, char *buf, size_t *got, size_t *head_end)
{
    *got = 0;
    for (;;) {
        ssize_t end = http_find_header_end(buf, *got);
        if (end >= 0) {
            *head_end = (size_t)end;
            return 0;
        }
        if (*got == HEAD_MAX) {
            return fail_with(job, fd, 502, "response headers of target are too large");
        }

        int ready = wait_fd(fd, POLLIN, job->stop_fd);
        if (ready == 0) {
            return fail_with(job, fd, 504, "timeout while reading response headers");
        }
        if (ready < 0) {
            return fail_with(job, fd, 500, "reading headers interrupted");
        }

        ssize_t n = recv(fd, buf + *got, HEAD_MAX - *got, 0);
        if (n > 0) {
            *got += (size_t)n;
        } else if (n == 0) {
            return fail_with(job, fd, 502, "target closed connection before headers");
        } else if (errno != EAGAIN && errno != EINTR) {
            return fail_errno(job, fd, errno == ECONNRESET ? 502 : 500, "cannot read response headers");
        }
    }
}

static int publish_head(const download_t *job, int fd, const char *head, size_t head_len,
                        long long *length)
{
    char *rewritten = NULL;
    size_t rewritten_len = 0;
    int code = 0;
    int rc = http_rewrite_response_head(head, head_len, &rewritten, &rewritten_len, &code, length);
    if (rc == -1) {
        return fail_with(job, fd, 502, "target returned an invalid HTTP response");
    }
    if (rc == -2) {
        return fail_with(job, fd, 500, "out of memory while handling response");
    }

    size_t max_size = cache_max_size(job->cache);
    int is_get = strcmp(job->req.method, "GET") == 0;
    int cacheable = is_get && code == 200 && (*length < 0 || (unsigned long long)*length + rewritten_len <= max_size);
    int result = cache_set_headers(job->cache, job->entry, rewritten, rewritten_len, cacheable);
    free(rewritten);

    if (result < 0) {
        return fail_with(job, fd, 500, "out of memory while storing response");
    }
    if (result > 0) {
        return fail_with(job, fd, 500, "download abandoned");
    }
    log_msg(LEVEL_LOG, "sock=%d url=%s: status %d, %s", fd, cache_entry_key(job->entry), code,
            cacheable ? "caching" : "passing through");
    return 0;
}

static int store_body(const download_t *job, int fd, const char *data, size_t len,
                      long long length, long long *received)
{
    if (length >= 0 && *received + (long long)len > length) {
        len = (size_t)(length - *received);
    }
    if (len == 0) {
        return 0;
    }

    int result = cache_append(job->cache, job->entry, data, len);
    if (result != 0) {
        return fail_with(job, fd, 500, result > 0 ? "download abandoned" : "out of memory while storing body");
    }
    *received += (long long)len;
    return 0;
}

static int relay_body(const download_t *job, int fd, const char *first, size_t first_len,
                      long long length)
{
    long long received = 0;
    int status = store_body(job, fd, first, first_len, length, &received);
    char chunk[CHUNK_SIZE];

    while (status == 0 && (length < 0 || received < length)) {
        int ready = wait_fd(fd, POLLIN, job->stop_fd);
        if (ready == 0) {
            return fail_with(job, fd, 504, "timeout while reading body");
        }
        if (ready < 0) {
            return fail_with(job, fd, 500, "reading body interrupted");
        }

        ssize_t n = recv(fd, chunk, sizeof(chunk), 0);
        if (n > 0) {
            status = store_body(job, fd, chunk, (size_t)n, length, &received);
        } else if (n == 0) {
            return length >= 0 ? fail_with(job, fd, 502, "target closed connection before full body") : 0;
        } else if (errno != EAGAIN && errno != EINTR) {
            return fail_errno(job, fd, errno == ECONNRESET ? 502 : 500, "cannot read body");
        }
    }
    return status;
}

static int fetch(const download_t *job, int fd)
{
    int status = send_request(job, fd);
    if (status != 0) {
        return status;
    }

    char head[HEAD_MAX];
    size_t got = 0;
    size_t head_end = 0;
    status = read_head(job, fd, head, &got, &head_end);
    if (status != 0) {
        return status;
    }

    long long length = -1;
    status = publish_head(job, fd, head, head_end, &length);
    if (status != 0) {
        return status;
    }
    return relay_body(job, fd, head + head_end, got - head_end, length);
}

static void run_download(const download_t *job)
{
    int status = 0;
    int fd = upstream_connect(job, &status);
    if (fd < 0) {
        cache_fail(job->cache, job->entry, status);
        return;
    }

    status = fetch(job, fd);
    close_socket(fd);
    if (status == 0) {
        cache_finish(job->cache, job->entry);
    } else {
        cache_fail(job->cache, job->entry, status);
    }
}

static void mark_finished(download_t *job)
{
    pthread_mutex_lock(&list_mutex);
    job->finished = 1;
    pthread_cond_broadcast(&finished_cond);
    pthread_mutex_unlock(&list_mutex);
}

static void *download_main(void *arg)
{
    download_t *job = arg;
    run_download(job);
    cache_release(job->cache, job->entry, 0);
    free(job->payload);
    mark_finished(job);
    return NULL;
}

static void reap_finished_locked(void)
{
    download_t **link = &active_list;
    while (*link != NULL) {
        download_t *job = *link;
        if (job->finished) {
            *link = job->next;
            int err = pthread_join(job->thread, NULL);
            if (err != 0) {
                log_msg(LEVEL_ERROR, "cannot join download thread: %s", strerror(err));
            }
            free(job);
        } else {
            link = &job->next;
        }
    }
}

static int fail_start(cache_t *cache, entry_t *entry, char *payload, const char *what)
{
    free(payload);
    log_msg(LEVEL_ERROR, "sock=-1 url=%s: %s", cache_entry_key(entry), what);
    cache_fail(cache, entry, 500);
    cache_release(cache, entry, 0);
    return -1;
}

int download_start(cache_t *cache, int stop_fd, entry_t *entry, const request_t *req,
                   char *payload, size_t payload_len)
{
    if (payload == NULL) {
        return fail_start(cache, entry, payload, "cannot build request for target");
    }

    pthread_mutex_lock(&list_mutex);
    reap_finished_locked();
    pthread_mutex_unlock(&list_mutex);

    download_t *job = calloc(1, sizeof(*job));
    if (job == NULL) {
        return fail_start(cache, entry, payload, "cannot allocate download job");
    }
    job->cache = cache;
    job->stop_fd = stop_fd;
    job->entry = entry;
    job->req = *req;
    job->payload = payload;
    job->payload_len = payload_len;

    int err = pthread_create(&job->thread, NULL, download_main, job);
    if (err != 0) {
        free(job);
        return fail_start(cache, entry, payload, "cannot create download thread");
    }

    pthread_mutex_lock(&list_mutex);
    job->next = active_list;
    active_list = job;
    pthread_mutex_unlock(&list_mutex);
    return 0;
}

void download_join_all(void)
{
    pthread_mutex_lock(&list_mutex);
    reap_finished_locked();
    while (active_list != NULL) {
        pthread_cond_wait(&finished_cond, &list_mutex);
        reap_finished_locked();
    }
    pthread_mutex_unlock(&list_mutex);
}
