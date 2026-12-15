#include "cache.h"

#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "log.h"

#define BUCKET_COUNT 1024
#define WINDOW_SIZE (256 * 1024)
#define MIN_BUFFER_SIZE 4096
#define MS_PER_SEC 1000LL
#define NS_PER_MS 1000000LL

typedef enum {
    ENTRY_LOADING,
    ENTRY_COMPLETE,
    ENTRY_FAILED
} entry_state_t;

struct entry {
    char *key;
    entry_state_t state;
    int headers_ready;
    int cacheable;
    int in_map;
    int in_lru;
    int owner_gone;
    int refs;
    int error_status;
    unsigned char *buf;
    size_t base;
    size_t len;
    size_t cap;
    size_t consumed;
    struct timespec complete_time;
    struct entry *map_next;
    struct entry *lru_prev;
    struct entry *lru_next;
    waiter_t *waiters;
};

struct cache {
    pthread_mutex_t mutex;
    pthread_cond_t manager_cond;
    pthread_cond_t space_cond;
    pthread_t manager;
    entry_t *buckets[BUCKET_COUNT];
    entry_t *lru_head;
    entry_t *lru_tail;
    size_t used;
    size_t capacity;
    size_t max_size;
    int ttl_seconds;
    int stopping;
    cache_wake_fn wake;
};

static size_t hash_key(const char *key)
{
    size_t hash = 5381;
    for (const char *p = key; *p != '\0'; p++) {
        hash = hash * 33 + (unsigned char)*p;
    }
    return hash % BUCKET_COUNT;
}

static long long elapsed_ms(const struct timespec *from)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (now.tv_sec - from->tv_sec) * MS_PER_SEC + (now.tv_nsec - from->tv_nsec) / NS_PER_MS;
}

static int is_expired(const cache_t *cache, const entry_t *entry)
{
    long long ttl_ms = (long long)cache->ttl_seconds * MS_PER_SEC;
    return entry->state == ENTRY_COMPLETE && elapsed_ms(&entry->complete_time) >= ttl_ms;
}

static void lru_remove(cache_t *cache, entry_t *entry)
{
    if (!entry->in_lru) {
        return;
    }
    if (entry->lru_prev != NULL) {
        entry->lru_prev->lru_next = entry->lru_next;
    } else {
        cache->lru_head = entry->lru_next;
    }
    if (entry->lru_next != NULL) {
        entry->lru_next->lru_prev = entry->lru_prev;
    } else {
        cache->lru_tail = entry->lru_prev;
    }
    entry->lru_prev = NULL;
    entry->lru_next = NULL;
    entry->in_lru = 0;
}

static void lru_push_front(cache_t *cache, entry_t *entry)
{
    entry->lru_prev = NULL;
    entry->lru_next = cache->lru_head;
    if (cache->lru_head != NULL) {
        cache->lru_head->lru_prev = entry;
    } else {
        cache->lru_tail = entry;
    }
    cache->lru_head = entry;
    entry->in_lru = 1;
}

static entry_t *map_find(cache_t *cache, const char *key)
{
    entry_t *entry = cache->buckets[hash_key(key)];
    while (entry != NULL && strcmp(entry->key, key) != 0) {
        entry = entry->map_next;
    }
    return entry;
}

static void map_remove(cache_t *cache, entry_t *entry)
{
    if (!entry->in_map) {
        return;
    }
    entry_t **link = &cache->buckets[hash_key(entry->key)];
    while (*link != entry) {
        link = &(*link)->map_next;
    }
    *link = entry->map_next;
    entry->map_next = NULL;
    entry->in_map = 0;
    cache->used -= entry->len;
    lru_remove(cache, entry);
}

static void entry_free(entry_t *entry)
{
    free(entry->key);
    free(entry->buf);
    free(entry);
}

static entry_t *entry_create(cache_t *cache, const char *key)
{
    entry_t *entry = calloc(1, sizeof(*entry));
    if (entry == NULL) {
        return NULL;
    }
    entry->key = strdup(key);
    if (entry->key == NULL) {
        free(entry);
        return NULL;
    }

    size_t bucket = hash_key(key);
    entry->state = ENTRY_LOADING;
    entry->cacheable = 1;
    entry->in_map = 1;
    entry->map_next = cache->buckets[bucket];
    cache->buckets[bucket] = entry;
    return entry;
}

static void wake_waiters(cache_t *cache, entry_t *entry)
{
    waiter_t *waiter = entry->waiters;
    entry->waiters = NULL;
    while (waiter != NULL) {
        waiter_t *next = waiter->next;
        waiter->next = NULL;
        waiter->entry = NULL;
        waiter->queued = 0;
        cache->wake(waiter);
        waiter = next;
    }
}

static void signal_manager_if_full(cache_t *cache, const entry_t *entry)
{
    if (entry->in_map && cache->used > cache->capacity) {
        pthread_cond_signal(&cache->manager_cond);
    }
}

static void compact_buffer(entry_t *entry)
{
    if (entry->cacheable || entry->consumed <= entry->base) {
        return;
    }
    size_t drop = entry->consumed - entry->base;
    memmove(entry->buf, entry->buf + drop, entry->len - entry->consumed);
    entry->base = entry->consumed;
}

static int store_bytes(cache_t *cache, entry_t *entry, const void *data, size_t len)
{
    size_t stored = entry->len - entry->base;
    if (stored + len > entry->cap) {
        compact_buffer(entry);
        stored = entry->len - entry->base;
    }
    if (stored + len > entry->cap) {
        size_t new_cap = entry->cap * 2;
        if (new_cap < stored + len) {
            new_cap = stored + len;
        }
        if (new_cap < MIN_BUFFER_SIZE) {
            new_cap = MIN_BUFFER_SIZE;
        }
        unsigned char *grown = realloc(entry->buf, new_cap);
        if (grown == NULL) {
            return -1;
        }
        entry->buf = grown;
        entry->cap = new_cap;
    }

    memcpy(entry->buf + stored, data, len);
    entry->len += len;
    if (entry->in_map) {
        cache->used += len;
    }
    return 0;
}

static void drop_expired(cache_t *cache)
{
    entry_t *entry = cache->lru_tail;
    while (entry != NULL) {
        entry_t *prev = entry->lru_prev;
        if (is_expired(cache, entry)) {
            map_remove(cache, entry);
            if (entry->refs == 0) {
                entry_free(entry);
            }
        }
        entry = prev;
    }
}

static void grow_capacity(cache_t *cache)
{
    size_t wanted = cache->capacity * 2;
    if (wanted < cache->used) {
        wanted = cache->used;
    }
    if (wanted > cache->max_size) {
        wanted = cache->max_size;
    }
    cache->capacity = wanted;
    log_msg(LEVEL_NOTICE, "cache capacity grown to %zu bytes", cache->capacity);
}

static void evict_lru(cache_t *cache)
{
    if (cache->used > cache->capacity && cache->capacity < cache->max_size) {
        grow_capacity(cache);
    }

    entry_t *entry = cache->lru_tail;
    while (entry != NULL && cache->used > cache->capacity) {
        entry_t *prev = entry->lru_prev;
        if (entry->refs == 0) {
            log_msg(LEVEL_LOG, "cache evicts %s (%zu bytes)", entry->key, entry->len);
            map_remove(cache, entry);
            entry_free(entry);
        }
        entry = prev;
    }
}

static void *manager_main(void *arg)
{
    cache_t *cache = arg;
    pthread_mutex_lock(&cache->mutex);
    while (!cache->stopping) {
        drop_expired(cache);
        evict_lru(cache);

        struct timespec deadline;
        clock_gettime(CLOCK_MONOTONIC, &deadline);
        deadline.tv_sec += cache->ttl_seconds;
        pthread_cond_timedwait(&cache->manager_cond, &cache->mutex, &deadline);
    }
    pthread_mutex_unlock(&cache->mutex);
    return NULL;
}

static int init_sync(cache_t *cache)
{
    pthread_condattr_t attr;
    if (pthread_mutex_init(&cache->mutex, NULL) != 0) {
        return -1;
    }
    if (pthread_cond_init(&cache->space_cond, NULL) != 0) {
        pthread_mutex_destroy(&cache->mutex);
        return -1;
    }
    if (pthread_condattr_init(&attr) != 0) {
        pthread_cond_destroy(&cache->space_cond);
        pthread_mutex_destroy(&cache->mutex);
        return -1;
    }

    int failed = pthread_condattr_setclock(&attr, CLOCK_MONOTONIC) != 0
                 || pthread_cond_init(&cache->manager_cond, &attr) != 0;
    pthread_condattr_destroy(&attr);
    if (failed) {
        pthread_cond_destroy(&cache->space_cond);
        pthread_mutex_destroy(&cache->mutex);
        return -1;
    }
    return 0;
}

static void destroy_sync(cache_t *cache)
{
    pthread_cond_destroy(&cache->manager_cond);
    pthread_cond_destroy(&cache->space_cond);
    pthread_mutex_destroy(&cache->mutex);
}

cache_t *cache_create(const config_t *cfg, cache_wake_fn wake)
{
    cache_t *cache = calloc(1, sizeof(*cache));
    if (cache == NULL) {
        return NULL;
    }
    cache->capacity = cfg->cache_initial_size;
    cache->max_size = cfg->cache_max_size;
    cache->ttl_seconds = cfg->ttl_seconds;
    cache->wake = wake;

    if (init_sync(cache) < 0) {
        free(cache);
        return NULL;
    }
    int err = pthread_create(&cache->manager, NULL, manager_main, cache);
    if (err != 0) {
        log_msg(LEVEL_ERROR, "cannot start cache manager thread: %s", strerror(err));
        destroy_sync(cache);
        free(cache);
        return NULL;
    }
    return cache;
}

void cache_stop(cache_t *cache)
{
    pthread_mutex_lock(&cache->mutex);
    cache->stopping = 1;
    pthread_cond_broadcast(&cache->manager_cond);
    pthread_cond_broadcast(&cache->space_cond);
    pthread_mutex_unlock(&cache->mutex);
}

void cache_destroy(cache_t *cache)
{
    cache_stop(cache);
    int err = pthread_join(cache->manager, NULL);
    if (err != 0) {
        log_msg(LEVEL_ERROR, "cannot join cache manager thread: %s", strerror(err));
    }

    for (size_t i = 0; i < BUCKET_COUNT; i++) {
        entry_t *entry = cache->buckets[i];
        while (entry != NULL) {
            entry_t *next = entry->map_next;
            entry_free(entry);
            entry = next;
        }
    }
    destroy_sync(cache);
    free(cache);
}

entry_t *cache_acquire(cache_t *cache, const char *key, int *created)
{
    pthread_mutex_lock(&cache->mutex);
    entry_t *entry = map_find(cache, key);
    if (entry != NULL && is_expired(cache, entry)) {
        map_remove(cache, entry);
        if (entry->refs == 0) {
            entry_free(entry);
        }
        entry = NULL;
    }

    *created = 0;
    if (entry == NULL) {
        entry = entry_create(cache, key);
        if (entry != NULL) {
            entry->refs = 1;
            *created = 1;
        }
    }
    if (entry != NULL) {
        entry->refs++;
        if (entry->in_lru) {
            lru_remove(cache, entry);
            lru_push_front(cache, entry);
        }
    }
    pthread_mutex_unlock(&cache->mutex);
    return entry;
}

entry_t *cache_create_private(cache_t *cache, const char *key)
{
    (void)cache;
    entry_t *entry = calloc(1, sizeof(*entry));
    if (entry == NULL) {
        return NULL;
    }
    entry->key = strdup(key);
    if (entry->key == NULL) {
        free(entry);
        return NULL;
    }
    entry->state = ENTRY_LOADING;
    entry->refs = 2;
    return entry;
}

void cache_release(cache_t *cache, entry_t *entry, int is_owner)
{
    pthread_mutex_lock(&cache->mutex);
    if (is_owner) {
        entry->owner_gone = 1;
        pthread_cond_broadcast(&cache->space_cond);
    }
    entry->refs--;
    if (entry->refs == 0 && !entry->in_map) {
        entry_free(entry);
    }
    pthread_mutex_unlock(&cache->mutex);
}

const char *cache_entry_key(const entry_t *entry)
{
    return entry->key;
}

size_t cache_max_size(const cache_t *cache)
{
    return cache->max_size;
}

static cache_read_t queue_waiter(entry_t *entry, waiter_t *waiter)
{
    waiter->entry = entry;
    waiter->queued = 1;
    waiter->next = entry->waiters;
    entry->waiters = waiter;
    return CACHE_WAIT;
}

static cache_read_t read_locked(cache_t *cache, entry_t *entry, int is_owner, size_t pos,
                                void *dst, size_t cap, size_t *got, int *status, waiter_t *waiter)
{
    *got = 0;
    if (!entry->headers_ready) {
        if (entry->state == ENTRY_FAILED) {
            *status = entry->error_status;
            return CACHE_ERROR;
        }
        return queue_waiter(entry, waiter);
    }
    if (!entry->cacheable && !is_owner) {
        return pos == 0 ? CACHE_RETRY : CACHE_ABORT;
    }

    if (pos < entry->len) {
        size_t chunk = entry->len - pos;
        if (chunk > cap) {
            chunk = cap;
        }
        memcpy(dst, entry->buf + (pos - entry->base), chunk);
        *got = chunk;
        if (!entry->cacheable) {
            entry->consumed = pos + chunk;
            pthread_cond_broadcast(&cache->space_cond);
        }
        return CACHE_DATA;
    }

    if (entry->state == ENTRY_COMPLETE) {
        return CACHE_EOF;
    }
    if (entry->state == ENTRY_FAILED) {
        return CACHE_ABORT;
    }
    return queue_waiter(entry, waiter);
}

cache_read_t cache_read(cache_t *cache, entry_t *entry, int is_owner, size_t pos,
                        void *dst, size_t cap, size_t *got, int *status, waiter_t *waiter)
{
    pthread_mutex_lock(&cache->mutex);
    cache_read_t result = read_locked(cache, entry, is_owner, pos, dst, cap, got, status, waiter);
    pthread_mutex_unlock(&cache->mutex);
    return result;
}

void cache_cancel_wait(cache_t *cache, waiter_t *waiter)
{
    pthread_mutex_lock(&cache->mutex);
    if (waiter->queued) {
        waiter_t **link = &waiter->entry->waiters;
        while (*link != waiter) {
            link = &(*link)->next;
        }
        *link = waiter->next;
        waiter->next = NULL;
        waiter->entry = NULL;
        waiter->queued = 0;
    }
    pthread_mutex_unlock(&cache->mutex);
}

int cache_set_headers(cache_t *cache, entry_t *entry, const char *head, size_t len, int cacheable)
{
    pthread_mutex_lock(&cache->mutex);
    if (cache->stopping) {
        pthread_mutex_unlock(&cache->mutex);
        return 1;
    }

    entry->cacheable = cacheable;
    if (!cacheable) {
        map_remove(cache, entry);
    }
    if (store_bytes(cache, entry, head, len) < 0) {
        pthread_mutex_unlock(&cache->mutex);
        return -1;
    }
    entry->headers_ready = 1;
    int abandon = !cacheable && entry->owner_gone;
    signal_manager_if_full(cache, entry);
    wake_waiters(cache, entry);
    pthread_mutex_unlock(&cache->mutex);
    return abandon ? 1 : 0;
}

static int must_wait_for_reader(const cache_t *cache, const entry_t *entry)
{
    return !entry->cacheable && !cache->stopping && !entry->owner_gone
           && entry->len - entry->consumed >= WINDOW_SIZE;
}

int cache_append(cache_t *cache, entry_t *entry, const void *data, size_t len)
{
    pthread_mutex_lock(&cache->mutex);
    if (entry->cacheable && entry->len + len > cache->max_size) {
        log_msg(LEVEL_NOTICE, "%s is larger than cache max size, passing through", entry->key);
        entry->cacheable = 0;
        entry->consumed = 0;
        map_remove(cache, entry);
        wake_waiters(cache, entry);
    }

    while (must_wait_for_reader(cache, entry)) {
        pthread_cond_wait(&cache->space_cond, &cache->mutex);
    }
    if (cache->stopping || (!entry->cacheable && entry->owner_gone)) {
        pthread_mutex_unlock(&cache->mutex);
        return 1;
    }
    if (store_bytes(cache, entry, data, len) < 0) {
        pthread_mutex_unlock(&cache->mutex);
        return -1;
    }

    signal_manager_if_full(cache, entry);
    wake_waiters(cache, entry);
    pthread_mutex_unlock(&cache->mutex);
    return 0;
}

void cache_finish(cache_t *cache, entry_t *entry)
{
    pthread_mutex_lock(&cache->mutex);
    entry->state = ENTRY_COMPLETE;
    clock_gettime(CLOCK_MONOTONIC, &entry->complete_time);
    if (entry->in_map) {
        lru_push_front(cache, entry);
    }
    signal_manager_if_full(cache, entry);
    wake_waiters(cache, entry);
    pthread_mutex_unlock(&cache->mutex);
}

void cache_fail(cache_t *cache, entry_t *entry, int status)
{
    pthread_mutex_lock(&cache->mutex);
    entry->state = ENTRY_FAILED;
    entry->error_status = entry->headers_ready ? 0 : status;
    map_remove(cache, entry);
    wake_waiters(cache, entry);
    pthread_mutex_unlock(&cache->mutex);
}
