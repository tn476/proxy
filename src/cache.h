#ifndef CACHE_H
#define CACHE_H

#include <stddef.h>

#include "config.h"

typedef struct cache cache_t;
typedef struct entry entry_t;

typedef struct waiter {
    struct waiter *next;
    struct entry *entry;
    int queued;
} waiter_t;

typedef void (*cache_wake_fn)(waiter_t *waiter);

typedef enum {
    CACHE_DATA,
    CACHE_WAIT,
    CACHE_EOF,
    CACHE_ERROR,
    CACHE_RETRY,
    CACHE_ABORT
} cache_read_t;

cache_t *cache_create(const config_t *cfg, cache_wake_fn wake);
void cache_stop(cache_t *cache);
void cache_destroy(cache_t *cache);

entry_t *cache_acquire(cache_t *cache, const char *key, int *created);
entry_t *cache_create_private(cache_t *cache, const char *key);
void cache_release(cache_t *cache, entry_t *entry, int is_owner);
const char *cache_entry_key(const entry_t *entry);
size_t cache_max_size(const cache_t *cache);

cache_read_t cache_read(cache_t *cache, entry_t *entry, int is_owner, size_t pos,
                        void *dst, size_t cap, size_t *got, int *status, waiter_t *waiter);
void cache_cancel_wait(cache_t *cache, waiter_t *waiter);

int cache_set_headers(cache_t *cache, entry_t *entry, const char *head, size_t len, int cacheable);
int cache_append(cache_t *cache, entry_t *entry, const void *data, size_t len);
void cache_finish(cache_t *cache, entry_t *entry);
void cache_fail(cache_t *cache, entry_t *entry, int status);

#endif
