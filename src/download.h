#ifndef DOWNLOAD_H
#define DOWNLOAD_H

#include "cache.h"
#include "http.h"

int download_start(cache_t *cache, int stop_fd, entry_t *entry, const request_t *req,
                   char *payload, size_t payload_len);
void download_join_all(void);

#endif
