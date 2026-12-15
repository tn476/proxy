#ifndef CONFIG_H
#define CONFIG_H

#include <stddef.h>

#include "log.h"

typedef struct {
    int port;
    int threads;
    int ttl_seconds;
    int max_sessions;
    size_t cache_initial_size;
    size_t cache_max_size;
    log_level_t log_level;
} config_t;

typedef enum {
    CONFIG_OK,
    CONFIG_HELP,
    CONFIG_ERROR
} config_result_t;

config_result_t config_parse(config_t *cfg, int argc, char **argv);

#endif
