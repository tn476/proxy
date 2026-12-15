#include "config.h"

#include <ctype.h>
#include <errno.h>
#include <getopt.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

#define DEFAULT_PORT 8080
#define DEFAULT_THREADS 4
#define DEFAULT_TTL 5
#define DEFAULT_SESSIONS 1024
#define DEFAULT_INITIAL_SIZE (1024UL * 1024UL)
#define DEFAULT_MAX_SIZE (10UL * 1024UL * 1024UL)

enum {
    OPT_CACHE_INITIAL = 256,
    OPT_CACHE_MAX,
    OPT_CACHE_TTL,
    OPT_MAX_SESSIONS,
    OPT_LOG_LEVEL
};

static const struct option long_options[] = {
    {"port", required_argument, NULL, 'p'},
    {"max-client-threads", required_argument, NULL, 't'},
    {"help", no_argument, NULL, 'h'},
    {"cache-initial-size", required_argument, NULL, OPT_CACHE_INITIAL},
    {"cache-max-size", required_argument, NULL, OPT_CACHE_MAX},
    {"cache-ttl", required_argument, NULL, OPT_CACHE_TTL},
    {"max-sessions", required_argument, NULL, OPT_MAX_SESSIONS},
    {"log-level", required_argument, NULL, OPT_LOG_LEVEL},
    {NULL, 0, NULL, 0}
};

static void print_usage(const char *program)
{
    printf("Usage: %s [options]\n"
           "  -p, --port N               listen port (default 8080)\n"
           "  -t, --max-client-threads N worker threads (default 4)\n"
           "  -h, --help                 show this message\n"
           "      --cache-initial-size S initial cache size, suffixes K/M/G (default 1M)\n"
           "      --cache-max-size S     max cache size, suffixes K/M/G (default 10M)\n"
           "      --cache-ttl N          cache entry lifetime in seconds (default 5)\n"
           "      --max-sessions N       max simultaneous sessions, more get 503 (default 1024)\n"
           "      --log-level L          ERROR, WARN, NOTICE, LOG or DEBUG (default LOG)\n",
           program);
}

static int parse_int(const char *text, int min, int max, int *out)
{
    char *end = NULL;
    errno = 0;
    long value = strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value < min || value > max) {
        return -1;
    }
    *out = (int)value;
    return 0;
}

static int parse_factor(char suffix, unsigned long long *factor)
{
    switch (toupper((unsigned char)suffix)) {
    case 'K':
        *factor = 1024ULL;
        return 0;
    case 'M':
        *factor = 1024ULL * 1024ULL;
        return 0;
    case 'G':
        *factor = 1024ULL * 1024ULL * 1024ULL;
        return 0;
    default:
        return -1;
    }
}

static int parse_size(const char *text, size_t *out)
{
    if (!isdigit((unsigned char)text[0])) {
        return -1;
    }

    char *end = NULL;
    errno = 0;
    unsigned long long value = strtoull(text, &end, 10);
    if (errno != 0 || end == text) {
        return -1;
    }

    unsigned long long factor = 1;
    if (*end != '\0') {
        if (parse_factor(*end, &factor) < 0 || end[1] != '\0') {
            return -1;
        }
    }
    if (value == 0 || value > SIZE_MAX / factor) {
        return -1;
    }
    *out = (size_t)(value * factor);
    return 0;
}

static int apply_option(config_t *cfg, int option, const char *arg)
{
    switch (option) {
    case 'p':
        return parse_int(arg, 1, 65535, &cfg->port);
    case 't':
        return parse_int(arg, 1, 1024, &cfg->threads);
    case OPT_CACHE_INITIAL:
        return parse_size(arg, &cfg->cache_initial_size);
    case OPT_CACHE_MAX:
        return parse_size(arg, &cfg->cache_max_size);
    case OPT_CACHE_TTL:
        return parse_int(arg, 1, 86400, &cfg->ttl_seconds);
    case OPT_MAX_SESSIONS:
        return parse_int(arg, 1, 1000000, &cfg->max_sessions);
    case OPT_LOG_LEVEL:
        return log_parse_level(arg, &cfg->log_level);
    default:
        return -1;
    }
}

static void set_defaults(config_t *cfg)
{
    cfg->port = DEFAULT_PORT;
    cfg->threads = DEFAULT_THREADS;
    cfg->ttl_seconds = DEFAULT_TTL;
    cfg->max_sessions = DEFAULT_SESSIONS;
    cfg->cache_initial_size = DEFAULT_INITIAL_SIZE;
    cfg->cache_max_size = DEFAULT_MAX_SIZE;
    cfg->log_level = LEVEL_LOG;
}

config_result_t config_parse(config_t *cfg, int argc, char **argv)
{
    set_defaults(cfg);

    int option;
    while ((option = getopt_long(argc, argv, "p:t:h", long_options, NULL)) != -1) {
        if (option == 'h') {
            print_usage(argv[0]);
            return CONFIG_HELP;
        }
        if (option == '?') {
            print_usage(argv[0]);
            return CONFIG_ERROR;
        }
        if (apply_option(cfg, option, optarg) < 0) {
            fprintf(stderr, "Invalid option value: %s\n", optarg);
            return CONFIG_ERROR;
        }
    }

    if (optind != argc) {
        fprintf(stderr, "Unexpected argument: %s\n", argv[optind]);
        return CONFIG_ERROR;
    }
    if (cfg->cache_initial_size > cfg->cache_max_size) {
        fprintf(stderr, "cache-initial-size must not exceed cache-max-size\n");
        return CONFIG_ERROR;
    }
    return CONFIG_OK;
}
