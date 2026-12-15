#include "log.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <strings.h>
#include <time.h>

#define LOG_LINE_MAX 1024
#define LEVEL_COUNT 5

static const char *const level_names[LEVEL_COUNT] = {"ERROR", "WARN", "NOTICE", "LOG", "DEBUG"};
static log_level_t current_level = LEVEL_LOG;
static pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;

void log_init(log_level_t level)
{
    current_level = level;
}

int log_parse_level(const char *name, log_level_t *level)
{
    for (int i = 0; i < LEVEL_COUNT; i++) {
        if (strcasecmp(name, level_names[i]) == 0) {
            *level = (log_level_t)i;
            return 0;
        }
    }
    return -1;
}

void log_msg(log_level_t level, const char *fmt, ...)
{
    if (level > current_level) {
        return;
    }

    char text[LOG_LINE_MAX];
    va_list args;
    va_start(args, fmt);
    vsnprintf(text, sizeof(text), fmt, args);
    va_end(args);

    char stamp[32];
    struct tm parts;
    time_t now = time(NULL);
    localtime_r(&now, &parts);
    strftime(stamp, sizeof(stamp), "%H:%M:%S", &parts);

    pthread_mutex_lock(&log_mutex);
    printf("%s [%s] %s\n", stamp, level_names[level], text);
    fflush(stdout);
    pthread_mutex_unlock(&log_mutex);
}
