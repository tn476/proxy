#ifndef LOG_H
#define LOG_H

typedef enum {
    LEVEL_ERROR,
    LEVEL_WARN,
    LEVEL_NOTICE,
    LEVEL_LOG,
    LEVEL_DEBUG
} log_level_t;

void log_init(log_level_t level);
int log_parse_level(const char *name, log_level_t *level);
void log_msg(log_level_t level, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

#endif
