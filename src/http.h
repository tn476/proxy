#ifndef HTTP_H
#define HTTP_H

#include <stddef.h>
#include <sys/types.h>

#define HEADER_MAX 16384
#define BODY_MAX (8L * 1024L * 1024L)
#define HOST_MAX 256
#define TARGET_MAX 2048

typedef struct {
    char method[16];
    char host[HOST_MAX];
    char port[8];
    char path[TARGET_MAX];
    long long content_length;
    int chunked;
} request_t;

ssize_t http_find_header_end(const char *data, size_t len);
int http_method_supported(const char *method);
int http_parse_request(const char *data, size_t len, request_t *req);
char *http_build_upstream_request(const request_t *req, const char *head, size_t head_len,
                                  const char *body, size_t body_len, size_t *out_len);
int http_rewrite_response_head(const char *head, size_t len, char **out, size_t *out_len,
                               int *status, long long *content_length);
size_t http_build_error(char *out, size_t cap, int status);

#endif
