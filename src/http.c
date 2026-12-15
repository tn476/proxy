#include "http.h"

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#define STATUS_LINE_MIN 12
#define TARGET_BUFFER (TARGET_MAX + HOST_MAX + 16)
#define HOST_HEADER_MAX (HOST_MAX + 8)
#define MAX_LENGTH_DIGITS 18
#define CLOSE_HEADER "Connection: close\r\n\r\n"
#define UPSTREAM_EXTRA (TARGET_MAX + HOST_MAX + 256)

static int parse_content_length(const char *value, const char *end, long long *out);

static const char *find_crlf(const char *start, const char *end)
{
    for (const char *p = start; p + 1 < end; p++) {
        if (p[0] == '\r' && p[1] == '\n') {
            return p;
        }
    }
    return NULL;
}

ssize_t http_find_header_end(const char *data, size_t len)
{
    for (size_t i = 0; i + 4 <= len; i++) {
        if (memcmp(data + i, "\r\n\r\n", 4) == 0) {
            return (ssize_t)(i + 4);
        }
    }
    return -1;
}

static int has_bad_chars(const char *start, const char *end)
{
    for (const char *p = start; p < end; p++) {
        if (*p == '\0' || *p == '\r' || *p == '\n') {
            return 1;
        }
    }
    return 0;
}

static int header_is(const char *name, size_t len, const char *expected)
{
    return strlen(expected) == len && strncasecmp(name, expected, len) == 0;
}

static int parse_start_line(const char *line, size_t len, request_t *req, char *target)
{
    const char *first = memchr(line, ' ', len);
    if (first == NULL) {
        return -1;
    }

    size_t method_len = (size_t)(first - line);
    if (method_len == 0 || method_len >= sizeof(req->method)) {
        return -1;
    }
    for (size_t i = 0; i < method_len; i++) {
        if (!isupper((unsigned char)line[i])) {
            return -1;
        }
    }
    memcpy(req->method, line, method_len);
    req->method[method_len] = '\0';

    const char *second = memchr(first + 1, ' ', len - method_len - 1);
    if (second == NULL) {
        return -1;
    }

    size_t target_len = (size_t)(second - (first + 1));
    if (target_len == 0 || target_len >= TARGET_BUFFER) {
        return -1;
    }
    memcpy(target, first + 1, target_len);
    target[target_len] = '\0';

    const char *version = second + 1;
    size_t version_len = (size_t)(line + len - version);
    if (version_len != 8) {
        return -1;
    }
    if (memcmp(version, "HTTP/1.0", 8) != 0 && memcmp(version, "HTTP/1.1", 8) != 0) {
        return -1;
    }
    return 0;
}

static int copy_host_value(const char *colon, const char *line_end, char *host, int *has_host)
{
    const char *value = colon + 1;
    while (value < line_end && (*value == ' ' || *value == '\t')) {
        value++;
    }
    const char *end = line_end;
    while (end > value && (end[-1] == ' ' || end[-1] == '\t')) {
        end--;
    }

    size_t len = (size_t)(end - value);
    if (len == 0 || len >= HOST_HEADER_MAX) {
        return -1;
    }
    memcpy(host, value, len);
    host[len] = '\0';
    *has_host = 1;
    return 0;
}

static int inspect_request_header(const char *line, const char *colon, const char *line_end,
                                  request_t *req, char *host, int *has_host)
{
    size_t name_len = (size_t)(colon - line);
    if (header_is(line, name_len, "Host")) {
        return copy_host_value(colon, line_end, host, has_host);
    }
    if (header_is(line, name_len, "Transfer-Encoding")) {
        req->chunked = 1;
        return 0;
    }
    if (!header_is(line, name_len, "Content-Length")) {
        return 0;
    }

    long long value = 0;
    if (parse_content_length(colon + 1, line_end, &value) < 0) {
        return -1;
    }
    if (req->content_length >= 0 && req->content_length != value) {
        return -1;
    }
    req->content_length = value;
    return 0;
}

static int parse_header_line(const char *line, const char *line_end, request_t *req, char *host,
                             int *has_host)
{
    if (has_bad_chars(line, line_end) || *line == ' ' || *line == '\t') {
        return -1;
    }

    const char *colon = memchr(line, ':', (size_t)(line_end - line));
    if (colon == NULL || colon == line) {
        return -1;
    }
    for (const char *p = line; p < colon; p++) {
        if (*p == ' ' || *p == '\t' || iscntrl((unsigned char)*p)) {
            return -1;
        }
    }

    return inspect_request_header(line, colon, line_end, req, host, has_host);
}

static int parse_headers(const char *start, const char *end, request_t *req, char *host,
                         int *has_host)
{
    const char *line = start;
    while (line < end) {
        const char *line_end = find_crlf(line, end);
        if (line_end == NULL) {
            return -1;
        }
        if (line_end == line) {
            return 0;
        }
        if (parse_header_line(line, line_end, req, host, has_host) < 0) {
            return -1;
        }
        line = line_end + 2;
    }
    return -1;
}

static int parse_port(const char *text, size_t len, request_t *req)
{
    if (len == 0 || len > 5) {
        return -1;
    }
    int value = 0;
    for (size_t i = 0; i < len; i++) {
        if (!isdigit((unsigned char)text[i])) {
            return -1;
        }
        value = value * 10 + (text[i] - '0');
    }
    if (value < 1 || value > 65535) {
        return -1;
    }
    snprintf(req->port, sizeof(req->port), "%d", value);
    return 0;
}

static int split_authority(const char *auth, size_t len, request_t *req)
{
    const char *colon = memrchr(auth, ':', len);
    size_t host_len = colon != NULL ? (size_t)(colon - auth) : len;
    if (host_len == 0 || host_len >= sizeof(req->host)) {
        return -1;
    }

    for (size_t i = 0; i < host_len; i++) {
        char c = auth[i];
        if (!isalnum((unsigned char)c) && c != '-' && c != '.' && c != '_') {
            return -1;
        }
        req->host[i] = (char)tolower((unsigned char)c);
    }
    req->host[host_len] = '\0';

    if (colon == NULL) {
        snprintf(req->port, sizeof(req->port), "80");
        return 0;
    }
    return parse_port(colon + 1, len - host_len - 1, req);
}

static int copy_path(const char *path, request_t *req)
{
    size_t len = strlen(path);
    if (len == 0 || len >= sizeof(req->path)) {
        return -1;
    }
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)path[i];
        if (c <= ' ' || c == 127) {
            return -1;
        }
    }
    memcpy(req->path, path, len + 1);
    return 0;
}

static int resolve_target(const char *target, const char *host_header, int has_host, request_t *req)
{
    if (strncmp(target, "http://", 7) == 0) {
        const char *auth = target + 7;
        const char *slash = strchr(auth, '/');
        size_t auth_len = slash != NULL ? (size_t)(slash - auth) : strlen(auth);
        if (split_authority(auth, auth_len, req) < 0) {
            return -1;
        }
        return copy_path(slash != NULL ? slash : "/", req);
    }

    if (target[0] == '/') {
        if (!has_host || split_authority(host_header, strlen(host_header), req) < 0) {
            return -1;
        }
        return copy_path(target, req);
    }
    return -1;
}

int http_method_supported(const char *method)
{
    return strcmp(method, "GET") == 0 || strcmp(method, "POST") == 0
           || strcmp(method, "PUT") == 0 || strcmp(method, "DELETE") == 0;
}

int http_parse_request(const char *data, size_t len, request_t *req)
{
    memset(req, 0, sizeof(*req));
    req->content_length = -1;
    const char *end = data + len;
    const char *line_end = find_crlf(data, end);
    if (line_end == NULL || has_bad_chars(data, line_end)) {
        return -1;
    }

    char target[TARGET_BUFFER];
    if (parse_start_line(data, (size_t)(line_end - data), req, target) < 0) {
        return -1;
    }

    char host_header[HOST_HEADER_MAX];
    int has_host = 0;
    host_header[0] = '\0';
    if (parse_headers(line_end + 2, end, req, host_header, &has_host) < 0) {
        return -1;
    }

    if (!http_method_supported(req->method)) {
        return 0;
    }
    return resolve_target(target, host_header, has_host, req);
}

static int format_host_header(const request_t *req, char *out, size_t cap)
{
    if (strcmp(req->port, "80") == 0) {
        return snprintf(out, cap, "Host: %s\r\n", req->host);
    }
    return snprintf(out, cap, "Host: %s:%s\r\n", req->host, req->port);
}

static char *build_get_request(const request_t *req, size_t *out_len)
{
    char *out = malloc(UPSTREAM_EXTRA);
    if (out == NULL) {
        return NULL;
    }

    char host_line[HOST_MAX + 16];
    format_host_header(req, host_line, sizeof(host_line));
    int written = snprintf(out, UPSTREAM_EXTRA, "GET %s HTTP/1.0\r\n%sConnection: close\r\n\r\n",
                           req->path, host_line);
    if (written < 0 || (size_t)written >= UPSTREAM_EXTRA) {
        free(out);
        return NULL;
    }
    *out_len = (size_t)written;
    return out;
}

static int is_forwarded_header(const char *name, size_t len)
{
    return !(header_is(name, len, "Host") || header_is(name, len, "Connection")
             || header_is(name, len, "Proxy-Connection") || header_is(name, len, "Keep-Alive")
             || header_is(name, len, "Content-Length") || header_is(name, len, "Transfer-Encoding")
             || header_is(name, len, "Expect"));
}

static size_t copy_forwarded_headers(const char *head, size_t head_len, char *out)
{
    const char *end = head + head_len;
    const char *line = find_crlf(head, end);
    size_t used = 0;
    if (line == NULL) {
        return 0;
    }

    line += 2;
    while (line < end) {
        const char *line_end = find_crlf(line, end);
        if (line_end == NULL || line_end == line) {
            break;
        }
        const char *colon = memchr(line, ':', (size_t)(line_end - line));
        if (colon != NULL && is_forwarded_header(line, (size_t)(colon - line))) {
            memcpy(out + used, line, (size_t)(line_end + 2 - line));
            used += (size_t)(line_end + 2 - line);
        }
        line = line_end + 2;
    }
    return used;
}

static char *build_body_request(const request_t *req, const char *head, size_t head_len,
                                const char *body, size_t body_len, size_t *out_len)
{
    size_t cap = head_len + body_len + UPSTREAM_EXTRA;
    char *out = malloc(cap);
    if (out == NULL) {
        return NULL;
    }

    int written = snprintf(out, cap, "%s %s HTTP/1.0\r\n", req->method, req->path);
    size_t used = (size_t)written;
    used += copy_forwarded_headers(head, head_len, out + used);

    char host_line[HOST_MAX + 16];
    format_host_header(req, host_line, sizeof(host_line));
    written = snprintf(out + used, cap - used, "%sContent-Length: %zu\r\nConnection: close\r\n\r\n",
                       host_line, body_len);
    if (written < 0 || (size_t)written >= cap - used) {
        free(out);
        return NULL;
    }
    used += (size_t)written;

    if (body_len > 0) {
        memcpy(out + used, body, body_len);
    }
    *out_len = used + body_len;
    return out;
}

char *http_build_upstream_request(const request_t *req, const char *head, size_t head_len,
                                  const char *body, size_t body_len, size_t *out_len)
{
    if (strcmp(req->method, "GET") == 0) {
        return build_get_request(req, out_len);
    }
    return build_body_request(req, head, head_len, body, body_len, out_len);
}

static int parse_content_length(const char *value, const char *end, long long *out)
{
    while (value < end && (*value == ' ' || *value == '\t')) {
        value++;
    }

    int digits = 0;
    long long result = 0;
    while (value < end && isdigit((unsigned char)*value)) {
        result = result * 10 + (*value - '0');
        digits++;
        value++;
    }
    while (value < end && (*value == ' ' || *value == '\t')) {
        value++;
    }
    if (digits == 0 || digits > MAX_LENGTH_DIGITS || value != end) {
        return -1;
    }
    *out = result;
    return 0;
}

static int is_dropped_header(const char *name, size_t len)
{
    return header_is(name, len, "Connection") || header_is(name, len, "Keep-Alive")
           || header_is(name, len, "Proxy-Connection");
}

static int inspect_header(const char *line, const char *line_end, long long *length, int *keep)
{
    const char *colon = memchr(line, ':', (size_t)(line_end - line));
    if (colon == NULL || colon == line || has_bad_chars(line, line_end)) {
        return -1;
    }

    size_t name_len = (size_t)(colon - line);
    *keep = !is_dropped_header(line, name_len);
    if (!header_is(line, name_len, "Content-Length")) {
        return 0;
    }

    long long value = 0;
    if (parse_content_length(colon + 1, line_end, &value) < 0) {
        return -1;
    }
    if (*length >= 0 && *length != value) {
        return -1;
    }
    *length = value;
    return 0;
}

static int parse_status_line(const char *head, const char *line_end, int *status)
{
    if (line_end - head < STATUS_LINE_MIN) {
        return -1;
    }
    if (memcmp(head, "HTTP/1.", 7) != 0 || !isdigit((unsigned char)head[7]) || head[8] != ' ') {
        return -1;
    }
    for (int i = 9; i < 12; i++) {
        if (!isdigit((unsigned char)head[i])) {
            return -1;
        }
    }
    if (line_end - head > STATUS_LINE_MIN && head[12] != ' ') {
        return -1;
    }

    *status = (head[9] - '0') * 100 + (head[10] - '0') * 10 + (head[11] - '0');
    return *status >= 100 ? 0 : -1;
}

int http_rewrite_response_head(const char *head, size_t len, char **out, size_t *out_len,
                               int *status, long long *content_length)
{
    *content_length = -1;
    const char *end = head + len;
    const char *line_end = find_crlf(head, end);
    if (line_end == NULL || parse_status_line(head, line_end, status) < 0) {
        return -1;
    }

    char *copy = malloc(len + sizeof(CLOSE_HEADER));
    if (copy == NULL) {
        return -2;
    }

    size_t used = (size_t)(line_end + 2 - head);
    memcpy(copy, head, used);
    copy[7] = '0';

    const char *line = line_end + 2;
    int finished = 0;
    while (line < end && !finished) {
        line_end = find_crlf(line, end);
        int keep = 0;
        if (line_end == NULL) {
            free(copy);
            return -1;
        }
        if (line_end == line) {
            finished = 1;
            continue;
        }
        if (inspect_header(line, line_end, content_length, &keep) < 0) {
            free(copy);
            return -1;
        }
        if (keep) {
            memcpy(copy + used, line, (size_t)(line_end + 2 - line));
            used += (size_t)(line_end + 2 - line);
        }
        line = line_end + 2;
    }

    if (!finished) {
        free(copy);
        return -1;
    }
    memcpy(copy + used, CLOSE_HEADER, sizeof(CLOSE_HEADER) - 1);
    *out = copy;
    *out_len = used + sizeof(CLOSE_HEADER) - 1;
    return 0;
}

static const char *status_text(int status)
{
    switch (status) {
    case 400:
        return "Bad Request";
    case 413:
        return "Payload Too Large";
    case 501:
        return "Not Implemented";
    case 502:
        return "Bad Gateway";
    case 503:
        return "Service Unavailable";
    case 504:
        return "Gateway Timeout";
    default:
        return "Internal Server Error";
    }
}

static const char *status_detail(int status)
{
    switch (status) {
    case 400:
        return "the request is malformed or too large";
    case 413:
        return "the request body is too large";
    case 501:
        return "only GET, POST, PUT and DELETE with Content-Length are supported";
    case 502:
        return "the target server failed or is unreachable";
    case 503:
        return "the proxy is overloaded, try again later";
    case 504:
        return "the target server did not answer in time";
    default:
        return "internal proxy error";
    }
}

size_t http_build_error(char *out, size_t cap, int status)
{
    char body[256];
    int body_len = snprintf(body, sizeof(body), "%d %s: %s\n", status, status_text(status),
                            status_detail(status));
    if (body_len < 0) {
        return 0;
    }

    int total = snprintf(out, cap,
                         "HTTP/1.0 %d %s\r\nContent-Type: text/plain\r\n"
                         "Content-Length: %d\r\nConnection: close\r\n\r\n%s",
                         status, status_text(status), body_len, body);
    if (total < 0 || (size_t)total >= cap) {
        return 0;
    }
    return (size_t)total;
}
