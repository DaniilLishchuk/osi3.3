#define _GNU_SOURCE
#include "http_codec.h"
#include "picohttpparser.h"
#include "socket_io.h"

#include <stdlib.h>
#include <string.h>

size_t http_read_head(int fd, char *buffer, size_t *total) {
    *total = 0;
    while (*total < HTTP_HEAD_MAX) {
        ssize_t n = wire_pull(fd, buffer + *total, HTTP_HEAD_MAX - *total);
        if (n <= 0) return 0;
        *total += (size_t)n;
        const char *end = memmem(buffer, *total, "\r\n\r\n", 4);
        if (end) return (size_t)(end - buffer) + 4;
    }
    return 0;
}

bool http_decode_target(const char *buffer, size_t size, HttpDestination *req) {
    struct phr_header headers[64];
    size_t count = 64, method_len, target_len;
    const char *method, *target;
    int version;
    if (phr_parse_request(buffer, size, &method, &method_len, &target,
                          &target_len, &version, headers, &count, 0) < 0 ||
        version > 1 || method_len != 3 || memcmp(method, "GET", 3)) return false;

    const char *authority = NULL;
    size_t host_len = 0;
    if (target_len >= 7 && !strncasecmp(target, "http://", 7)) {
        target += 7;
        target_len -= 7;
        authority = target;
        while (host_len < target_len && target[host_len] != '/' && target[host_len] != '?')
            ++host_len;
        target += host_len;
        target_len -= host_len;
    } else {
        for (size_t i = 0; i < count; ++i) {
            if (headers[i].name_len == 4 && !strncasecmp(headers[i].name, "Host", 4)) {
                authority = headers[i].value;
                host_len = headers[i].value_len;
                break;
            }
        }
        if (!target_len || *target != '/') return false;
    }

    if (!authority || !host_len || host_len >= sizeof req->authority ||
        memchr(target, '#', target_len)) return false;
    size_t slash = !target_len || *target == '?';
    if (slash + target_len >= sizeof req->path) return false;
    if (slash) req->path[0] = '/';
    memcpy(req->path + slash, target, target_len);
    req->path[slash + target_len] = 0;

    const char *colon = memchr(authority, ':', host_len);
    size_t name_len = colon ? (size_t)(colon - authority) : host_len;
    if (!name_len || name_len >= sizeof req->host ||
        strspn(memcpy(req->authority, authority, host_len),
               "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-:") != host_len)
        return false;
    memcpy(req->host, authority, name_len);
    memcpy(req->service, "80", 3);
    if (colon) {
        size_t digits = host_len - name_len - 1;
        if (!digits || digits >= sizeof req->service ||
            strspn(colon + 1, "0123456789") < digits) return false;
        memcpy(req->service, colon + 1, digits);
        req->service[digits] = 0;
        long port = strtol(req->service, NULL, 10);
        if (port < 1 || port > 65535) return false;
    }
    return true;
}

bool http_reply_length(const char *buffer, size_t size, int *status, size_t *body) {
    struct phr_header headers[64];
    size_t count = 64, reason_len;
    const char *reason;
    int version;
    if (phr_parse_response(buffer, size, &version, status, &reason, &reason_len,
                           headers, &count, 0) < 0 || *status < 200) return false;
    *body = *status == 204 || *status == 304 ? 0 : (size_t)-1;
    for (size_t i = 0; i < count && *body != 0; ++i) {
        const struct phr_header *h = &headers[i];
        if (h->name_len != 14 || strncasecmp(h->name, "Content-Length", 14)) continue;
        size_t value = 0;
        if (!h->value_len) return false;
        for (size_t j = 0; j < h->value_len; ++j) {
            unsigned digit = (unsigned)(h->value[j] - '0');
            if (digit > 9 || value > ((size_t)-1 - 1 - digit) / 10) return false;
            value = value * 10 + digit;
        }
        if (*body != (size_t)-1 && *body != value) return false;
        *body = value;
    }
    return true;
}
