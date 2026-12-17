#pragma once
#include <stdbool.h>
#include <stddef.h>

#define HTTP_HEAD_MAX 16384

typedef struct {
    char host[256];
    char service[6];
    char authority[264];
    char path[HTTP_HEAD_MAX];
} HttpDestination;

size_t http_read_head(int fd, char *buffer, size_t *total);
bool http_decode_target(const char *buffer, size_t size, HttpDestination *req);
bool http_reply_length(const char *buffer, size_t size, int *status, size_t *body);
