#pragma once
#include <stdbool.h>
#include <stddef.h>

#define STORE_REPLY_LIMIT (32u * 1024u * 1024u)

typedef struct StoredReply StoredReply;
typedef struct StoredChunk StoredChunk;
int store_open(size_t limit);
void store_close(void);
StoredReply *store_checkout(const char *key, bool *miss);
void store_drop(StoredReply *entry);
bool store_publish(StoredReply *entry, const void *data, size_t size);
size_t store_read_next(StoredReply *entry, const StoredChunk **cursor, const void **data);
void store_unlist(StoredReply *entry);
void store_seal(StoredReply *entry, bool retain);
