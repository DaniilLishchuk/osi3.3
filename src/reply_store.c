#include "reply_store.h"

#include <pthread.h>
#include <stdlib.h>
#include <string.h>

struct StoredChunk {
    StoredChunk *next;
    size_t size;
    unsigned char bytes[];
};

struct StoredReply {
    char *key;
    StoredChunk *first, *last;
    size_t size, refs;
    bool done, retain, hidden;
    pthread_mutex_t data_lock;
    pthread_cond_t changed;
    StoredReply *next;
};

static pthread_mutex_t index_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t cleanup = PTHREAD_COND_INITIALIZER;
static pthread_t collector;
static StoredReply *entries;
static size_t limit;
static bool stopping;

static void *reaper_loop(void *unused) {
    (void)unused;
    pthread_mutex_lock(&index_lock);
    for (;;) {
        StoredReply *garbage = NULL;
        StoredReply **slot = &entries;
        size_t retained = 0;
        while (*slot) {
            StoredReply *e = *slot;
            bool excess = e->retain && ++retained > limit;
            if (!e->refs && (stopping || !e->retain || excess)) {
                *slot = e->next;
                e->next = garbage;
                garbage = e;
            } else {
                slot = &e->next;
            }
        }
        if (!garbage && !stopping) {
            pthread_cond_wait(&cleanup, &index_lock);
            continue;
        }
        bool done = stopping;
        pthread_mutex_unlock(&index_lock);
        while (garbage) {
            StoredReply *e = garbage;
            garbage = e->next;
            pthread_cond_destroy(&e->changed);
            pthread_mutex_destroy(&e->data_lock);
            StoredChunk *chunk = e->first;
            while (chunk) {
                StoredChunk *next = chunk->next;
                free(chunk);
                chunk = next;
            }
            free(e->key);
            free(e);
        }
        if (done) return NULL;
        pthread_mutex_lock(&index_lock);
    }
}

int store_open(size_t max_entries) {
    limit = max_entries;
    return pthread_create(&collector, NULL, reaper_loop, NULL);
}

void store_close(void) {
    pthread_mutex_lock(&index_lock);
    stopping = true;
    pthread_cond_signal(&cleanup);
    pthread_mutex_unlock(&index_lock);
    pthread_join(collector, NULL);
}

static StoredReply *make_reply(const char *key) {
    StoredReply *entry = calloc(1, sizeof(*entry));
    if (!entry) return NULL;
    entry->key = strdup(key);
    if (!entry->key || pthread_mutex_init(&entry->data_lock, NULL)) goto release;
    if (!pthread_cond_init(&entry->changed, NULL)) return entry;
    pthread_mutex_destroy(&entry->data_lock);
release:
    free(entry->key);
    free(entry);
    return NULL;
}

StoredReply *store_checkout(const char *key, bool *miss) {
    pthread_mutex_lock(&index_lock);
    StoredReply **slot = &entries;
    while (*slot && ((*slot)->hidden || strcmp((*slot)->key, key)))
        slot = &(*slot)->next;
    StoredReply *e = *slot;
    *miss = !e;
    if (e) {
        *slot = e->next;
    } else {
        e = make_reply(key);
        if (!e) {
            pthread_mutex_unlock(&index_lock);
            return NULL;
        }
        e->refs = 1;
    }
    ++e->refs;
    e->next = entries;
    entries = e;
    pthread_mutex_unlock(&index_lock);
    return e;
}

void store_drop(StoredReply *e) {
    pthread_mutex_lock(&index_lock);
    --e->refs;
    if (!e->refs) pthread_cond_signal(&cleanup);
    pthread_mutex_unlock(&index_lock);
}

bool store_publish(StoredReply *entry, const void *data, size_t size) {
    if (!size) return true;
    if (size > STORE_REPLY_LIMIT) return false;

    StoredChunk *chunk = malloc(sizeof(*chunk) + size);
    if (!chunk) return false;
    chunk->next = NULL;
    chunk->size = size;
    memcpy(chunk->bytes, data, size);

    pthread_mutex_lock(&entry->data_lock);
    if (size > STORE_REPLY_LIMIT - entry->size) {
        pthread_mutex_unlock(&entry->data_lock);
        free(chunk);
        return false;
    }
    if (entry->last) {
        entry->last->next = chunk;
    } else {
        entry->first = chunk;
    }
    entry->last = chunk;
    entry->size += size;
    pthread_cond_broadcast(&entry->changed);
    pthread_mutex_unlock(&entry->data_lock);
    return true;
}

size_t store_read_next(StoredReply *entry, const StoredChunk **cursor, const void **data) {
    pthread_mutex_lock(&entry->data_lock);
    const StoredChunk *next;
    while (!(next = *cursor ? (*cursor)->next : entry->first) && !entry->done)
        pthread_cond_wait(&entry->changed, &entry->data_lock);
    pthread_mutex_unlock(&entry->data_lock);

    if (!next) return 0;
    *cursor = next;
    *data = next->bytes;
    return next->size;
}

void store_unlist(StoredReply *e) {
    pthread_mutex_lock(&index_lock);
    e->hidden = true;
    pthread_mutex_unlock(&index_lock);
}

void store_seal(StoredReply *e, bool retain) {
    pthread_mutex_lock(&index_lock);
    e->retain = retain;
    e->hidden = !retain;
    pthread_cond_signal(&cleanup);
    pthread_mutex_unlock(&index_lock);

    pthread_mutex_lock(&e->data_lock);
    e->done = true;
    pthread_cond_broadcast(&e->changed);
    pthread_mutex_unlock(&e->data_lock);
}
