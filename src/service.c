#define _GNU_SOURCE
#include "service.h"
#include "http_codec.h"
#include "reply_store.h"
#include "socket_io.h"

#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>

typedef struct {
    HttpDestination destination;
    StoredReply *entry;
} Transfer;
static int signal_channel[2];
static pthread_mutex_t task_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t tasks_idle = PTHREAD_COND_INITIALIZER;
static size_t live_tasks;

static void notify_shutdown(int sig) {
    (void)sig;
    int saved = errno;
    (void)write(signal_channel[1], "x", 1);
    errno = saved;
}

static bool spawn_task(void *(*routine)(void *), void *arg) {
    pthread_t tid;
    pthread_attr_t attr;
    if (pthread_attr_init(&attr)) return false;
    if (pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED)) {
        pthread_attr_destroy(&attr);
        return false;
    }
    pthread_mutex_lock(&task_mutex);
    ++live_tasks;
    int rc = pthread_create(&tid, &attr, routine, arg);
    if (rc) --live_tasks;
    pthread_mutex_unlock(&task_mutex);
    pthread_attr_destroy(&attr);
    return rc == 0;
}

static void task_return(void) {
    pthread_mutex_lock(&task_mutex);
    if (!--live_tasks) pthread_cond_signal(&tasks_idle);
    pthread_mutex_unlock(&task_mutex);
}

static void *fetch_reply(void *arg) {
    Transfer *req = arg;
    StoredReply *entry = req->entry;
    char data[HTTP_HEAD_MAX];
    char outgoing[HTTP_HEAD_MAX + 512];
    int fd = wire_dial(req->destination.host, req->destination.service);
    bool keep = false, published = false;
    int n = snprintf(outgoing, sizeof outgoing, "GET %s HTTP/1.0\r\nHost: %s\r\nConnection: close\r\n\r\n",
                     req->destination.path, req->destination.authority);
    if (fd >= 0 && n > 0 && (size_t)n < sizeof outgoing && wire_push(fd, outgoing, (size_t)n)) {
        size_t total, remaining;
        size_t header = http_read_head(fd, data, &total);
        int status;
        if (header && http_reply_length(data, header, &status, &remaining)) {
            if (status != 200) store_unlist(entry);
            if (remaining != (size_t)-1 && remaining > STORE_REPLY_LIMIT - header) {
                fprintf(stderr, "Object exceeds cache limit: %s%s\n", req->destination.authority, req->destination.path);
            } else {
                if (total - header > remaining) total = header + remaining;
                published = store_publish(entry, data, total);
                if (remaining != (size_t)-1) remaining -= total - header;
                while (published && remaining) {
                    size_t ask = remaining < sizeof data ? remaining : sizeof data;
                    ssize_t got = wire_pull(fd, data, ask);
                    if (got <= 0) {
                        if (got == 0 && remaining == (size_t)-1) remaining = 0;
                        break;
                    }
                    if (!store_publish(entry, data, (size_t)got)) {
                        fprintf(stderr, "Cache append failed for %s%s\n", req->destination.authority, req->destination.path);
                        break;
                    }
                    if (remaining != (size_t)-1) remaining -= (size_t)got;
                }
                keep = published && !remaining && status == 200;
            }
        }
    }
    if (!published) {
        static const char error[] = "HTTP/1.0 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n";
        store_publish(entry, error, sizeof error - 1);
    }
    if (fd >= 0) close(fd);
    store_seal(entry, keep);
    store_drop(entry);
    free(req);
    task_return();
    return NULL;
}

static void *relay_session(void *arg) {
    int fd = *(int *)arg;
    free(arg);
    Transfer *req = calloc(1, sizeof(*req));
    char data[HTTP_HEAD_MAX], key[HTTP_HEAD_MAX + 264];
    size_t total;
    size_t header = http_read_head(fd, data, &total);
    if (req && header && http_decode_target(data, header, &req->destination)) {
        snprintf(key, sizeof key, "%s:%s%s", req->destination.host, req->destination.service, req->destination.path);
        bool miss;
        StoredReply *entry = store_checkout(key, &miss);
        if (entry) {
            if (miss) {
                req->entry = entry;
                if (spawn_task(fetch_reply, req)) {
                    req = NULL;
                } else {
                    store_seal(entry, false);
                    store_drop(entry);
                }
            }
            const StoredChunk *cursor = NULL;
            const void *bytes;
            size_t size;
            while ((size = store_read_next(entry, &cursor, &bytes))) {
                if (!wire_push(fd, bytes, size)) break;
            }
            store_drop(entry);
        }
    } else if (header) {
        static const char error[] = "HTTP/1.0 400 Bad Transfer\r\nContent-Length: 0\r\n\r\n";
        wire_push(fd, error, sizeof error - 1);
    }
    free(req);
    close(fd);
    task_return();
    return NULL;
}

int run_listener(unsigned port, size_t retained) {
    if (pipe2(signal_channel, O_NONBLOCK | O_CLOEXEC)) {
        perror("pipe2");
        return 1;
    }
    wire_set_interrupt(signal_channel[0]);
    struct sigaction action = {.sa_handler = notify_shutdown};
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);
    sigaction(SIGINT, &action, NULL);

    int listener = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    const int reuse = 1;
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_port = htons(port),
                               .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    if (listener < 0 || setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) ||
        bind(listener, (struct sockaddr *)&addr, sizeof addr) || listen(listener, SOMAXCONN)) {
        perror("listen");
        return 1;
    }
    if (store_open(retained)) {
        fputs("Cannot start cache collector\n", stderr);
        return 1;
    }
    fprintf(stderr, "Listening on 127.0.0.1:%u\n", port);
    int result = 0;
    while (wire_ready(listener, POLLIN, -1)) {
        int fd = accept4(listener, NULL, NULL, SOCK_NONBLOCK);
        if (fd < 0) {
            if (errno == EINTR || errno == EAGAIN) continue;
            perror("accept");
            result = 1;
            break;
        }
        int *arg = malloc(sizeof(*arg));
        if (arg) {
            *arg = fd;
            if (spawn_task(relay_session, arg)) continue;
            free(arg);
        }
        close(fd);
    }
    close(listener);
    alarm(5);
    pthread_mutex_lock(&task_mutex);
    while (live_tasks) pthread_cond_wait(&tasks_idle, &task_mutex);
    pthread_mutex_unlock(&task_mutex);
    store_close();
    alarm(0);
    return result;
}
