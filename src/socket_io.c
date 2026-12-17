#include "socket_io.h"

#include <errno.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#define WIRE_TIMEOUT_MS 10000

static int interrupt_fd;

void wire_set_interrupt(int fd) {
    interrupt_fd = fd;
}

bool wire_ready(int fd, short events, int timeout) {
    struct pollfd fds[] = {{fd, events, 0}, {interrupt_fd, POLLIN, 0}};
    int rc;
    do { rc = poll(fds, 2, timeout); } while (rc < 0 && errno == EINTR);
    return rc > 0 && !fds[1].revents && fds[0].revents;
}

ssize_t wire_pull(int fd, void *data, size_t size) {
    return wire_ready(fd, POLLIN, WIRE_TIMEOUT_MS) ? recv(fd, data, size, 0) : -1;
}

bool wire_push(int fd, const void *data, size_t size) {
    const char *part = data;
    while (size && wire_ready(fd, POLLOUT, WIRE_TIMEOUT_MS)) {
        ssize_t sent = send(fd, part, size, MSG_NOSIGNAL);
        if (sent <= 0) return false;
        part += sent;
        size -= (size_t)sent;
    }
    return size == 0;
}

int wire_dial(const char *host, const char *service) {
    struct addrinfo hints = {.ai_socktype = SOCK_STREAM, .ai_family = AF_UNSPEC};
    struct addrinfo *results;
    if (getaddrinfo(host, service, &hints, &results)) return -1;
    int fd = -1;
    for (struct addrinfo *a = results; a; a = a->ai_next) {
        fd = socket(a->ai_family, a->ai_socktype | SOCK_NONBLOCK, a->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, a->ai_addr, a->ai_addrlen) == 0) break;
        int error;
        socklen_t len = sizeof error;
        if (errno == EINPROGRESS && wire_ready(fd, POLLOUT, WIRE_TIMEOUT_MS) &&
            !getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) && !error) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(results);
    return fd;
}
