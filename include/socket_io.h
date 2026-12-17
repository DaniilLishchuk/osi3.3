#pragma once
#include <stdbool.h>
#include <stddef.h>
#include <sys/types.h>

void wire_set_interrupt(int fd);
bool wire_ready(int fd, short events, int timeout);
ssize_t wire_pull(int fd, void *data, size_t size);
bool wire_push(int fd, const void *data, size_t size);
int wire_dial(const char *host, const char *service);
