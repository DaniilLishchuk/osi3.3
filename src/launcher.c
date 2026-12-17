#include "service.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static unsigned parse_positive(const char *text, unsigned max) {
    if (!*text || text[strspn(text, "0123456789")]) return 0;
    unsigned long value = strtoul(text, NULL, 10);
    return value <= max ? (unsigned)value : 0;
}

int main(int argc, char **argv) {
    if (argc == 2 && !strcmp(argv[1], "--help")) {
        printf("Usage: %s [port [retained-cache-entries]]\nDefaults: 80 16\n", argv[0]);
        return 0;
    }
    unsigned port = argc > 1 ? parse_positive(argv[1], 65535) : 80;
    unsigned retained = argc > 2 ? parse_positive(argv[2], 1024) : 16;
    if (argc > 3 || !port || !retained) {
        fputs("Invalid arguments. See --help.\n", stderr);
        return 2;
    }
    return run_listener(port, retained);
}
