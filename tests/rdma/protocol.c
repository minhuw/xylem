/* HTTP GETs and Redis commands, answered without looking anything up.
 *
 * An HTTP body is BODY_BYTES of the pattern xylem's `verify = true` checks
 * (book/src/guide/protocols/http.md), more than 128 KiB. A Redis answer is a
 * 64-byte bulk string. */
#include "protocol.h"
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define BODY_BYTES 200000
#define VERIFY_SEED 42

static int http;

static void bad_request(void) {
    fprintf(stderr, "protocol.c: not a request\n");
    exit(1);
}

int protocol_select(const char *name) {
    http = !strcmp(name, "http");
    return http || !strcmp(name, "redis");
}

size_t protocol_request_len(const char *in, size_t len) {
    if (http) {
        const char *end = memmem(in, len, "\r\n\r\n", 4);
        return end ? (size_t)(end - in) + 4 : 0;
    }
    /* *COUNT\r\n, then COUNT times $LENGTH\r\nBYTES\r\n */
    const char *at = in, *stop = in + len, *eol = memmem(at, len, "\r\n", 2);
    if (!eol) return 0;
    if (*at != '*') bad_request();
    long count = strtol(at + 1, NULL, 10);
    for (at = eol + 2; count > 0; count--) {
        if (at >= stop || !(eol = memmem(at, stop - at, "\r\n", 2))) return 0;
        if (*at != '$') bad_request();
        at = eol + 2 + strtol(at + 1, NULL, 10) + 2;
        if (at > stop) return 0;
    }
    return at - in;
}

static uint64_t splitmix64(uint64_t x) {
    x += 0x9e3779b97f4a7c15u;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9u;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebu;
    return x ^ (x >> 31);
}

static void fill_body(char *body, const char *path, size_t path_len) {
    uint64_t hash = 0xcbf29ce484222325u;
    for (size_t i = 0; i < path_len; i++) hash = (hash ^ (unsigned char)path[i]) * 0x100000001b3u;
    uint64_t base = splitmix64(VERIFY_SEED ^ hash ^ (uint64_t)BODY_BYTES * 0x9e3779b97f4a7c15u);
    for (uint64_t w = 0; w * 8 < BODY_BYTES; w++) {
        uint64_t word = splitmix64(base + w * 0x9e3779b97f4a7c15u);
        size_t left = BODY_BYTES - w * 8;
        memcpy(body + w * 8, &word, left < 8 ? left : 8);
    }
}

size_t protocol_answer(const char *request, char **out) {
    static const char value[] = "$64\r\n0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\r\n";
    char *answer = *out = malloc(BODY_BYTES + 128);
    if (!answer) abort();
    if (!http) {
        memcpy(answer, value, sizeof value - 1);
        return sizeof value - 1;
    }
    if (strncmp(request, "GET ", 4)) bad_request();
    const char *path = request + 4;
    int head = sprintf(answer, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n", BODY_BYTES);
    fill_body(answer + head, path, strcspn(path, " "));
    return head + BODY_BYTES;
}
