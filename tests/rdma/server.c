/* The RDMA test's server: answers HTTP GETs or Redis commands over rsocket,
 * librdmacm's byte streams, one thread per connection.
 *
 * usage: server http|redis ADDR PORT [slots=N] [delay_us=N] [close_after=N] [stop_after=N]
 *   slots=N        receive queue slots of each connection (default: the library's 384)
 *   delay_us=N     sleep before each answer, reading nothing meanwhile
 *   close_after=N  close each connection cleanly after N answers
 *   stop_after=N   stop the process (SIGSTOP) once it accepted N connections
 *
 * An HTTP body is BODY_BYTES of the pattern xylem's `verify = true` checks
 * (book/src/guide/protocols/http.md), more than the 128 KiB buffer of a
 * connection. A Redis answer is a 64-byte bulk string. */
#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <rdma/rsocket.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define BODY_BYTES 200000
#define VERIFY_SEED 42
#define CHECK(c) do { if (!(c)) { fprintf(stderr, "server.c:%d: %s: %s\n", __LINE__, #c, strerror(errno)); exit(1); } } while (0)

static bool http;
static long slots, delay_us, close_after, stop_after;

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

static bool send_all(int s, const char *data, size_t len) {
    while (len > 0) {
        ssize_t n = rsend(s, data, len, 0);
        if (n <= 0) return false;
        data += n;
        len -= n;
    }
    return true;
}

/* Length of the first whole request in `in`, 0 if there is none yet */
static size_t request_len(const char *in, size_t len) {
    if (http) {
        const char *end = memmem(in, len, "\r\n\r\n", 4);
        return end ? (size_t)(end - in) + 4 : 0;
    }
    /* *COUNT\r\n, then COUNT times $LENGTH\r\nBYTES\r\n */
    const char *at = in, *stop = in + len, *eol = memmem(at, len, "\r\n", 2);
    if (!eol) return 0;
    CHECK(*at == '*');
    long count = strtol(at + 1, NULL, 10);
    for (at = eol + 2; count > 0; count--) {
        if (at >= stop || !(eol = memmem(at, stop - at, "\r\n", 2))) return 0;
        CHECK(*at == '$');
        at = eol + 2 + strtol(at + 1, NULL, 10) + 2;
        if (at > stop) return 0;
    }
    return at - in;
}

static bool answer(int s, const char *request) {
    static const char value[] = "$64\r\n0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\r\n";
    if (!http) return send_all(s, value, sizeof value - 1);
    CHECK(!strncmp(request, "GET ", 4));
    const char *path = request + 4;
    char *out = malloc(BODY_BYTES + 128);
    CHECK(out);
    int head = sprintf(out, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n", BODY_BYTES);
    fill_body(out + head, path, strcspn(path, " "));
    bool sent = send_all(s, out, head + BODY_BYTES);
    free(out);
    return sent;
}

static void *serve(void *arg) {
    int s = (int)(intptr_t)arg;
    static const size_t size = 1 << 20;
    char *in = malloc(size + 1);
    CHECK(in);
    size_t have = 0;
    for (long answered = 0;;) {
        ssize_t n = rrecv(s, in + have, size - have, 0);
        if (n <= 0) break;
        have += n;
        in[have] = 0;
        size_t used = 0, len;
        while ((len = request_len(in + used, have - used)) > 0) {
            if (delay_us) usleep(delay_us);
            if (!answer(s, in + used)) goto close;
            used += len;
            if (++answered == close_after) {
                /* End the stream, then wait for the client to close */
                rshutdown(s, SHUT_WR);
                while (rrecv(s, in, size, 0) > 0) {}
                goto close;
            }
        }
        memmove(in, in + used, have - used);
        have -= used;
        CHECK(have < size);
    }
close:
    free(in);
    rclose(s);
    return NULL;
}

int main(int argc, char **argv) {
    CHECK(argc >= 4);
    http = !strcmp(argv[1], "http");
    CHECK(http || !strcmp(argv[1], "redis"));
    for (int i = 4; i < argc; i++)
        CHECK(sscanf(argv[i], "slots=%ld", &slots) == 1 || sscanf(argv[i], "delay_us=%ld", &delay_us) == 1 ||
              sscanf(argv[i], "close_after=%ld", &close_after) == 1 || sscanf(argv[i], "stop_after=%ld", &stop_after) == 1);
    struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons(atoi(argv[3])) };
    CHECK(inet_pton(AF_INET, argv[2], &addr.sin_addr) == 1);
    int listener = rsocket(AF_INET, SOCK_STREAM, 0);
    CHECK(listener >= 0);
    /* Accepted connections inherit it */
    int rqsize = slots;
    if (rqsize) CHECK(rsetsockopt(listener, SOL_RDMA, RDMA_RQSIZE, &rqsize, sizeof rqsize) == 0);
    CHECK(rbind(listener, (void *)&addr, sizeof addr) == 0 && rlisten(listener, 128) == 0);
    puts("listening");
    fflush(stdout);
    for (long accepted = 1;; accepted++) {
        int s = raccept(listener, NULL, NULL);
        CHECK(s >= 0);
        pthread_t thread;
        CHECK(pthread_create(&thread, NULL, serve, (void *)(intptr_t)s) == 0 && pthread_detach(thread) == 0);
        if (accepted == stop_after) raise(SIGSTOP);
    }
}
