/* The RDMA test server's transport part: carries protocol.c's bytes over
 * librdmacm's rsocket, one thread per connection. It is the only file of the
 * server to replace with the library behind the transport.
 *
 * usage: server http|redis ADDR PORT [OPTION=N...]
 *   slots         messages each connection's receive queue holds
 *   delay_us      sleep before each answer, reading nothing meanwhile
 *   close_after   after N answers, end the connection's stream, wait for the
 *                 client to close, and close
 *   drop_after    after N answers, close the connection at once
 *   stop_after    stop the process (SIGSTOP) once it accepted N connections */
#include "protocol.h"
#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <rdma/rsocket.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "server.c:%d: %s: %s\n", __LINE__, #c, strerror(errno)); exit(1); } } while (0)

static int slots, delay_us, close_after, drop_after, stop_after;

static bool send_all(int s, const char *data, size_t len) {
    while (len > 0) {
        ssize_t n = rsend(s, data, len, 0);
        if (n <= 0) return false;
        data += n;
        len -= n;
    }
    return true;
}

static void *serve(void *arg) {
    int s = (int)(intptr_t)arg;
    static const size_t size = 1 << 20;
    char *in = malloc(size + 1);
    CHECK(in);
    size_t have = 0;
    for (int answered = 0;;) {
        ssize_t n = rrecv(s, in + have, size - have, 0);
        if (n <= 0) break;
        have += n;
        in[have] = 0;
        size_t used = 0, len;
        while ((len = protocol_request_len(in + used, have - used)) > 0) {
            if (delay_us) usleep(delay_us);
            char *out;
            size_t out_len = protocol_answer(in + used, &out);
            bool sent = send_all(s, out, out_len);
            free(out);
            if (!sent) goto close;
            used += len;
            answered++;
            if (answered == drop_after) goto close;
            if (answered == close_after) {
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

static bool option(const char *arg) {
    static const struct { const char *name; int *value; } options[] = {
        { "slots", &slots }, { "delay_us", &delay_us }, { "close_after", &close_after },
        { "drop_after", &drop_after }, { "stop_after", &stop_after },
    };
    const char *equals = strchr(arg, '=');
    for (size_t i = 0; equals && i < sizeof options / sizeof *options; i++)
        if (strlen(options[i].name) == (size_t)(equals - arg) && !strncmp(arg, options[i].name, equals - arg))
            return (*options[i].value = atoi(equals + 1)) > 0;
    return false;
}

int main(int argc, char **argv) {
    CHECK(argc >= 4 && protocol_select(argv[1]));
    for (int i = 4; i < argc; i++) CHECK(option(argv[i]));
    struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons(atoi(argv[3])) };
    CHECK(inet_pton(AF_INET, argv[2], &addr.sin_addr) == 1);
    int listener = rsocket(AF_INET, SOCK_STREAM, 0);
    CHECK(listener >= 0);
    /* Accepted connections inherit it */
    if (slots) CHECK(rsetsockopt(listener, SOL_RDMA, RDMA_RQSIZE, &slots, sizeof slots) == 0);
    CHECK(rbind(listener, (void *)&addr, sizeof addr) == 0 && rlisten(listener, 128) == 0);
    puts("listening");
    fflush(stdout);
    for (int accepted = 1;; accepted++) {
        int s = raccept(listener, NULL, NULL);
        CHECK(s >= 0);
        pthread_t thread;
        CHECK(pthread_create(&thread, NULL, serve, (void *)(intptr_t)s) == 0 && pthread_detach(thread) == 0);
        if (accepted == stop_after) raise(SIGSTOP);
    }
}
