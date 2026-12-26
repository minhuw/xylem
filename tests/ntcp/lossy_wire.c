// A wire between two TUN devices that loses frames, for loss_vs_linux.sh.
//
//   lossy_wire CPU NETNS_A DEV_A NETNS_B DEV_B MBIT LOSS SEED FROM_MS TO_MS
//
// One busy-polling thread on CPU moves frames both ways, each way at MBIT
// Mbit/s and in order. It is the only place where frames get lost: from A to
// B, from FROM_MS to TO_MS after the first full-sized frame from A, by LOSS:
//
//   none
//   single  each frame by itself, 2 of 1000
//   burst   every frame for BURST_US, about every BURST_GAP_MS, as a queue
//           that overflows loses them. A burst lasts for a time, not for a
//           number of frames: else it would wait for a connection that has
//           stalled and lose its lone resend again and again
//
// The draws come from SEED. At SIGTERM it prints what it did and exits.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <linux/if.h>
#include <linux/if_tun.h>
#include <sched.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <time.h>
#include <unistd.h>

#define BURST_US 200
#define BURST_GAP_MS 50
#define SINGLE_PER_1000 2
#define FULL_SIZED 1000

static volatile sig_atomic_t stop;
static void on_term(int sig) { (void)sig; stop = 1; }

static void die(const char *what) {
    perror(what);
    exit(1);
}

static uint64_t now_ns(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000 + (uint64_t)t.tv_nsec;
}

static uint64_t state;
// The next draw from [0, 1): splitmix64
static double draw(void) {
    uint64_t z = state += 0x9e3779b97f4a7c15;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9;
    z = (z ^ (z >> 27)) * 0x94d049bb133111eb;
    return (double)((z ^ (z >> 31)) >> 11) / 9007199254740992.0;
}

static int tun(const char *netns, const char *name) {
    int ns = open(netns, O_RDONLY | O_CLOEXEC);
    if (ns < 0 || setns(ns, CLONE_NEWNET)) die(netns);
    close(ns);
    int fd = open("/dev/net/tun", O_RDWR | O_NONBLOCK | O_CLOEXEC);
    if (fd < 0) die("/dev/net/tun");
    struct ifreq request = {.ifr_flags = IFF_TUN | IFF_NO_PI};
    strncpy(request.ifr_name, name, IFNAMSIZ - 1);
    if (ioctl(fd, TUNSETIFF, &request)) die(name);
    return fd;
}

int main(int argc, char **argv) {
    if (argc != 11) {
        fprintf(stderr, "usage: lossy_wire CPU NETNS_A DEV_A NETNS_B DEV_B MBIT LOSS SEED FROM_MS TO_MS\n");
        return 2;
    }
    cpu_set_t cpus;
    CPU_ZERO(&cpus);
    CPU_SET(atoi(argv[1]), &cpus);
    if (sched_setaffinity(0, sizeof cpus, &cpus)) die("sched_setaffinity");
    int fd[2] = {tun(argv[2], argv[3]), tun(argv[4], argv[5])};
    uint64_t mbit = strtoull(argv[6], NULL, 10);
    int single = !strcmp(argv[7], "single"), burst = !strcmp(argv[7], "burst");
    if (!mbit || (!single && !burst && strcmp(argv[7], "none"))) {
        fprintf(stderr, "lossy_wire: bad MBIT or LOSS\n");
        return 2;
    }
    state = strtoull(argv[8], NULL, 10);
    uint64_t from = strtoull(argv[9], NULL, 10) * 1000000, to = strtoull(argv[10], NULL, 10) * 1000000;
    struct sigaction action = {.sa_handler = on_term};
    sigaction(SIGTERM, &action, NULL);
    puts("ready");
    fflush(stdout);

    static char frame[65536];
    uint64_t free_at[2] = {0, 0}, frames = 0, lost = 0;
    uint64_t first = 0, burst_at = 0, last = now_ns(), longest_gap = 0;
    while (!stop) {
        uint64_t now = now_ns();
        if (first && now - last > longest_gap) longest_gap = now - last;
        last = now;
        for (int d = 0; d < 2; d++) {
            // The frame before is still on the wire
            if (now < free_at[d]) continue;
            ssize_t n = read(fd[d], frame, sizeof frame);
            if (n < 0) {
                if (errno == EAGAIN || errno == EINTR) continue;
                die("read");
            }
            // If the thread comes late, the line catches up on 50 us, no more
            if (free_at[d] + 50000 < now) free_at[d] = now - 50000;
            free_at[d] += (uint64_t)n * 8000 / mbit;
            frames += d == 0;
            if (d == 0 && !first && n > FULL_SIZED) {
                first = now;
                burst_at = first + from + (uint64_t)((0.5 + draw()) * BURST_GAP_MS * 1e6);
            }
            if (d == 0 && first && now - first >= from && now - first < to) {
                while (burst && now >= burst_at + BURST_US * 1000)
                    burst_at += (uint64_t)((0.5 + draw()) * BURST_GAP_MS * 1e6);
                if ((burst && now >= burst_at) || (single && draw() < SINGLE_PER_1000 / 1000.0)) {
                    lost++;
                    continue;
                }
            }
            // A frame lost here would be counted nowhere: stop instead
            if (write(fd[!d], frame, (size_t)n) != n) die("write");
        }
    }
    printf("{\"frames_a_to_b\": %llu, \"lost\": %llu, \"longest_gap_us\": %llu}\n",
           (unsigned long long)frames, (unsigned long long)lost, (unsigned long long)longest_gap / 1000);
    return 0;
}
