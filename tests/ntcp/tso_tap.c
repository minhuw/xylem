// Linked into the xylem that tests/ntcp/tso_tap_netns.sh runs, and into
// nothing else: lets DPDK's net_tap pass for a NIC with TCP segmentation
// offload (TSO), and records what ntcp hands to it.
//
// net_tap offers the transmit offloads TCP_TSO, TCP_CKSUM and IPV4_CKSUM and
// splits segments itself (rte_gso), but does not answer
// rte_eth_tx_queue_info_get, without which ntcp uses no TSO. No virtual
// device of DPDK 26.03 has both. The linker's --wrap puts the functions below
// in front of DPDK's. They change how the port is set up, never what ntcp
// sends.

#include <errno.h>
#include <net/if.h>
#include <net/if_arp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <rte_ethdev.h>
#include <rte_mbuf.h>

static struct {
    unsigned long count;
    unsigned longest;
} segments, frames;

static uint16_t record(uint16_t port, uint16_t queue, struct rte_mbuf **packets, uint16_t count,
                       void *arg)
{
    (void)port, (void)queue, (void)arg;
    for (uint16_t i = 0; i < count; i++) {
        unsigned length = rte_pktmbuf_pkt_len(packets[i]);
        int split = (packets[i]->ol_flags & RTE_MBUF_F_TX_TCP_SEG) != 0;
        unsigned long *n = split ? &segments.count : &frames.count;
        unsigned *longest = split ? &segments.longest : &frames.longest;
        ++*n;
        if (length > *longest)
            *longest = length;
    }
    return count;
}

// What the port was handed, for the script
__attribute__((destructor)) static void report(void)
{
    const char *path = getenv("XYLEM_TSO_TAP_REPORT");
    FILE *file = path ? fopen(path, "w") : NULL;
    if (!file)
        return;
    fprintf(file, "{\"segments\": %lu, \"longest_segment\": %u, \"frames\": %lu, "
            "\"longest_frame\": %u}\n", segments.count, segments.longest, frames.count,
            frames.longest);
    fclose(file);
}

// net_tap takes its MAC address from its device, so the kernel would answer
// ntcp's ARP requests from ntcp's own address, which ntcp does not accept:
// give the kernel's end another one, now that the port has read its own.
static int set_kernel_mac(uint16_t port)
{
    struct rte_eth_dev_info info;
    struct ifreq request = { .ifr_hwaddr.sa_family = ARPHRD_ETHER };
    memcpy(request.ifr_hwaddr.sa_data, "\x02\0\0\0\0\x01", 6);
    if (rte_eth_dev_info_get(port, &info) || !if_indextoname(info.if_index, request.ifr_name))
        return -1;
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    int rc = ioctl(fd, SIOCSIFHWADDR, &request);
    close(fd);
    return rc;
}

// net_tap prepares to split segments only while the setup of a transmit queue
// opens the queue's file. ntcp sets up the receive queue first, which opens it
// already, and net_tap then takes no segment at all: swap the two.
static struct {
    uint16_t port, queue, descriptors;
    unsigned socket;
    struct rte_eth_rxconf conf;
    struct rte_mempool *pool;
} receive;

int __wrap_rte_eth_rx_queue_setup(uint16_t port, uint16_t queue, uint16_t descriptors,
                                  unsigned socket, const struct rte_eth_rxconf *conf,
                                  struct rte_mempool *pool);
int __wrap_rte_eth_rx_queue_setup(uint16_t port, uint16_t queue, uint16_t descriptors,
                                  unsigned socket, const struct rte_eth_rxconf *conf,
                                  struct rte_mempool *pool)
{
    receive.port = port, receive.queue = queue, receive.descriptors = descriptors;
    receive.socket = socket, receive.conf = *conf, receive.pool = pool;
    return 0;
}

int __real_rte_eth_rx_queue_setup(uint16_t port, uint16_t queue, uint16_t descriptors,
                                  unsigned socket, const struct rte_eth_rxconf *conf,
                                  struct rte_mempool *pool);
int __real_rte_eth_tx_queue_setup(uint16_t port, uint16_t queue, uint16_t descriptors,
                                  unsigned socket, const struct rte_eth_txconf *conf);
int __wrap_rte_eth_tx_queue_setup(uint16_t port, uint16_t queue, uint16_t descriptors,
                                  unsigned socket, const struct rte_eth_txconf *conf);
int __wrap_rte_eth_tx_queue_setup(uint16_t port, uint16_t queue, uint16_t descriptors,
                                  unsigned socket, const struct rte_eth_txconf *conf)
{
    if (receive.port != port || receive.queue != queue || !receive.pool)
        return -EINVAL;
    int rc = __real_rte_eth_tx_queue_setup(port, queue, descriptors, socket, conf);
    if (rc)
        return rc;
    return __real_rte_eth_rx_queue_setup(port, queue, receive.descriptors, receive.socket,
                                         &receive.conf, receive.pool);
}

int __real_rte_eth_tx_queue_info_get(uint16_t port, uint16_t queue, struct rte_eth_txq_info *info);
int __wrap_rte_eth_tx_queue_info_get(uint16_t port, uint16_t queue, struct rte_eth_txq_info *info);

// ntcp asks for each queue once the port has started, with and without TSO
int __wrap_rte_eth_tx_queue_info_get(uint16_t port, uint16_t queue, struct rte_eth_txq_info *info)
{
    static int prepared;
    if (!prepared) {
        if (!rte_eth_add_tx_callback(port, queue, record, NULL) || set_kernel_mac(port)) {
            fprintf(stderr, "tso_tap: cannot prepare port %u: %s\n", port, strerror(errno));
            abort();
        }
        prepared = 1;
    }
    int rc = __real_rte_eth_tx_queue_info_get(port, queue, info);
    // Without it net_tap is refused, as in every other build of xylem
    if (rc != -ENOTSUP || !getenv("XYLEM_TSO_TAP"))
        return rc;
    memset(info, 0, sizeof(*info));
    // net_tap writes each packet to its device at once and has no ring
    info->nb_desc = 1024;
    return 0;
}
