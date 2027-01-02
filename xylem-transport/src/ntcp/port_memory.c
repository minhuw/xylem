#define ALLOW_EXPERIMENTAL_API // rte_eth_dev_conf_get, as ntcp's shim.c

#include <errno.h>
#include <stdint.h>
#include <unistd.h>

#include <rte_eal.h>
#include <rte_errno.h>
#include <rte_ethdev.h>
#include <rte_malloc.h>
#include <rte_memory.h>

// What sizes a DPDK port's mbufs and its pools' memory, read after EAL
// probed the port and before it is configured.
struct xylem_dpdk_port_facts {
    uint16_t port;
    // rte_eth_dev_socket_id: the socket of the port's pools, -1 for none
    int32_t socket;
    // The bytes a frame takes beyond the MTU, as ethdev's MTU check and
    // ntcp's RX scatter decision (ntcp_dpdk_port_configure) compute them
    uint32_t l2_overhead;
    // max_rx_pktlen: the longest frame the device receives
    uint32_t max_frame;
    uint8_t hugepages;
    // The smallest page of memory on that socket (any socket for -1), as
    // rte_mempool's get_min_page_size takes it for a pool's objects
    uint64_t page_size;
    // Free bytes in DPDK's heaps on that socket (every socket for -1)
    uint64_t heap_free;
};

struct min_page {
    int socket;
    uint64_t size;
};

static int min_page_size(const struct rte_memseg_list *msl, void *arg)
{
    struct min_page *page = arg;
    if (msl->external || (page->socket != SOCKET_ID_ANY && msl->socket_id != page->socket))
        return 0;
    if (!page->size || msl->page_sz < page->size)
        page->size = msl->page_sz;
    return 0;
}

static uint64_t heap_free(int socket)
{
    struct rte_malloc_socket_stats stats;
    if (socket != SOCKET_ID_ANY)
        return rte_malloc_get_socket_stats(socket, &stats) == 0 ? stats.heap_freesz_bytes : 0;
    uint64_t total = 0;
    for (unsigned i = 0; i < rte_socket_count(); i++)
        total += heap_free(rte_socket_id_by_idx(i));
    return total;
}

// -ENODEV unless exactly one probed port matches devargs, as ntcp's
// ntcp_dpdk_port_claim finds it.
int xylem_dpdk_port_facts(const char *devargs, struct xylem_dpdk_port_facts *facts)
{
    struct rte_dev_iterator iterator;
    uint16_t id;
    unsigned count = 0;
    RTE_ETH_FOREACH_MATCHING_DEV(id, devargs, &iterator) {
        facts->port = id;
        count++;
    }
    if (count != 1)
        return -ENODEV;
    struct rte_eth_dev_info info;
    int rc = rte_eth_dev_info_get(facts->port, &info);
    if (rc != 0)
        return rc;
    facts->l2_overhead = info.max_mtu != UINT16_MAX && info.max_rx_pktlen > info.max_mtu
        ? info.max_rx_pktlen - info.max_mtu
        : RTE_ETHER_HDR_LEN + RTE_ETHER_CRC_LEN;
    facts->max_frame = info.max_rx_pktlen;
    facts->socket = rte_eth_dev_socket_id(facts->port);
    facts->hugepages = rte_eal_has_hugepages() != 0;
    struct min_page page = { .socket = facts->socket, .size = 0 };
    rte_memseg_list_walk(min_page_size, &page);
    facts->page_size = page.size ? page.size : (uint64_t)sysconf(_SC_PAGESIZE);
    facts->heap_free = heap_free(facts->socket);
    return 0;
}

// 1 if the started port receives into mbuf chains: RX scatter is among its
// offloads, or one of its first `queues` RX queues reports scattered RX (a
// PMD without rx_queue_info_get, such as memif, reports neither); else 0,
// or a negative errno.
int xylem_dpdk_rx_scatter(uint16_t port, uint16_t queues)
{
    struct rte_eth_conf conf;
    int rc = rte_eth_dev_conf_get(port, &conf);
    if (rc != 0)
        return rc;
    if (conf.rxmode.offloads & RTE_ETH_RX_OFFLOAD_SCATTER)
        return 1;
    for (uint16_t queue = 0; queue < queues; queue++) {
        struct rte_eth_rxq_info info;
        rc = rte_eth_rx_queue_info_get(port, queue, &info);
        if (rc == -ENOTSUP)
            return 0;
        if (rc != 0)
            return rc;
        if (info.scattered_rx)
            return 1;
    }
    return 0;
}

// The descriptors of the RX ring that the device granted a set up queue:
// mlx5, for one, rounds the number asked for up to a power of two. -ENOTSUP
// if its PMD doesn't tell; memif and TAP don't, and ignore the number.
int xylem_dpdk_rx_desc(uint16_t port, uint16_t queue, uint16_t *rx_desc)
{
    struct rte_eth_rxq_info info;
    int rc = rte_eth_rx_queue_info_get(port, queue, &info);
    if (rc == 0)
        *rx_desc = info.nb_desc;
    return rc;
}

// drive_gaps (throwaway diagnosis): without them, rte_eth_rx_burst calls nothing
#ifndef RTE_ETHDEV_RXTX_CALLBACKS
#error "drive_gaps needs a DPDK with RTE_ETHDEV_RXTX_CALLBACKS"
#endif

// Has rte_eth_rx_burst call `polled` at the end of every poll of a queue of a
// started port, empty ones included. The port keeps the callback until it closes.
int xylem_dpdk_on_rx_poll(uint16_t port, uint16_t queue, rte_rx_callback_fn polled)
{
    if (rte_eth_add_rx_callback(port, queue, polled, NULL) != NULL)
        return 0;
    return rte_errno != 0 ? -rte_errno : -EIO;
}

// The frames that wait in the RX ring of a started queue, or a negative errno.
// Only the thread that polls the queue may call it.
int xylem_dpdk_rx_waiting(uint16_t port, uint16_t queue)
{
    return rte_eth_rx_queue_count(port, queue);
}

// The RX descriptors that the port's driver says a queue can have
struct xylem_dpdk_rx_desc_lim {
    uint16_t nb_min;
    uint16_t nb_max;
    uint16_t nb_align;
};

int xylem_dpdk_rx_desc_lim(uint16_t port, struct xylem_dpdk_rx_desc_lim *lim)
{
    struct rte_eth_dev_info info;
    int rc = rte_eth_dev_info_get(port, &info);
    if (rc != 0)
        return rc;
    lim->nb_min = info.rx_desc_lim.nb_min;
    lim->nb_max = info.rx_desc_lim.nb_max;
    lim->nb_align = info.rx_desc_lim.nb_align;
    return 0;
}
