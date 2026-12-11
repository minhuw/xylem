#define ALLOW_EXPERIMENTAL_API // rte_eth_dev_conf_get, as ntcp's shim.c

#include <errno.h>
#include <stdint.h>
#include <unistd.h>

#include <rte_eal.h>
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

// The RX descriptors the PMD set up for RX queue `queue` of a port whose
// queues are set up, which it may have rounded or clamped from the count it
// was given (mlx5 rounds up to a power of two). -ENOTSUP if it reports none:
// it has no rx_queue_info_get (memif) or leaves nb_desc 0; else a negative
// errno on failure.
int xylem_dpdk_rx_descriptors(uint16_t port, uint16_t queue, uint16_t *descriptors)
{
    struct rte_eth_rxq_info info;
    int rc = rte_eth_rx_queue_info_get(port, queue, &info);
    if (rc != 0)
        return rc;
    if (info.nb_desc == 0)
        return -ENOTSUP;
    *descriptors = info.nb_desc;
    return 0;
}
