#include <errno.h>
#include <linux/ethtool.h>
#include <linux/sockios.h>
#include <net/if.h>
#include <stdint.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <unistd.h>

#ifdef XYLEM_DPDK
#include <rte_ethdev.h>
#endif

static int ethtool_get(int fd, struct ifreq *ifr, void *data)
{
    ifr->ifr_data = data;
    return ioctl(fd, SIOCETHTOOL, ifr) == 0 ? 0 : -errno;
}

// In mlx5e these three fields come from QUERY_VPORT_COUNTER's
// transmitted_eth_{unicast,multicast,broadcast}.packets. Locate every field
// in the current netdev's layout before using values from the same snapshot.
static int tx_indices(const struct ethtool_gstrings *strings, uint32_t indices[3])
{
    static const char *const fields[] = {
        "tx_vport_unicast_packets", "tx_vport_multicast_packets", "tx_vport_broadcast_packets"
    };
    unsigned found = 0;
    for (uint32_t i = 0; i < strings->len; ++i) {
        const char *name = (const char *)strings->data + (size_t)i * ETH_GSTRING_LEN;
        for (unsigned field = 0; field < 3; ++field) {
            if (strncmp(name, fields[field], ETH_GSTRING_LEN) != 0)
                continue;
            if (found & (1U << field))
                return -EPROTO;
            indices[field] = i;
            found |= 1U << field;
        }
    }
    return found == 7 ? 0 : -EOPNOTSUPP;
}

static int get_indices(int fd, struct ifreq *ifr, struct ethtool_gstrings *names,
                       uint32_t count, uint32_t indices[3])
{
    names->cmd = ETHTOOL_GSTRINGS;
    names->string_set = ETH_SS_STATS;
    names->len = count;
    int rc = ethtool_get(fd, ifr, names);
    if (rc < 0 || names->len != count)
        return rc < 0 ? rc : -EAGAIN;
    return tx_indices(names, indices);
}

static int read_counters(int fd, struct ifreq *ifr, uint32_t count, void *buffer, uint64_t *total)
{
    uint32_t indices[3];
    int rc = get_indices(fd, ifr, buffer, count, indices);
    if (rc < 0)
        return rc;

    struct ethtool_stats *stats = buffer;
    stats->cmd = ETHTOOL_GSTATS;
    stats->n_stats = count;
    rc = ethtool_get(fd, ifr, stats);
    if (rc < 0 || stats->n_stats != count)
        return rc < 0 ? rc : -EAGAIN;
    uint64_t packets = 0;
    for (unsigned field = 0; field < 3; ++field) {
        if (__builtin_add_overflow(packets, stats->data[indices[field]], &packets))
            return -EOVERFLOW;
    }
    // The named layout can also change without changing the number of fields.
    uint32_t after[3];
    rc = get_indices(fd, ifr, buffer, count, after);
    if (rc < 0 || memcmp(after, indices, sizeof(indices)) != 0)
        return rc < 0 ? rc : -EAGAIN;
    *total = packets;
    return 0;
}

static int vport_stats(int fd, struct ifreq *ifr, const char *device, uint64_t *packets)
{
    struct ethtool_drvinfo driver = {.cmd = ETHTOOL_GDRVINFO};
    int rc = ethtool_get(fd, ifr, &driver);
    if (rc < 0)
        return rc;
    if (strncmp(driver.driver, "mlx5_core", sizeof(driver.driver)) != 0 ||
        strncmp(driver.bus_info, device, sizeof(driver.bus_info)) != 0 || driver.n_stats == 0)
        return -EOPNOTSUPP;

    // These legacy ioctls copy the kernel's current count, ignoring the input
    // capacity. A channel reconfiguration may grow the result between calls.
    // Leave an inaccessible page after the buffer so such a copy fails safely.
    size_t page = (size_t)getpagesize();
    size_t bytes;
    if (__builtin_mul_overflow((size_t)driver.n_stats, ETH_GSTRING_LEN, &bytes) ||
        __builtin_add_overflow(bytes, sizeof(struct ethtool_gstrings) + page - 1, &bytes))
        return -EOVERFLOW;
    bytes -= bytes % page;
    size_t mapped;
    if (__builtin_add_overflow(bytes, page, &mapped))
        return -EOVERFLOW;
    char *buffer = mmap(NULL, mapped, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (buffer == MAP_FAILED)
        return -errno;
    if (mprotect(buffer, bytes, PROT_READ | PROT_WRITE) < 0)
        rc = -errno;
    else
        rc = read_counters(fd, ifr, driver.n_stats, buffer, packets);
    munmap(buffer, mapped);
    return rc;
}

// Called only by queue zero of a live port, for the mlx5_core netdev with
// `ifindex` whose PCI address (ethtool bus_info) is `device`.
int xylem_mlx5_netdev_tx_packets(unsigned int ifindex, const char *device, uint64_t *packets)
{
    struct ifreq ifr = {0};
    if (!if_indextoname(ifindex, ifr.ifr_name))
        return -errno;
    int fd = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return -errno;
    int rc = vport_stats(fd, &ifr, device, packets);
    if (rc == 0 && if_nametoindex(ifr.ifr_name) != ifindex)
        rc = -ENODEV;
    close(fd);
    return rc;
}

#ifdef XYLEM_DPDK
// Reads the info and name of an mlx5 PCI port and refuses representors.
// `name` holds RTE_ETH_NAME_MAX_LEN bytes.
static int mlx5_port(uint16_t port, struct rte_eth_dev_info *info, char *name)
{
    int rc = rte_eth_dev_info_get(port, info);
    if (rc != 0)
        return rc;
    if (!info->driver_name || strcmp(info->driver_name, "mlx5_pci") != 0 ||
        !info->dev_flags || (*info->dev_flags & RTE_ETH_DEV_REPRESENTOR))
        return -EOPNOTSUPP;
    return rte_eth_dev_get_name_by_port(port, name);
}

// The name of a live mlx5 PCI port, which is its PCI address.
int xylem_mlx5_port_name(uint16_t port, char *name, size_t size)
{
    struct rte_eth_dev_info info;
    return size < RTE_ETH_NAME_MAX_LEN ? -EINVAL : mlx5_port(port, &info, name);
}

// Called only by queue zero of a live port. The PMD reports the netdev's
// ifindex; verify the kernel driver and PCI identity before reading it.
int xylem_mlx5_tx_packets(uint16_t port, uint64_t *packets)
{
    struct rte_eth_dev_info info;
    char device[RTE_ETH_NAME_MAX_LEN];
    int rc = mlx5_port(port, &info, device);
    if (rc != 0)
        return rc;
    if (!info.if_index)
        return -EOPNOTSUPP;
    return xylem_mlx5_netdev_tx_packets(info.if_index, device, packets);
}
#endif
