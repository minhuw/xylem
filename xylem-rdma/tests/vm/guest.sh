# The engine's checks, run as root in the VM by tests/rdma/init.
#
# usage: guest.sh [CASE...]   (default: all; see check.rs)
#
# Two software RDMA devices on the ends of a veth pair, in one network
# namespace. Routing rules hide each address from the other side, so that
# packets cross the veth instead of staying in the kernel.

CLIENT=10.0.0.1
SERVER=10.0.0.2

die() { echo "FAIL setup: $*"; exit 1; }

ip link set lo up || die lo
ip link add veth0 type veth peer name veth1 || die veth
for i in all veth0 veth1; do
    echo 0 >/proc/sys/net/ipv4/conf/$i/rp_filter
    echo 1 >/proc/sys/net/ipv4/conf/$i/accept_local
done
ip addr add $CLIENT/24 dev veth0 && ip addr add $SERVER/24 dev veth1 || die addresses
ip link set veth0 up && ip link set veth1 up || die links
ip route add local $CLIENT dev veth0 table 11 && ip route add local $SERVER dev veth1 table 12 &&
    ip route add $SERVER dev veth0 src $CLIENT table 100 &&
    ip route add $CLIENT dev veth1 src $SERVER table 100 &&
    ip rule add pref 10 iif veth0 lookup 11 && ip rule add pref 11 iif veth1 lookup 12 &&
    ip rule add pref 20 lookup 100 && ip rule add pref 1000 lookup local && ip rule del pref 0 ||
    die routes
rdma link add rxe0 type rxe netdev veth0 && rdma link add rxe1 type rxe netdev veth1 || die rxe
sleep 1

/check "$@"
status=$?
# Whatever a case left behind would be in here
rdma resource show
exit $status
