//! librdmacm's rsocket API: the few calls the RDMA transport needs, and
//! the only place that knows them
//!
//! The declarations follow `rdma/rsocket.h` of rdma-core 65. A [`Socket`]
//! is non-blocking, except for [`Socket::close`].

use socket2::SockAddr;
use std::ffi::{c_int, c_void};
use std::io;
use std::net::SocketAddr;

pub(super) use libc::pollfd;

const SOL_RDMA: c_int = 0x10000;
const RDMA_SQSIZE: c_int = 0;
const RDMA_RQSIZE: c_int = 1;

/// Queue slots of each direction that the library keeps for its own control
/// messages (`RS_QP_CTRL_SIZE`)
pub(super) const CONTROL_SLOTS: usize = 4;

/// Most slots a queue can have (`RS_QP_MAX_SIZE`)
pub(super) const MAX_SLOTS: usize = 0xFFFE;

/// Bytes the send buffer must have free before the library sends
/// (`RS_SNDLOWAT`), and the largest send that is always one message
/// (`RS_OLAP_START_SIZE`)
pub(super) const MESSAGE_BYTES: usize = 2048;

extern "C" {
    fn rsocket(domain: c_int, kind: c_int, protocol: c_int) -> c_int;
    fn rconnect(socket: c_int, addr: *const libc::sockaddr, len: libc::socklen_t) -> c_int;
    fn rclose(socket: c_int) -> c_int;
    fn rsend(socket: c_int, buf: *const c_void, len: usize, flags: c_int) -> isize;
    fn rrecv(socket: c_int, buf: *mut c_void, len: usize, flags: c_int) -> isize;
    fn rpoll(fds: *mut pollfd, count: libc::nfds_t, timeout: c_int) -> c_int;
    fn rfcntl(socket: c_int, command: c_int, ...) -> c_int;
    fn rsetsockopt(
        socket: c_int,
        level: c_int,
        name: c_int,
        value: *const c_void,
        len: libc::socklen_t,
    ) -> c_int;
    fn rgetsockopt(
        socket: c_int,
        level: c_int,
        name: c_int,
        value: *mut c_void,
        len: *mut libc::socklen_t,
    ) -> c_int;
    fn rgetsockname(socket: c_int, addr: *mut libc::sockaddr, len: *mut libc::socklen_t) -> c_int;
    fn rgetpeername(socket: c_int, addr: *mut libc::sockaddr, len: *mut libc::socklen_t) -> c_int;
}

/// The library's result of a call that reports failure as a negative value
fn check(result: isize) -> io::Result<usize> {
    usize::try_from(result).map_err(|_| io::Error::last_os_error())
}

/// How a connection that delivers no more bytes ended
pub(super) enum End {
    /// The peer shut its sending side down, and the connection is still up
    Shutdown,
    /// The connection is gone, with nothing to tell a peer that closed it at
    /// once from one that died: the library reports both alike
    Gone,
    /// The connection failed
    Failed(io::Error),
}

/// One stream socket. Dropping it leaks it until the process exits: closing
/// can block, so [`Self::close`] is explicit.
pub(super) struct Socket(c_int);

impl Socket {
    /// A socket with queue slots for `send_slots` and `receive_slots`
    /// messages and a send buffer of `send_buffer` bytes
    pub(super) fn open(
        target: &SocketAddr,
        send_slots: usize,
        receive_slots: usize,
        send_buffer: usize,
    ) -> io::Result<Self> {
        let domain = if target.is_ipv4() {
            libc::AF_INET
        } else {
            libc::AF_INET6
        };
        // SAFETY: no pointers
        let fd = check(unsafe { rsocket(domain, libc::SOCK_STREAM, 0) } as isize)?;
        let socket = Self(fd as c_int);
        socket.set(SOL_RDMA, RDMA_SQSIZE, send_slots)?;
        socket.set(SOL_RDMA, RDMA_RQSIZE, receive_slots)?;
        // The library doubles the value, as the kernel does for TCP
        socket.set(libc::SOL_SOCKET, libc::SO_SNDBUF, send_buffer.div_ceil(2))?;
        // Not SOCK_NONBLOCK in `rsocket`, which leaves the connection
        // manager's descriptor blocking
        // SAFETY: F_SETFL takes an int
        check(unsafe { rfcntl(socket.0, libc::F_SETFL, libc::O_NONBLOCK) } as isize)?;
        Ok(socket)
    }

    /// Start to connect; a poll for `POLLOUT` reports the outcome
    pub(super) fn connect(&self, target: &SocketAddr) -> io::Result<()> {
        let addr = SockAddr::from(*target);
        // SAFETY: `addr` holds `addr.len()` valid bytes, which the call copies
        let result = unsafe { rconnect(self.0, addr.as_ptr().cast(), addr.len()) };
        match check(result as isize) {
            Err(e) if e.raw_os_error() != Some(libc::EINPROGRESS) => Err(e),
            _ => Ok(()),
        }
    }

    /// Take what fits of `data` now
    pub(super) fn send(&self, data: &[u8]) -> io::Result<usize> {
        // SAFETY: `data` is readable for its length; the call keeps no pointer
        check(unsafe { rsend(self.0, data.as_ptr().cast(), data.len(), 0) })
    }

    /// Read what arrived; 0 means that nothing more will, see [`Self::end`]
    pub(super) fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        // SAFETY: `buf` is writable for its length; the call keeps no pointer
        check(unsafe { rrecv(self.0, buf.as_mut_ptr().cast(), buf.len(), 0) })
    }

    /// Why [`Self::recv`] returned 0
    ///
    /// It does so at the end of the stream and after any error alike.
    pub(super) fn end(&self) -> io::Result<End> {
        let mut fds = [self.pollfd(libc::POLLIN)];
        poll_now(&mut fds)?;
        let events = fds[0].revents;
        Ok(if events & libc::POLLERR != 0 {
            End::Failed(self.take_error()?)
        } else if events & libc::POLLHUP != 0 {
            End::Gone
        } else {
            End::Shutdown
        })
    }

    /// The error that ended the connection or its connect
    pub(super) fn take_error(&self) -> io::Result<io::Error> {
        Ok(match self.get(libc::SOL_SOCKET, libc::SO_ERROR)? {
            0 => io::Error::other("no error code"),
            errno => io::Error::from_raw_os_error(errno as i32),
        })
    }

    /// The send slots, receive slots and send buffer bytes in effect, which
    /// the library cuts to the device's limits without an error
    pub(super) fn granted(&self) -> io::Result<[usize; 3]> {
        Ok([
            self.get(SOL_RDMA, RDMA_SQSIZE)?,
            self.get(SOL_RDMA, RDMA_RQSIZE)?,
            self.get(libc::SOL_SOCKET, libc::SO_SNDBUF)?,
        ])
    }

    pub(super) fn pollfd(&self, events: i16) -> pollfd {
        pollfd { fd: self.0, events, revents: 0 }
    }

    pub(super) fn local_addr(&self) -> Option<SocketAddr> {
        self.addr(rgetsockname)
    }

    pub(super) fn peer_addr(&self) -> Option<SocketAddr> {
        self.addr(rgetpeername)
    }

    /// Close the connection and free the socket
    ///
    /// Blocks, whatever the socket's mode, until the peer's device took
    /// everything sent: without limit if the peer's queue is full and it
    /// takes nothing from it.
    pub(super) fn close(self) {
        // SAFETY: no pointers; `self` is the socket's only owner
        let result = unsafe { rclose(self.0) };
        assert_eq!(result, 0, "closing RDMA socket {}", self.0);
    }

    fn addr(
        &self,
        call: unsafe extern "C" fn(c_int, *mut libc::sockaddr, *mut libc::socklen_t) -> c_int,
    ) -> Option<SocketAddr> {
        // SAFETY: the storage is large enough for any address, and `len` says so
        let (_, addr) = unsafe {
            SockAddr::try_init(|storage, len| {
                check(call(self.0, storage.cast(), len) as isize).map(drop)
            })
        }
        .ok()?;
        addr.as_socket()
    }

    fn set(&self, level: c_int, name: c_int, value: usize) -> io::Result<()> {
        let value = c_int::try_from(value).map_err(io::Error::other)?;
        let len = size_of::<c_int>() as libc::socklen_t;
        // SAFETY: `value` is an int, as every option used here
        let result = unsafe { rsetsockopt(self.0, level, name, (&raw const value).cast(), len) };
        check(result as isize).map(drop)
    }

    fn get(&self, level: c_int, name: c_int) -> io::Result<usize> {
        let mut value: c_int = 0;
        let mut len = size_of::<c_int>() as libc::socklen_t;
        // SAFETY: `value` is an int, as every option used here
        let result =
            unsafe { rgetsockopt(self.0, level, name, (&raw mut value).cast(), &raw mut len) };
        check(result as isize)?;
        usize::try_from(value).map_err(io::Error::other)
    }
}

/// Fill in the events of `fds` as of now and return how many have any
///
/// Never waits: with a timeout the library takes a process-wide lock and
/// wakes the other threads that wait. Without, it makes no system call.
pub(super) fn poll_now(fds: &mut [pollfd]) -> io::Result<usize> {
    // SAFETY: `fds` is valid for its length
    check(unsafe { rpoll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, 0) } as isize)
}
