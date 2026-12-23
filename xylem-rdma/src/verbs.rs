//! The device: verbs and rdma_cm behind types that own what they name
//!
//! All `unsafe` of the crate that touches the device is in here. Three things
//! make it sound, and the types below enforce them:
//!
//! - **Registered memory outlives the work.** [`Queues`] owns the memory, its
//!   registration and the queues, and every [`Qp`] keeps it alive. So the
//!   device has given up a queue pair, and with it every work request that
//!   refers to the memory, before the memory goes, however a context ends.
//! - **A buffer has one owner.** A posted receive buffer is the device's; a
//!   [`RecvBuf`] is made only from a completion, and posting takes it back.
//! - **An ID outlives its events, and its channel outlives the ID.** Events are
//!   acknowledged as they are read, and every [`CmId`] keeps its [`Channel`].

use crate::api::{OpenError, HEADER_BYTES};
use crate::format::{Header, HELLO_BYTES};
use crate::sleep::set_nonblocking;
use crate::stream::{Arrived, RecvBuf, SendBuf};
use std::ffi::{c_char, c_int, c_uint, c_void, CStr};
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::os::fd::RawFd;
use std::ptr::{null_mut, NonNull};
use std::sync::Arc;

/// Completions asked for at once
pub const BATCH: usize = 64;

/// Bytes a queue pair copies out of a work request: a header
const INLINE_BYTES: u32 = HEADER_BYTES;

macro_rules! opaque {
    ($($name:ident)*) => { $(
        #[repr(C)]
        #[derive(Debug)]
        pub struct $name { _private: [u8; 0] }
    )* };
}
opaque! { Device Verbs Pd Cq Srq RawQp Mr Notifier RawId RawChannel }

/// `struct xr_limits` of the shim
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct Limits {
    max_mr_size: u64,
    max_qp: u32,
    max_qp_wr: u32,
    max_cqe: u32,
    max_srq_wr: u32,
}

/// `struct xr_completion` of the shim
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
struct RawCompletion {
    work: u64,
    status: u32,
    bytes: u32,
    qp: u32,
    vendor_error: u32,
    immediate: u32,
    unused: u32,
}

/// `struct xr_send` of the shim: a message ready to be posted
#[repr(C)]
#[derive(Debug)]
pub struct Send {
    work: u64,
    message: *const u8,
    bytes: u32,
    copy: u32,
    control: [u8; HEADER_BYTES as usize],
}

// SAFETY: `message` points into the registered memory of the context that made
// it, or nowhere, and goes wherever that context goes
unsafe impl std::marker::Send for Send {}

/// `struct xr_cm_event` of the shim
#[repr(C)]
struct RawEvent {
    id: *mut RawId,
    key: u64,
    kind: u32,
    status: i32,
    rnr_retries: u32,
    data_bytes: u32,
    data: [u8; HELLO_BYTES],
}

// libibverbs
extern "C" {
    fn ibv_get_device_list(count: *mut c_int) -> *mut *mut Device;
    fn ibv_free_device_list(list: *mut *mut Device);
    fn ibv_get_device_name(device: *mut Device) -> *const c_char;
    fn ibv_open_device(device: *mut Device) -> *mut Verbs;
    fn ibv_close_device(context: *mut Verbs) -> c_int;
    fn ibv_alloc_pd(context: *mut Verbs) -> *mut Pd;
    fn ibv_dealloc_pd(pd: *mut Pd) -> c_int;
    fn ibv_create_comp_channel(context: *mut Verbs) -> *mut Notifier;
    fn ibv_destroy_comp_channel(channel: *mut Notifier) -> c_int;
    fn ibv_create_cq(
        context: *mut Verbs,
        entries: c_int,
        user: *mut c_void,
        channel: *mut Notifier,
        vector: c_int,
    ) -> *mut Cq;
    fn ibv_destroy_cq(cq: *mut Cq) -> c_int;
    fn ibv_get_cq_event(channel: *mut Notifier, cq: *mut *mut Cq, user: *mut *mut c_void) -> c_int;
    fn ibv_ack_cq_events(cq: *mut Cq, count: c_uint);
    fn ibv_destroy_srq(srq: *mut Srq) -> c_int;
    fn ibv_destroy_qp(qp: *mut RawQp) -> c_int;
    fn ibv_dereg_mr(mr: *mut Mr) -> c_int;
    fn ibv_wc_status_str(status: c_uint) -> *const c_char;
}

// librdmacm
extern "C" {
    fn rdma_create_event_channel() -> *mut RawChannel;
    fn rdma_destroy_event_channel(channel: *mut RawChannel);
    fn rdma_create_id(
        channel: *mut RawChannel,
        id: *mut *mut RawId,
        context: *mut c_void,
        space: c_uint,
    ) -> c_int;
    fn rdma_destroy_id(id: *mut RawId) -> c_int;
    fn rdma_bind_addr(id: *mut RawId, address: *mut libc::sockaddr) -> c_int;
    fn rdma_resolve_addr(
        id: *mut RawId,
        source: *mut libc::sockaddr,
        target: *mut libc::sockaddr,
        timeout_ms: c_int,
    ) -> c_int;
    fn rdma_resolve_route(id: *mut RawId, timeout_ms: c_int) -> c_int;
    fn rdma_listen(id: *mut RawId, backlog: c_int) -> c_int;
    fn rdma_establish(id: *mut RawId) -> c_int;
    fn rdma_reject(id: *mut RawId, data: *const c_void, bytes: u8) -> c_int;
    fn rdma_disconnect(id: *mut RawId) -> c_int;
    fn rdma_migrate_id(id: *mut RawId, channel: *mut RawChannel) -> c_int;
}

// shim.c
extern "C" {
    fn xr_query_device(context: *mut Verbs, limits: *mut Limits) -> c_int;
    fn xr_async_fd(context: *const Verbs) -> c_int;
    fn xr_notification_fd(channel: *const Notifier) -> c_int;
    fn xr_register(
        pd: *mut Pd,
        memory: *mut c_void,
        bytes: usize,
        access: c_int,
        key: *mut u32,
    ) -> *mut Mr;
    fn xr_create_srq(pd: *mut Pd, buffers: u32) -> *mut Srq;
    fn xr_create_qp(
        pd: *mut Pd,
        cq: *mut Cq,
        srq: *mut Srq,
        sends: u32,
        inline_bytes: u32,
        number: *mut u32,
    ) -> *mut RawQp;
    fn xr_move_qp(id: *mut RawId, qp: *mut RawQp, state: c_int) -> c_int;
    fn xr_stop_qp(qp: *mut RawQp) -> c_int;
    fn xr_poll(cq: *mut Cq, out: *mut RawCompletion, count: c_int) -> c_int;
    fn xr_request_notification(cq: *mut Cq) -> c_int;
    fn xr_post_recv(
        srq: *mut Srq,
        base: *mut u8,
        stride: u64,
        bytes: u32,
        key: u32,
        index: *const u32,
        count: u32,
        error: *mut c_int,
    ) -> u32;
    fn xr_post_send(
        qp: *mut RawQp,
        key: u32,
        sends: *const Send,
        count: u32,
        error: *mut c_int,
    ) -> u32;
    fn xr_next_async(context: *mut Verbs, kind: *mut u32, qp: *mut u32) -> c_int;
    fn xr_channel_fd(channel: *const RawChannel) -> c_int;
    fn xr_next_cm(channel: *mut RawChannel, out: *mut RawEvent) -> c_int;
    fn xr_set_key(id: *mut RawId, key: u64);
    fn xr_id_device(id: *const RawId) -> *const c_char;
    fn xr_id_addresses(
        id: *mut RawId,
        local: *mut libc::sockaddr_storage,
        peer: *mut libc::sockaddr_storage,
    );
    fn xr_connect(id: *mut RawId, hello: *const u8, bytes: u8, qp: u32) -> c_int;
    fn xr_accept(id: *mut RawId, hello: *const u8, bytes: u8, qp: u32) -> c_int;
}

/// A call that failed
#[derive(Debug)]
pub struct Failed {
    pub call: &'static str,
    pub error: io::Error,
}

pub type Call<T> = Result<T, Failed>;

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.call, self.error)
    }
}

impl From<Failed> for OpenError {
    fn from(Failed { call, error }: Failed) -> Self {
        OpenError::System { call, error }
    }
}

fn last(call: &'static str) -> Failed {
    Failed { call, error: io::Error::last_os_error() }
}

/// The result of a call that returns an errno value
fn errno(call: &'static str, error: c_int) -> Call<()> {
    match error {
        0 => Ok(()),
        // Some providers return it negated, or -1 with errno set
        -1 => Err(last(call)),
        error => Err(Failed {
            call,
            error: io::Error::from_raw_os_error(error.abs()),
        }),
    }
}

/// The result of a call that returns -1 and sets errno
fn minus_one(call: &'static str, result: c_int) -> Call<()> {
    if result == 0 {
        Ok(())
    } else {
        Err(last(call))
    }
}

fn non_null<T>(call: &'static str, pointer: *mut T) -> Call<NonNull<T>> {
    NonNull::new(pointer).ok_or_else(|| last(call))
}

/// None if there is nothing to read
fn unless_empty<T>(call: &'static str, error: c_int, value: impl FnOnce() -> T) -> Call<Option<T>> {
    match error {
        libc::EAGAIN | libc::EINTR => Ok(None),
        error => errno(call, error).map(|()| Some(value())),
    }
}

fn milliseconds(timeout: std::time::Duration) -> c_int {
    timeout.as_millis().clamp(1, c_int::MAX as u128) as c_int
}

/// What the parts of [`Queues`] are destroyed with. A failure leaks the
/// object: the ones below it then can't be destroyed either, and the registered
/// memory stays (see [`Buffers`]).
macro_rules! owned {
    ($name:ident, $raw:ty, $destroy:path) => {
        #[derive(Debug)]
        struct $name(NonNull<$raw>);
        impl Drop for $name {
            fn drop(&mut self) {
                // SAFETY: created by the matching call, and destroyed only here
                unsafe { $destroy(self.0.as_ptr()) };
            }
        }
    };
}
owned!(OwnedVerbs, Verbs, ibv_close_device);
owned!(OwnedPd, Pd, ibv_dealloc_pd);
owned!(OwnedNotifier, Notifier, ibv_destroy_comp_channel);
owned!(OwnedCq, Cq, ibv_destroy_cq);
owned!(OwnedSrq, Srq, ibv_destroy_srq);

/// The names of the host's RDMA devices
pub fn device_names() -> Call<Vec<String>> {
    with_devices(|devices| devices.iter().map(|(name, _)| name.clone()).collect())
}

fn with_devices<T>(act: impl FnOnce(&[(String, *mut Device)]) -> T) -> Call<T> {
    let mut count = 0;
    // SAFETY: the list has `count` devices, whose names are C strings, and is
    // used only until it is freed below
    unsafe {
        let list = ibv_get_device_list(&raw mut count);
        if list.is_null() {
            return Err(last("ibv_get_device_list"));
        }
        let devices: Vec<_> = (0..usize::try_from(count).unwrap_or(0))
            .map(|i| *list.add(i))
            .map(|device| {
                let name = CStr::from_ptr(ibv_get_device_name(device));
                (name.to_string_lossy().into_owned(), device)
            })
            .collect();
        let result = act(&devices);
        ibv_free_device_list(list);
        Ok(result)
    }
}

/// Buffers of one size in one registered piece of memory
#[derive(Debug)]
struct Buffers {
    base: NonNull<u8>,
    /// Bytes of the whole mapping
    mapped: usize,
    mr: NonNull<Mr>,
    key: u32,
    count: u32,
    /// Bytes of one buffer, and from one to the next
    size: u32,
    stride: usize,
}

const CACHE_LINE: usize = 64;

impl Buffers {
    fn stride(size: u32) -> usize {
        (size as usize).next_multiple_of(CACHE_LINE)
    }

    fn bytes(count: u32, size: u32) -> u64 {
        u64::from(count) * Self::stride(size) as u64
    }

    fn new(pd: &OwnedPd, count: u32, size: u32, access: c_int) -> Call<Self> {
        let stride = Self::stride(size);
        let mapped = count as usize * stride;
        // SAFETY: a new private mapping, at an address the kernel chooses
        let base = unsafe {
            libc::mmap(
                null_mut(),
                mapped,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(last("mmap"));
        }
        let mut key = 0;
        // SAFETY: the mapping has `mapped` bytes
        let mr = unsafe { xr_register(pd.0.as_ptr(), base, mapped, access, &raw mut key) };
        let Some(mr) = NonNull::new(mr) else {
            let failed = last("ibv_reg_mr");
            // SAFETY: nothing refers to the mapping
            unsafe { libc::munmap(base, mapped) };
            return Err(failed);
        };
        let base = NonNull::new(base.cast()).expect("a mapping isn't at 0");
        Ok(Self {
            base,
            mapped,
            mr,
            key,
            count,
            size,
            stride,
        })
    }

    /// Where `len` bytes at `at` of buffer `index` are; panics if they aren't
    /// inside of it
    fn at(&self, index: u32, at: usize, len: usize) -> *mut u8 {
        assert!(index < self.count && at + len <= self.size as usize, "outside of the buffer");
        // SAFETY: inside of the mapping, as just checked
        unsafe { self.base.as_ptr().add(index as usize * self.stride + at) }
    }
}

impl Drop for Buffers {
    fn drop(&mut self) {
        // SAFETY: registered by `new`, and deregistered only here
        if unsafe { ibv_dereg_mr(self.mr.as_ptr()) } == 0 {
            // SAFETY: the device can't reach the mapping any more, and nobody
            // else has a pointer to it
            unsafe { libc::munmap(self.base.as_ptr().cast(), self.mapped) };
        }
        // Otherwise the device may still write to it: better to leak it
    }
}

/// How much a context needs
#[derive(Clone, Copy, Debug)]
pub struct Sizes {
    pub connections: u32,
    pub recv_buffers: u32,
    pub max_message: u32,
    pub send_buffers: u32,
    pub send_message: u32,
    /// Work requests in the send queue of one connection
    pub sends: u32,
}

/// Everything of a context on the device but its connections. The fields are
/// dropped in this order.
#[derive(Debug)]
pub struct Queues {
    srq: OwnedSrq,
    cq: OwnedCq,
    notifier: OwnedNotifier,
    recv: Buffers,
    send: Buffers,
    pd: OwnedPd,
    verbs: OwnedVerbs,
    sizes: Sizes,
}

// SAFETY: libibverbs may be called from any thread. The memory is reached only
// through `RecvBuf` and `SendBuf`, each of which exists once.
unsafe impl std::marker::Send for Queues {}
// SAFETY: as above
unsafe impl Sync for Queues {}

/// What happened to one work request
#[derive(Debug)]
pub struct Completion {
    /// The number of its queue pair
    pub qp: u32,
    pub status: Status,
    pub work: Work,
}

#[derive(Debug)]
pub enum Work {
    /// A message, if the status is good
    Received(RecvBuf, Arrived),
    /// The oldest one that was posted and isn't complete
    Sent,
}

/// The work request ID of every send; a receive has its buffer's number
const SENT: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    code: u32,
    vendor: u32,
}

impl Status {
    pub const OK: u32 = 0;
    pub const TOO_LONG: u32 = 1;
    pub const LOCAL_OPERATION: u32 = 2;
    /// The queue pair had stopped before the device got to it
    pub const FLUSHED: u32 = 5;
    pub const REMOTE_INVALID: u32 = 9;
    pub const REMOTE_ACCESS: u32 = 10;
    pub const REMOTE_OPERATION: u32 = 11;
    pub const NO_ANSWER: u32 = 12;
    pub const NO_BUFFER: u32 = 13;

    #[cfg(test)]
    pub fn of(code: u32) -> Self {
        Self { code, vendor: 0 }
    }

    pub fn code(self) -> u32 {
        self.code
    }

    pub fn is_ok(self) -> bool {
        self.code == Self::OK
    }
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // SAFETY: the call returns a constant C string for any value
        let text = unsafe { CStr::from_ptr(ibv_wc_status_str(self.code)) };
        write!(f, "{} (status {}", text.to_string_lossy(), self.code)?;
        if self.vendor != 0 {
            write!(f, ", vendor error {:#x}", self.vendor)?;
        }
        f.write_str(")")
    }
}

fn check_limit(
    limit: &'static str,
    needed: u64,
    available: u64,
    settings: &'static str,
) -> Result<(), OpenError> {
    if needed > available {
        return Err(OpenError::Limit { limit, needed, available, settings });
    }
    Ok(())
}

/// Bytes this process may lock and has locked, if there is a limit
fn locked_memory() -> Option<(u64, u64)> {
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: one valid `rlimit`
    if unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &raw mut limit) } != 0
        || limit.rlim_cur == libc::RLIM_INFINITY
    {
        return None;
    }
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let pinned = status.lines().find_map(|line| line.strip_prefix("VmPin:"))?;
    let pinned: u64 = pinned.trim().strip_suffix(" kB")?.parse().ok()?;
    Some((limit.rlim_cur, pinned << 10))
}

/// Why registering memory failed: the limit for locked memory, if that is it
fn register_failed(failed: Failed, bytes: u64) -> OpenError {
    if failed.error.raw_os_error() == Some(libc::ENOMEM) {
        if let Some((limit, pinned)) = locked_memory() {
            if pinned + bytes > limit {
                return OpenError::Limit {
                    limit: "RLIMIT_MEMLOCK",
                    needed: pinned + bytes,
                    available: limit,
                    settings: "the registered buffers of this process (max_connections, slots, \
                               max_message, send_queue, wait_limit, send_message)",
                };
            }
        }
    }
    failed.into()
}

impl Queues {
    /// Open the device and create everything `sizes` asks for, or name what
    /// the device can't provide
    pub fn open(device: &str, sizes: Sizes) -> Result<Arc<Self>, OpenError> {
        let verbs = with_devices(|devices| {
            devices.iter().find(|(name, _)| name == device).map(|(_, device)| {
                // SAFETY: a device of the list, which isn't freed yet
                non_null("ibv_open_device", unsafe { ibv_open_device(*device) })
            })
        })?
        .ok_or_else(|| OpenError::NoDevice(format!("there is no RDMA device '{device}'")))??;
        let verbs = OwnedVerbs(verbs);
        let mut limits = Limits::default();
        // SAFETY: an open device, and room for the answer
        errno("ibv_query_device", unsafe {
            xr_query_device(verbs.0.as_ptr(), &raw mut limits)
        })?;
        let entries = sizes.check(&limits)?;

        // SAFETY: an open device, for this and the next calls
        let pd = unsafe { ibv_alloc_pd(verbs.0.as_ptr()) };
        let pd = OwnedPd(non_null("ibv_alloc_pd", pd)?);
        // SAFETY: as above
        let notifier = unsafe { ibv_create_comp_channel(verbs.0.as_ptr()) };
        let notifier = OwnedNotifier(non_null("ibv_create_comp_channel", notifier)?);
        // SAFETY: as above; the notifier outlives the queue
        let cq =
            unsafe { ibv_create_cq(verbs.0.as_ptr(), entries, null_mut(), notifier.0.as_ptr(), 0) };
        let cq = OwnedCq(non_null("ibv_create_cq", cq)?);
        // SAFETY: a valid protection domain, which outlives the queue
        let srq = unsafe { xr_create_srq(pd.0.as_ptr(), sizes.recv_buffers) };
        let srq = OwnedSrq(non_null("ibv_create_srq", srq)?);
        let register = |count, size, access| {
            Buffers::new(&pd, count, size, access)
                .map_err(|failed| register_failed(failed, Buffers::bytes(count, size)))
        };
        const LOCAL_WRITE: c_int = 1;
        let recv = register(sizes.recv_buffers, sizes.max_message, LOCAL_WRITE)?;
        let send = register(sizes.send_buffers, sizes.send_message, 0)?;
        // SAFETY: both are open
        let fds =
            unsafe { [xr_async_fd(verbs.0.as_ptr()), xr_notification_fd(notifier.0.as_ptr())] };
        for fd in fds {
            set_nonblocking(fd).map_err(|error| Failed { call: "fcntl", error })?;
        }
        let queues = Arc::new(Self {
            srq,
            cq,
            notifier,
            recv,
            send,
            pd,
            verbs,
            sizes,
        });
        // Whether a connection's queue pair can be had is better known now
        if let Err(failed) = Qp::new(&queues) {
            if Qp::create(&queues, 0).is_ok() {
                check_limit("max_inline_data", INLINE_BYTES.into(), 0, "CREDIT and END messages")?;
            }
            return Err(failed.into());
        }
        Ok(queues)
    }

    pub fn async_fd(&self) -> RawFd {
        // SAFETY: an open device
        unsafe { xr_async_fd(self.verbs.0.as_ptr()) }
    }

    pub fn notification_fd(&self) -> RawFd {
        // SAFETY: an open notifier
        unsafe { xr_notification_fd(self.notifier.0.as_ptr()) }
    }

    /// Give buffers to the device, taking them out of `buffers`. Those it
    /// didn't take stay.
    pub fn post_recv(&self, buffers: &mut Vec<RecvBuf>) -> Call<()> {
        let mut error = 0;
        // SAFETY: `RecvBuf` is a transparent u32, and there are this many. Each
        // is inside of the registered memory, which outlives the queue, and is
        // used by nobody else: the caller had its only token.
        let posted = unsafe {
            xr_post_recv(
                self.srq.0.as_ptr(),
                self.recv.base.as_ptr(),
                self.recv.stride as u64,
                self.recv.size,
                self.recv.key,
                buffers.as_ptr().cast::<u32>(),
                buffers.len() as u32,
                &raw mut error,
            )
        };
        buffers.drain(..posted as usize);
        errno("ibv_post_srq_recv", error)
    }

    /// The tokens of all receive buffers, none of them posted. Only for the
    /// first posting: a second call would make every token exist twice.
    pub fn all_recv_buffers(&self) -> Vec<RecvBuf> {
        (0..self.recv.count).map(RecvBuf).collect()
    }

    /// The most completions the queue ever holds
    pub fn entries(&self) -> usize {
        self.sizes.entries() as usize
    }

    /// Append up to [`BATCH`] completions to `out` and return their number;
    /// fewer only if the queue was found empty
    pub fn poll(&self, out: &mut Vec<Completion>) -> Call<usize> {
        let mut raw = [RawCompletion::default(); BATCH];
        // SAFETY: room for `BATCH` completions
        let got = unsafe { xr_poll(self.cq.0.as_ptr(), raw.as_mut_ptr(), BATCH as c_int) };
        let got = usize::try_from(got).map_err(|_| last("ibv_poll_cq"))?;
        out.extend(raw[..got].iter().map(|raw| Completion {
            qp: raw.qp,
            status: Status {
                code: raw.status,
                vendor: raw.vendor_error,
            },
            work: match raw.work {
                SENT => Work::Sent,
                index => {
                    let buffer = RecvBuf(index as u32);
                    let header = self.header(&buffer);
                    let immediate = raw.immediate != 0;
                    Work::Received(buffer, Arrived { header, bytes: raw.bytes, immediate })
                }
            },
        }));
        Ok(got)
    }

    /// Forget past notifications and ask for one with the next completion.
    /// Those that are in the queue already cause none.
    pub fn request_notification(&self) -> Call<()> {
        let mut events = 0;
        loop {
            let (mut cq, mut user) = (null_mut(), null_mut());
            let notifier = self.notifier.0.as_ptr();
            // SAFETY: an open notifier, whose descriptor doesn't block
            if unsafe { ibv_get_cq_event(notifier, &raw mut cq, &raw mut user) } != 0 {
                break;
            }
            events += 1;
        }
        let cq = self.cq.0.as_ptr();
        if events > 0 {
            // SAFETY: the notifier has only this queue's events
            unsafe { ibv_ack_cq_events(cq, events) };
        }
        // SAFETY: a valid queue
        errno("ibv_req_notify_cq", unsafe { xr_request_notification(cq) })
    }

    /// The next event of the device: its kind, and the queue pair or 0
    pub fn next_async(&self) -> Call<Option<(u32, u32)>> {
        let (mut kind, mut qp) = (0, 0);
        // SAFETY: an open device whose descriptor doesn't block
        let error = unsafe { xr_next_async(self.verbs.0.as_ptr(), &raw mut kind, &raw mut qp) };
        unless_empty("ibv_get_async_event", error, || (kind, qp))
    }

    /// The header at the front of a received message; meaningless beyond the
    /// bytes that were received
    fn header(&self, buffer: &RecvBuf) -> [u8; HEADER_BYTES as usize] {
        let from = self.recv.at(buffer.0, 0, HEADER_BYTES as usize);
        // SAFETY: inside of a buffer that isn't the device's now
        unsafe { from.cast::<[u8; HEADER_BYTES as usize]>().read() }
    }

    /// Copy payload out of a received message
    pub fn copy_out(&self, buffer: &RecvBuf, at: usize, bytes: &mut [u8]) {
        let from = self.recv.at(buffer.0, HEADER_BYTES as usize + at, bytes.len());
        // SAFETY: inside of a buffer that isn't the device's now; `bytes` is
        // the caller's memory, never registered
        unsafe { from.copy_to_nonoverlapping(bytes.as_mut_ptr(), bytes.len()) };
    }

    /// Copy payload into a message to send
    pub fn fill(&self, buffer: &SendBuf, at: usize, bytes: &[u8]) {
        let to = self.send.at(buffer.0, HEADER_BYTES as usize + at, bytes.len());
        // SAFETY: inside of a buffer that isn't posted: it would be out of
        // the caller's hands otherwise
        unsafe { to.copy_from_nonoverlapping(bytes.as_ptr(), bytes.len()) };
    }

    /// Make a message ready to be posted, and write its header
    pub fn message(&self, header: Header, buffer: Option<&SendBuf>) -> Send {
        let control = header.encode();
        let bytes = HEADER_BYTES + header.length;
        let Some(buffer) = buffer else {
            return Send {
                work: SENT,
                message: std::ptr::null(),
                bytes,
                copy: 1,
                control,
            };
        };
        let message = self.send.at(buffer.0, 0, bytes as usize);
        // SAFETY: as in `fill`
        unsafe { message.copy_from_nonoverlapping(control.as_ptr(), control.len()) };
        Send {
            work: SENT,
            message,
            bytes,
            copy: 0,
            control,
        }
    }
}

impl Sizes {
    /// Completions there can be at once: one for each work request
    fn entries(&self) -> u64 {
        u64::from(self.recv_buffers) + u64::from(self.connections) * u64::from(self.sends)
    }

    /// Hold them against the device's limits. Returns the entries the
    /// completion queue needs: it must never overflow, which would lose the
    /// whole context.
    fn check(&self, limits: &Limits) -> Result<c_int, OpenError> {
        let connections = u64::from(self.connections);
        let entries = self.entries();
        let memory = Buffers::bytes(self.recv_buffers, self.max_message)
            .max(Buffers::bytes(self.send_buffers, self.send_message));
        for (limit, needed, available, settings) in [
            ("max_qp", connections, limits.max_qp.into(), "max_connections"),
            ("max_qp_wr", self.sends.into(), limits.max_qp_wr.into(), "send_queue (slots)"),
            (
                "max_srq_wr",
                self.recv_buffers.into(),
                limits.max_srq_wr.into(),
                "recv_buffers (max_connections * (slots + 3))",
            ),
            (
                "max_cqe",
                entries,
                limits.max_cqe.min(c_int::MAX as u32).into(),
                "recv_buffers and max_connections * send_queue",
            ),
            ("max_mr_size", memory, limits.max_mr_size, "one pool's buffers"),
        ] {
            check_limit(limit, needed, available, settings)?;
        }
        Ok(entries as c_int)
    }
}

/// A connection's queue pair, on the context's completion queue and shared
/// receive queue
#[derive(Debug)]
pub struct Qp {
    raw: NonNull<RawQp>,
    number: u32,
    queues: Arc<Queues>,
}

// SAFETY: as for `Queues`
unsafe impl std::marker::Send for Qp {}

/// The states a connection brings its queue pair through
#[derive(Clone, Copy, Debug)]
pub enum QpState {
    Init = 1,
    Receive = 2,
    Send = 3,
}

impl Qp {
    pub fn new(queues: &Arc<Queues>) -> Call<Self> {
        Self::create(queues, INLINE_BYTES)
    }

    fn create(queues: &Arc<Queues>, inline: u32) -> Call<Self> {
        let mut number = 0;
        // SAFETY: valid objects, which the queue pair keeps alive
        let raw = unsafe {
            xr_create_qp(
                queues.pd.0.as_ptr(),
                queues.cq.0.as_ptr(),
                queues.srq.0.as_ptr(),
                queues.sizes.sends,
                inline,
                &raw mut number,
            )
        };
        let raw = non_null("ibv_create_qp", raw)?;
        Ok(Self { raw, number, queues: Arc::clone(queues) })
    }

    pub fn number(&self) -> u32 {
        self.number
    }

    /// Bring it to `state`, as the connection manager has negotiated
    pub fn move_to(&self, state: QpState, id: &CmId) -> Call<()> {
        // SAFETY: both are valid
        let error = unsafe { xr_move_qp(id.raw.as_ptr(), self.raw.as_ptr(), state as c_int) };
        errno("ibv_modify_qp", error)
    }

    /// Stop it: the device fails what is posted, and then says that it takes
    /// no more receive buffers ([`LAST_BUFFER`])
    pub fn stop(&self) -> Call<()> {
        // SAFETY: it is valid
        errno("ibv_modify_qp", unsafe { xr_stop_qp(self.raw.as_ptr()) })
    }

    /// Post messages in this order. Returns how many were posted, and why not
    /// all.
    pub fn send(&self, sends: &[Send]) -> (usize, Call<()>) {
        let mut error = 0;
        // SAFETY: `queues.message` made them: they are inside of registered
        // memory that `self.queues` keeps alive, or carry their bytes along
        let posted = unsafe {
            let key = self.queues.send.key;
            xr_post_send(self.raw.as_ptr(), key, sends.as_ptr(), sends.len() as u32, &raw mut error)
        };
        (posted as usize, errno("ibv_post_send", error))
    }
}

impl Drop for Qp {
    fn drop(&mut self) {
        // SAFETY: created by `create`, and destroyed only here
        if unsafe { ibv_destroy_qp(self.raw.as_ptr()) } != 0 {
            // The device may still use the memory: keep it for good
            std::mem::forget(Arc::clone(&self.queues));
        }
    }
}

// Kinds of `Queues::next_async`
pub const CQ_FAILED: u32 = 0;
pub const QP_FAILED: u32 = 1;
pub const QP_REQUEST_FAILED: u32 = 2;
pub const QP_ACCESS_FAILED: u32 = 3;
pub const DEVICE_FAILED: u32 = 8;
pub const SRQ_FAILED: u32 = 14;
/// The queue pair has stopped and takes no more buffers off the receive queue
pub const LAST_BUFFER: u32 = 16;

/// The source of connection events, for the IDs that belong to it
#[derive(Debug)]
pub struct Channel(NonNull<RawChannel>);

// SAFETY: librdmacm may be called from any thread
unsafe impl std::marker::Send for Channel {}
// SAFETY: as above
unsafe impl Sync for Channel {}

impl Drop for Channel {
    fn drop(&mut self) {
        // SAFETY: created by `open`, and its IDs are gone: each holds it
        unsafe { rdma_destroy_event_channel(self.0.as_ptr()) };
    }
}

/// What the connection manager reports
#[derive(Debug)]
pub struct CmEvent {
    /// The key of the ID it is about, for a request the listener's
    pub key: u64,
    pub kind: CmKind,
    /// A negative errno, or a reason of the connection manager
    pub status: i32,
    /// Of a request: how often the peer asks to repeat a message that finds
    /// no buffer
    pub rnr_retries: u32,
    /// The peer's private data, as far as a hello goes
    pub data: Vec<u8>,
}

#[derive(Debug)]
pub enum CmKind {
    AddressResolved,
    /// Not in time
    AddressTimedOut,
    RouteResolved,
    /// A peer wants to connect: the ID of the new connection, which belongs
    /// to the listener's channel
    Request(CmId),
    /// The peer accepted
    Response,
    /// The peer knows that its acceptance arrived
    Established,
    Rejected,
    Disconnected,
    /// The device is gone
    Removed,
    /// Address or route not found, peer not reached, or handshake failed
    Failed(&'static str),
    /// Of no interest
    Other,
}

impl Channel {
    pub fn open() -> Call<Arc<Self>> {
        // SAFETY: no arguments
        let raw = non_null("rdma_create_event_channel", unsafe { rdma_create_event_channel() })?;
        let channel = Self(raw);
        set_nonblocking(channel.fd()).map_err(|error| Failed { call: "fcntl", error })?;
        Ok(Arc::new(channel))
    }

    pub fn fd(&self) -> RawFd {
        // SAFETY: it is open
        unsafe { xr_channel_fd(self.0.as_ptr()) }
    }

    pub fn next(self: &Arc<Self>) -> Call<Option<CmEvent>> {
        let mut raw = RawEvent {
            id: null_mut(),
            key: 0,
            kind: 0,
            status: 0,
            rnr_retries: 0,
            data_bytes: 0,
            data: [0; HELLO_BYTES],
        };
        // SAFETY: an open channel that doesn't block, and room for the event
        let error = unsafe { xr_next_cm(self.0.as_ptr(), &raw mut raw) };
        unless_empty("rdma_get_cm_event", error, || {
            let kind = match raw.kind {
                0 => CmKind::AddressResolved,
                1 if raw.status == -libc::ETIMEDOUT => CmKind::AddressTimedOut,
                1 => CmKind::Failed("address resolution failed"),
                2 => CmKind::RouteResolved,
                3 => CmKind::Failed("no route to the peer"),
                4 => CmKind::Request(CmId {
                    raw: NonNull::new(raw.id).expect("a request has an ID"),
                    channel: Arc::clone(self),
                }),
                5 => CmKind::Response,
                6 => CmKind::Failed("the handshake failed"),
                7 => CmKind::Failed("the peer didn't answer"),
                8 => CmKind::Rejected,
                9 => CmKind::Established,
                10 => CmKind::Disconnected,
                11 => CmKind::Removed,
                _ => CmKind::Other,
            };
            let bytes = (raw.data_bytes as usize).min(raw.data.len());
            CmEvent {
                key: raw.key,
                kind,
                status: raw.status,
                rnr_retries: raw.rnr_retries,
                data: raw.data[..bytes].to_vec(),
            }
        })
    }
}

/// The connection manager's end of a connection, or a listener
#[derive(Debug)]
pub struct CmId {
    raw: NonNull<RawId>,
    channel: Arc<Channel>,
}

// SAFETY: as for `Channel`
unsafe impl std::marker::Send for CmId {}
// SAFETY: as above; the calls that change it need `&mut`, or are the kernel's
unsafe impl Sync for CmId {}

impl Drop for CmId {
    fn drop(&mut self) {
        // Waits for events that weren't acknowledged, and `next` does that at
        // once. The kernel also waits for its own messages to the peer. It
        // cancels them here, but for one case: see `Context::complete`.
        // SAFETY: created by the connection manager, and destroyed only here
        unsafe { rdma_destroy_id(self.raw.as_ptr()) };
    }
}

impl CmId {
    pub fn new(channel: &Arc<Channel>, key: u64) -> Call<Self> {
        const PORT_SPACE_TCP: c_uint = 0x0106;
        let mut raw = null_mut();
        let user = std::ptr::without_provenance_mut(key as usize);
        // SAFETY: an open channel, which the ID keeps alive; `user` is a number
        let result =
            unsafe { rdma_create_id(channel.0.as_ptr(), &raw mut raw, user, PORT_SPACE_TCP) };
        minus_one("rdma_create_id", result)?;
        Ok(Self {
            raw: non_null("rdma_create_id", raw)?,
            channel: Arc::clone(channel),
        })
    }

    pub fn bind(&self, address: SocketAddr) -> Call<()> {
        let mut address = to_storage(address);
        // SAFETY: a valid address of its family
        let result = unsafe { rdma_bind_addr(self.raw.as_ptr(), (&raw mut address).cast()) };
        minus_one("rdma_bind_addr", result)
    }

    pub fn listen(&self, backlog: u32) -> Call<()> {
        let backlog = c_int::try_from(backlog).unwrap_or(c_int::MAX);
        // SAFETY: a bound ID
        minus_one("rdma_listen", unsafe { rdma_listen(self.raw.as_ptr(), backlog) })
    }

    pub fn resolve_address(&self, peer: SocketAddr, timeout: std::time::Duration) -> Call<()> {
        let mut peer = to_storage(peer);
        let (id, peer) = (self.raw.as_ptr(), (&raw mut peer).cast());
        // SAFETY: a valid address of its family, copied by the call; no source
        let result = unsafe { rdma_resolve_addr(id, null_mut(), peer, milliseconds(timeout)) };
        minus_one("rdma_resolve_addr", result)
    }

    pub fn resolve_route(&self, timeout: std::time::Duration) -> Call<()> {
        // SAFETY: an ID with a resolved address
        let result = unsafe { rdma_resolve_route(self.raw.as_ptr(), milliseconds(timeout)) };
        minus_one("rdma_resolve_route", result)
    }

    pub fn connect(&self, hello: [u8; HELLO_BYTES], qp: &Qp) -> Call<()> {
        let id = self.raw.as_ptr();
        // SAFETY: a valid hello of this length
        let error = unsafe { xr_connect(id, hello.as_ptr(), HELLO_BYTES as u8, qp.number) };
        errno("rdma_connect", error)
    }

    pub fn accept(&self, hello: [u8; HELLO_BYTES], qp: &Qp) -> Call<()> {
        let id = self.raw.as_ptr();
        // SAFETY: a valid hello of this length
        let error = unsafe { xr_accept(id, hello.as_ptr(), HELLO_BYTES as u8, qp.number) };
        errno("rdma_accept", error)
    }

    pub fn reject(&self, hello: [u8; HELLO_BYTES]) -> Call<()> {
        let id = self.raw.as_ptr();
        // SAFETY: a valid hello of this length
        let result = unsafe { rdma_reject(id, hello.as_ptr().cast(), HELLO_BYTES as u8) };
        minus_one("rdma_reject", result)
    }

    /// Tell the peer that its acceptance arrived
    pub fn establish(&self) -> Call<()> {
        // SAFETY: a valid ID without a queue pair of its own
        minus_one("rdma_establish", unsafe { rdma_establish(self.raw.as_ptr()) })
    }

    /// Ask the peer to disconnect, or answer its request. The queue pair is
    /// the caller's to stop.
    pub fn disconnect(&self) -> Call<()> {
        // SAFETY: a valid ID
        minus_one("rdma_disconnect", unsafe { rdma_disconnect(self.raw.as_ptr()) })
    }

    /// Move it, with its pending events, to another channel, and give it a key
    pub fn adopt(&mut self, channel: &Arc<Channel>, key: u64) -> Call<()> {
        // SAFETY: both are valid. No event of the ID is unacknowledged, which
        // the call would wait for.
        let result = unsafe { rdma_migrate_id(self.raw.as_ptr(), channel.0.as_ptr()) };
        minus_one("rdma_migrate_id", result)?;
        self.channel = Arc::clone(channel);
        // SAFETY: a valid ID, which no other thread uses
        unsafe { xr_set_key(self.raw.as_ptr(), key) };
        Ok(())
    }

    /// The device it is bound to, if it is
    pub fn device(&self) -> Option<String> {
        // SAFETY: a valid ID; the name is a C string or NULL
        unsafe {
            let name = xr_id_device(self.raw.as_ptr());
            (!name.is_null()).then(|| CStr::from_ptr(name).to_string_lossy().into_owned())
        }
    }

    /// This side's address and the peer's, as far as they are known
    pub fn addresses(&self) -> [Option<SocketAddr>; 2] {
        let mut storage = [to_storage(SocketAddr::from(([0; 4], 0))); 2];
        let [local, peer] = &mut storage;
        // SAFETY: a valid ID, and room for two addresses
        unsafe { xr_id_addresses(self.raw.as_ptr(), local, peer) };
        storage.map(|storage| from_storage(&storage))
    }
}

fn to_storage(address: SocketAddr) -> libc::sockaddr_storage {
    // SAFETY: plain numbers, for which 0 is valid
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let to = &raw mut storage;
    match address {
        SocketAddr::V4(v4) => {
            let v4 = libc::sockaddr_in {
                sin_family: libc::AF_INET as libc::sa_family_t,
                sin_port: v4.port().to_be(),
                sin_addr: libc::in_addr { s_addr: u32::from(*v4.ip()).to_be() },
                sin_zero: [0; 8],
            };
            // SAFETY: the storage is large enough and aligned for any address
            unsafe { to.cast::<libc::sockaddr_in>().write(v4) };
        }
        SocketAddr::V6(v6) => {
            let v6 = libc::sockaddr_in6 {
                sin6_family: libc::AF_INET6 as libc::sa_family_t,
                sin6_port: v6.port().to_be(),
                sin6_flowinfo: v6.flowinfo(),
                sin6_addr: libc::in6_addr { s6_addr: v6.ip().octets() },
                sin6_scope_id: v6.scope_id(),
            };
            // SAFETY: as above
            unsafe { to.cast::<libc::sockaddr_in6>().write(v6) };
        }
    }
    storage
}

fn from_storage(storage: &libc::sockaddr_storage) -> Option<SocketAddr> {
    let from = &raw const *storage;
    match c_int::from(storage.ss_family) {
        libc::AF_INET => {
            // SAFETY: the family says what it is, and the storage is aligned
            let v4 = unsafe { from.cast::<libc::sockaddr_in>().read() };
            let ip = Ipv4Addr::from(u32::from_be(v4.sin_addr.s_addr));
            Some(SocketAddrV4::new(ip, u16::from_be(v4.sin_port)).into())
        }
        libc::AF_INET6 => {
            // SAFETY: as above
            let v6 = unsafe { from.cast::<libc::sockaddr_in6>().read() };
            let ip = Ipv6Addr::from(v6.sin6_addr.s6_addr);
            let port = u16::from_be(v6.sin6_port);
            Some(SocketAddrV6::new(ip, port, v6.sin6_flowinfo, v6.sin6_scope_id).into())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_survive_the_way_through_c() {
        for text in ["10.0.0.2:7001", "[fe80::1%3]:65535", "[::]:0"] {
            let address: SocketAddr = text.parse().unwrap();
            assert_eq!(from_storage(&to_storage(address)), Some(address));
        }
        // SAFETY: plain numbers
        assert_eq!(from_storage(&unsafe { std::mem::zeroed() }), None);
    }

    #[test]
    fn each_limit_is_named_with_both_values() {
        let sizes = Sizes {
            connections: 10,
            recv_buffers: 670,
            max_message: 100,
            send_buffers: 50,
            send_message: 100,
            sends: 68,
        };
        let enough = Limits {
            max_mr_size: 85_760,
            max_qp: 10,
            max_qp_wr: 68,
            max_cqe: 1350,
            max_srq_wr: 670,
        };
        assert_eq!(sizes.check(&enough).unwrap(), 1350);
        for (limits, wanted) in [
            (Limits { max_qp: 9, ..enough }, ("max_qp", 10, 9)),
            (Limits { max_qp_wr: 67, ..enough }, ("max_qp_wr", 68, 67)),
            (Limits { max_srq_wr: 669, ..enough }, ("max_srq_wr", 670, 669)),
            (Limits { max_cqe: 1349, ..enough }, ("max_cqe", 1350, 1349)),
            (Limits { max_mr_size: 85_759, ..enough }, ("max_mr_size", 85_760, 85_759)),
        ] {
            match sizes.check(&limits) {
                Err(OpenError::Limit { limit, needed, available, .. }) => {
                    assert_eq!((limit, needed, available), wanted);
                }
                other => panic!("{other:?}"),
            }
        }
    }
}
