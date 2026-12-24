//! One descriptor for everything a context can be woken by: an epoll set that
//! is itself pollable, with a timer for the time limits

use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::time::Duration;

#[derive(Debug)]
pub struct Sleeper {
    set: OwnedFd,
    timer: OwnedFd,
}

/// Descriptors looked at in one go; the rest is found the next time
const READY: usize = 16;
const TIMER: u64 = u64::MAX;

fn own(fd: RawFd) -> io::Result<OwnedFd> {
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a system call has just returned it, and nothing else owns it
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn check(result: libc::c_int) -> io::Result<()> {
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Make calls that read from `fd` return EAGAIN instead of waiting
pub fn set_nonblocking(fd: RawFd) -> io::Result<()> {
    // SAFETY: no pointers
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    check(flags)?;
    // SAFETY: no pointers
    check(unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) })
}

/// Wait until `fd` is readable; false if the time is over first, or if a
/// signal ended the wait: the caller waits again for the time that is left
pub fn wait_readable(fd: RawFd, timeout: Duration) -> io::Result<bool> {
    let mut poll = libc::pollfd { fd, events: libc::POLLIN, revents: 0 };
    let ms = timeout.as_millis().clamp(1, i32::MAX as u128) as libc::c_int;
    // SAFETY: one valid `pollfd`
    let ready = unsafe { libc::poll(&raw mut poll, 1, ms) };
    match check(ready) {
        Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(false),
        checked => checked.map(|()| ready > 0),
    }
}

impl Sleeper {
    pub fn new() -> io::Result<Self> {
        // SAFETY: no pointers
        let set = own(unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) })?;
        // SAFETY: no pointers
        let timer = own(unsafe {
            libc::timerfd_create(libc::CLOCK_MONOTONIC, libc::TFD_CLOEXEC | libc::TFD_NONBLOCK)
        })?;
        let sleeper = Self { set, timer };
        sleeper.add(sleeper.timer.as_raw_fd(), TIMER)?;
        Ok(sleeper)
    }

    pub fn fd(&self) -> BorrowedFd<'_> {
        self.set.as_fd()
    }

    /// Wake up while `fd` is readable, and call it `name`
    pub fn add(&self, fd: RawFd, name: u64) -> io::Result<()> {
        let mut event = libc::epoll_event { events: libc::EPOLLIN as u32, u64: name };
        let set = self.set.as_raw_fd();
        // SAFETY: one valid event, which the call copies
        check(unsafe { libc::epoll_ctl(set, libc::EPOLL_CTL_ADD, fd, &raw mut event) })
    }

    pub fn remove(&self, fd: RawFd) -> io::Result<()> {
        let set = self.set.as_raw_fd();
        // SAFETY: this operation takes no event
        check(unsafe { libc::epoll_ctl(set, libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut()) })
    }

    /// The names of descriptors that are readable now, without the timer
    pub fn ready(&self) -> io::Result<impl Iterator<Item = u64>> {
        let mut events = [libc::epoll_event { events: 0, u64: TIMER }; READY];
        let set = self.set.as_raw_fd();
        // SAFETY: room for `READY` events
        let n = unsafe { libc::epoll_wait(set, events.as_mut_ptr(), READY as libc::c_int, 0) };
        if n < 0 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
        let n = usize::try_from(n).unwrap_or(0);
        Ok(events.into_iter().take(n).map(|event| event.u64).filter(|name| *name != TIMER))
    }

    /// Wake up after this time as well, or not (`None`). Setting it also
    /// ends the last one's being readable.
    pub fn set_timer(&self, after: Option<Duration>) -> io::Result<()> {
        // Zero would switch it off
        let after = after.map_or(Duration::ZERO, |after| after.max(Duration::from_nanos(1)));
        let spec = libc::itimerspec {
            it_interval: libc::timespec { tv_sec: 0, tv_nsec: 0 },
            it_value: libc::timespec {
                tv_sec: after.as_secs() as libc::time_t,
                tv_nsec: after.subsec_nanos() as libc::c_long,
            },
        };
        let timer = self.timer.as_raw_fd();
        // SAFETY: one valid timer value; the old one isn't asked for
        check(unsafe { libc::timerfd_settime(timer, 0, &raw const spec, std::ptr::null_mut()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    #[test]
    fn the_timer_wakes_and_is_no_name() {
        let sleeper = Sleeper::new().unwrap();
        let set = sleeper.fd().as_raw_fd();
        assert!(!wait_readable(set, Duration::from_millis(1)).unwrap());
        sleeper.set_timer(Some(Duration::ZERO)).unwrap();
        assert!(wait_readable(set, Duration::from_secs(5)).unwrap());
        assert_eq!(sleeper.ready().unwrap().count(), 0);
        sleeper.set_timer(None).unwrap();
        assert!(!wait_readable(set, Duration::from_millis(1)).unwrap());
    }

    #[test]
    fn a_signal_ends_a_wait_early_without_an_error() {
        extern "C" fn ignore(_: libc::c_int) {}
        // SAFETY: a valid action, whose handler touches nothing
        let installed = unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = ignore as extern "C" fn(libc::c_int) as usize;
            libc::sigaction(libc::SIGUSR1, &raw const action, std::ptr::null_mut())
        };
        assert_eq!(installed, 0);
        // SAFETY: no arguments
        let waiting = unsafe { libc::pthread_self() };
        let done = AtomicBool::new(false);
        let (limit, started) = (Duration::from_secs(60), Instant::now());
        let ready = std::thread::scope(|scope| {
            scope.spawn(|| {
                // Some end, so that a wait which starts over ends too, if late
                for _ in (0..10_000).take_while(|_| !done.load(Ordering::Relaxed)) {
                    std::thread::sleep(Duration::from_millis(1));
                    // SAFETY: the waiting thread joins this one before it ends
                    unsafe { libc::pthread_kill(waiting, libc::SIGUSR1) };
                }
            });
            let ready = wait_readable(Sleeper::new().unwrap().fd().as_raw_fd(), limit);
            done.store(true, Ordering::Relaxed);
            ready
        });
        assert!(!ready.unwrap() && started.elapsed() < limit);
    }
}
