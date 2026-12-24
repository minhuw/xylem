//! What the memif tests of `xylem-transport` and `xylem-cli` share: CPUs that
//! are free to pin a busy-polling thread to, and child processes that cannot
//! hang a test without saying where they stand

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{ErrorKind, Read, Write as _};
use std::process::{Child, Command, ExitStatus};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Longest wait for a child to say something or to exit. A run takes about a
/// second, and the servers give up by themselves after at most 30 s.
const CHILD_LIMIT: Duration = Duration::from_secs(60);
/// Longest wait for a killed child to go: one that gets no CPU cannot die
const KILL_LIMIT: Duration = Duration::from_secs(5);
const WAIT_STEP: Duration = Duration::from_millis(5);

/// Load of a CPU, in percent, up to which it counts as idle
const IDLE_PERCENT: u64 = 10;
const LOAD_SAMPLE: Duration = Duration::from_millis(500);
const LOAD_SAMPLES: usize = 10;

/// Keep the memif tests of one process apart: each allocates 512 MiB
/// `--no-huge` pools and picks its CPUs by their load. Under nextest, which
/// runs each test in a process of its own, `.config/nextest.toml` does.
pub fn serial() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// CPU numbers of a kernel list such as `0,2-3`
fn cpu_list(list: &str) -> Vec<usize> {
    list.trim()
        .split(',')
        .flat_map(|range| {
            let (first, last) = range.split_once('-').unwrap_or((range, range));
            let cpu = |s: &str| s.parse::<usize>().unwrap_or_else(|e| panic!("{list:?}: {e}"));
            cpu(first)..=cpu(last)
        })
        .collect()
}

fn allowed_cpus() -> Vec<usize> {
    let status = std::fs::read_to_string("/proc/thread-self/status").expect("read own status");
    let list = status.lines().find_map(|line| line.strip_prefix("Cpus_allowed_list:"));
    cpu_list(list.expect("Cpus_allowed_list in own status"))
}

/// The CPUs of `cpu`'s core, itself included, whether or not this process may
/// run on them
fn core_of(cpu: usize) -> Vec<usize> {
    let path = format!("/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list");
    cpu_list(&std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}")))
}

/// `(busy, all)` ticks of each CPU since boot
fn cpu_ticks() -> HashMap<usize, (u64, u64)> {
    let stat = std::fs::read_to_string("/proc/stat").expect("read /proc/stat");
    stat.lines()
        .filter_map(|line| {
            let (cpu, ticks) = line.strip_prefix("cpu")?.split_once(' ')?;
            let cpu = cpu.parse().ok()?;
            // user nice system idle iowait irq softirq steal; the guest ticks
            // after them are part of user and nice
            let ticks: Vec<u64> =
                ticks.split_whitespace().take(8).map(|n| n.parse().expect("ticks")).collect();
            let all = ticks.iter().sum::<u64>();
            Some((cpu, (all - ticks[3] - ticks[4], all)))
        })
        .collect()
}

/// Up to `most` CPUs to pin busy-polling threads to, fewer only if this
/// process may not run on that many. Both SMT threads of each one's core are
/// idle, on different cores while there are enough. Fails if the machine has
/// too few such CPUs.
///
/// A pinned thread cannot leave a CPU that something else keeps busy. With
/// core scheduling, a busy sibling is enough to keep it from running for
/// minutes, so the sibling counts even if this process may not use it.
pub fn idle_cpus(most: usize) -> Vec<usize> {
    let cores: Vec<(usize, Vec<usize>)> =
        allowed_cpus().into_iter().map(|cpu| (cpu, core_of(cpu))).collect();
    let need = most.min(cores.len());
    let mut loads = String::new();
    for _ in 0..LOAD_SAMPLES {
        let before = cpu_ticks();
        thread::sleep(LOAD_SAMPLE);
        let after = cpu_ticks();
        // None if the kernel shows no ticks of the CPU: its load is unknown
        let load = |cpu: usize| {
            let ((busy0, all0), (busy1, all1)) = (before.get(&cpu)?, after.get(&cpu)?);
            (100 * busy1.saturating_sub(*busy0)).checked_div(all1.saturating_sub(*all0))
        };
        // The last CPUs first: the workers of the other CLI tests run on the
        // first. Then those that share a core with one before them.
        let (mut first, mut shared) = (Vec::new(), Vec::new());
        loads.clear();
        for (cpu, core) in cores.iter().rev() {
            let idle =
                core.iter().all(|&cpu| load(cpu).is_some_and(|percent| percent <= IDLE_PERCENT));
            if idle && !core.iter().any(|cpu| first.contains(cpu)) {
                first.push(*cpu);
            } else if idle {
                shared.push(*cpu);
            }
            let _ = write!(loads, "\n  CPU {cpu}, its core:");
            for &cpu in core {
                let percent = load(cpu).map_or("unknown".to_string(), |load| format!("{load} %"));
                let _ = write!(loads, " {cpu} = {percent}");
            }
        }
        first.append(&mut shared);
        if first.len() >= need {
            first.truncate(need);
            return first;
        }
    }
    panic!(
        "too few idle CPUs: this test pins busy-polling threads to {need} of its {} allowed CPUs, \
         and both SMT threads of their cores must be idle (at most {IDLE_PERCENT} % busy), else \
         the threads may not run for minutes. None of {LOAD_SAMPLES} samples of {LOAD_SAMPLE:?} \
         found that many. Free some, or allow others with taskset. The last sample:{loads}",
        cores.len()
    );
}

/// What a child wrote to a pipe so far, collected by a thread
#[derive(Default)]
struct Output {
    bytes: Arc<Mutex<Vec<u8>>>,
    reader: Option<JoinHandle<()>>,
}

/// Appends to an [`Output`] whatever is written to it, at once
struct Collector(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Collector {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Output {
    fn collect(pipe: Option<impl Read + Send + 'static>) -> Self {
        let mut output = Self::default();
        if let Some(mut pipe) = pipe {
            let mut collector = Collector(Arc::clone(&output.bytes));
            output.reader = Some(thread::spawn(move || {
                std::io::copy(&mut pipe, &mut collector).expect("read a child's output");
            }));
        }
        output
    }

    /// Wait for the rest of an exited child's output
    fn finish(&mut self) {
        if let Some(reader) = self.reader.take() {
            reader.join().expect("collect a child's output");
        }
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes.lock().unwrap()).into_owned()
    }
}

/// A child process, killed if the test ends before it does
pub struct TestChild {
    name: &'static str,
    child: Child,
    stdout: Output,
    stderr: Output,
    status: Option<ExitStatus>,
}

impl TestChild {
    /// Start `command`, collecting what it writes to a stdout or stderr that
    /// is piped
    pub fn spawn(name: &'static str, command: &mut Command) -> Self {
        let mut child = command.spawn().unwrap_or_else(|e| panic!("spawn {name}: {e}"));
        let stdout = Output::collect(child.stdout.take());
        let stderr = Output::collect(child.stderr.take());
        Self {
            name,
            child,
            stdout,
            stderr,
            status: None,
        }
    }

    pub fn stdout(&self) -> String {
        self.stdout.text()
    }

    pub fn stderr(&self) -> String {
        self.stderr.text()
    }

    /// Whether the child exited; if so, all its output is collected
    fn exited(&mut self) -> Option<ExitStatus> {
        if self.status.is_none() {
            self.status = self.child.try_wait().expect("wait for a child");
            if self.status.is_some() {
                self.stdout.finish();
                self.stderr.finish();
            }
        }
        self.status
    }

    /// Wait until the child printed `line` to its stdout. Fails if it exits
    /// before that, or after [`CHILD_LIMIT`].
    pub fn wait_for_line(&mut self, line: &str) {
        let deadline = Instant::now() + CHILD_LIMIT;
        loop {
            let status = self.exited();
            if self.stdout().lines().any(|printed| printed.trim() == line) {
                return;
            }
            if let Some(status) = status {
                panic!("{} ended before it printed {line}: {status}", self.name);
            }
            if Instant::now() >= deadline {
                expired(&format!("{} did not print {line}", self.name), &[self]);
            }
            thread::sleep(WAIT_STEP);
        }
    }

    /// Write `line` to the child's stdin, a pipe; one that has exited by
    /// itself does not need it
    pub fn tell(&mut self, line: &str) {
        let stdin = self.child.stdin.as_mut().expect("the child's stdin is a pipe");
        match stdin.write_all(format!("{line}\n").as_bytes()) {
            Err(e) if e.kind() != ErrorKind::BrokenPipe => panic!("tell {}: {e}", self.name),
            _ => {}
        }
    }

    /// Wait until the child exits. After [`CHILD_LIMIT`], fails with the
    /// state of its threads and of those of `others`.
    pub fn wait(&mut self, others: &[&TestChild]) -> ExitStatus {
        let deadline = Instant::now() + CHILD_LIMIT;
        loop {
            if let Some(status) = self.exited() {
                return status;
            }
            if Instant::now() >= deadline {
                let children: Vec<&TestChild> =
                    std::iter::once(&*self).chain(others.iter().copied()).collect();
                expired(&format!("{} did not exit", self.name), &children);
            }
            thread::sleep(WAIT_STEP);
        }
    }
}

impl Drop for TestChild {
    fn drop(&mut self) {
        if self.status.is_some() {
            return;
        }
        let _ = self.child.kill();
        let deadline = Instant::now() + KILL_LIMIT;
        while matches!(self.child.try_wait(), Ok(None)) {
            if Instant::now() >= deadline {
                eprintln!(
                    "{} (pid {}) is still there {KILL_LIMIT:?} after SIGKILL",
                    self.name,
                    self.child.id()
                );
                return;
            }
            thread::sleep(WAIT_STEP);
        }
    }
}

/// A thread's name, state, last CPU and `/proc/PID/task/TID/schedstat`
struct ThreadState {
    name: String,
    state: String,
    cpu: String,
    schedstat: String,
}

impl ThreadState {
    /// Time on a CPU in ns, the first field of schedstat
    fn run_ns(&self) -> Option<u64> {
        self.schedstat.split_whitespace().next()?.parse().ok()
    }
}

/// The threads of `pid`, by ID; none of a process that is gone
fn threads(pid: u32) -> Vec<(u32, ThreadState)> {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    let mut threads: Vec<_> = tasks
        .filter_map(|task| {
            let task = task.ok()?;
            let read = |file: &str| std::fs::read_to_string(task.path().join(file)).ok();
            // TID (NAME) STATE ..., where NAME may hold anything; the CPU is
            // field 39
            let stat = read("stat")?;
            let (name, fields) = stat.split_once('(')?.1.rsplit_once(')')?;
            let fields: Vec<&str> = fields.split_whitespace().collect();
            let state = ThreadState {
                name: name.to_string(),
                state: fields.first()?.to_string(),
                cpu: fields.get(36)?.to_string(),
                schedstat: read("schedstat")?.trim().to_string(),
            };
            Some((task.file_name().to_str()?.parse().ok()?, state))
        })
        .collect();
    threads.sort_by_key(|&(tid, _)| tid);
    threads
}

/// Fail because `what` within the limit, telling a thread that gets no CPU
/// from one that hangs
fn expired(what: &str, children: &[&TestChild]) -> ! {
    let sample = Duration::from_secs(1);
    let before: Vec<_> = children.iter().map(|child| threads(child.child.id())).collect();
    thread::sleep(sample);
    let mut report = String::new();
    for (child, before) in children.iter().zip(before) {
        let pid = child.child.id();
        let after = threads(pid);
        let _ = write!(report, "\n{} (pid {pid}):", child.name);
        // A zombie: the test has not waited for it yet
        if after.iter().all(|(_, thread)| thread.state == "Z") {
            report += " exited";
        }
        for (tid, now) in after {
            let ran = before
                .iter()
                .find(|&&(id, _)| id == tid)
                .and_then(|(_, then)| now.run_ns()?.checked_sub(then.run_ns()?))
                .map_or("?".to_string(), |ns| format!("{:.1}", ns as f64 / 1e6));
            let _ = write!(
                report,
                "\n  {tid} {}: state {}, CPU {}, ran {ran} ms of the last {sample:?}, schedstat {}",
                now.name, now.state, now.cpu, now.schedstat
            );
        }
        for (pipe, output) in [("stdout", &child.stdout), ("stderr", &child.stderr)] {
            let text = output.text();
            if !text.is_empty() {
                let _ = write!(report, "\n  its {pipe}:\n{text}");
            }
        }
    }
    panic!(
        "{what} within {CHILD_LIMIT:?}. A thread in state R that ran for about 0 ms gets no CPU: \
         something else has it, and the code may be right. Any other hangs by itself. (schedstat: \
         ns run, ns waited for a CPU, times run.){report}"
    );
}
