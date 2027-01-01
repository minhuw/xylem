use anyhow::Context;
use clap::{CommandFactory, Parser, Subcommand};
use clap_complete::{generate, Shell};
use schemars::schema_for;
use serde_json::json;
use std::collections::HashMap;
use std::io::{self, IsTerminal};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::TryRecvError::Empty;
use std::sync::{mpsc, Arc, Mutex, PoisonError};
use std::time::Duration;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};
use xylem_cli::multi_protocol::MultiProtocol;
use xylem_cli::scan::{Block, Look, Measurement, Search};
use xylem_core::stats::{SamplingPolicy, TupleStatsCollector};
use xylem_core::threading::affinity::with_scan_controller_affinity;
use xylem_core::threading::worker::{unix_time_us, ScanBucket, SCAN_STOP};
use xylem_core::threading::{
    CpuPinning, FailureSource, IdleHoldBarrier, LostConnections, MeasurementHook, StartTicket,
    ThreadingRuntime, Worker, WorkerConfig, WorkerFailure,
};
use xylem_core::threading::{PreloadTicket, RunAbort, StartGate};
use xylem_core::traffic_group::{PolicyConfig, TrafficGroup};
use xylem_transport::{TcpTransportFactory, UdpTransportFactory};

use output::failure::{write_failure_report, FailureReport, ThreadAccount};
use xylem_cli::{completions, config, output, thresholds};

use config::ProfileConfig;
use thresholds::Verdict;

/// Exit statuses, shown after the options in `--help`
const EXIT_STATUS_HELP: &str = "\
Exit status:
  0  The run passed its validity checks and thresholds, or none applied
  1  Error, including an invalid profile or unwritable result files
  2  The run exceeded a default timeout limit or failed a [thresholds] check
  3  Invalid run: a [validity] check failed, so the results do not describe
     the configured load (takes precedence over 2)
Result files are written before the exit with 2 or 3.";

/// Xylem: Reproducible latency measurement tool
///
/// Xylem uses TOML configuration files (profiles) to define experiments.
/// This ensures reproducibility and simplifies complex workload specifications.
///
/// Example usage:
///   xylem -P tests/redis/redis-get-zipfian.toml
///   xylem -P profiles/http-spike.toml --set traffic_groups.0.target=192.168.1.100:8080
///   xylem -P profiles/memcached-ramp.toml --set experiment.duration=120s --set experiment.seed=12345
///   xylem -P tests/redis/redis-bench.toml --set traffic_groups.0.connections_per_thread=50
///   xylem completions bash > ~/.local/share/bash-completion/completions/xylem
///
/// Override any config value using dot notation:
/// ```text
///   --set traffic_groups.0.target=127.0.0.1:6379
///   --set traffic_groups.0.protocol=redis
///   --set traffic_groups.0.protocol_config.keys.n=1000000
///   --set traffic_groups.0.threads=[0,1,2,3]
/// ```
///
/// See profiles/ directory for example configurations.
#[derive(Parser)]
#[command(name = "xylem")]
#[command(version, about = "Latency measurement tool with config-first design", long_about = None)]
#[command(after_help = EXIT_STATUS_HELP)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    /// Path to TOML profile configuration file
    #[arg(short = 'P', long)]
    profile: Option<PathBuf>,

    /// Override any configuration value using dot notation (can be specified multiple times)
    ///
    /// Examples:
    ///   --set traffic_groups.0.target=127.0.0.1:6379
    ///   --set traffic_groups.0.protocol=redis
    ///   --set experiment.duration=60s
    ///   --set experiment.seed=999
    ///   --set traffic_groups.0.protocol_config.keys.n=1000000
    ///   --set traffic_groups.0.protocol_config.keys.strategy=zipfian
    ///   --set traffic_groups.0.threads=[0,1,2,3]
    ///   --set output.file=/tmp/results.json
    // The text above is also what --help prints, so an escaped `[` would show
    #[allow(rustdoc::broken_intra_doc_links)]
    #[arg(long = "set", value_name = "KEY=VALUE")]
    set: Vec<String>,

    /// Log level (trace, debug, info, warn, error)
    #[arg(short = 'l', long, default_value = "info", global = true)]
    log_level: String,
}

#[derive(Subcommand)]
enum Commands {
    /// Generate shell completions
    Completions {
        /// Shell to generate completions for
        #[arg(value_enum)]
        shell: Shell,
    },

    /// Generate JSON Schema for configuration files
    Schema,

    /// List all valid config paths for --set flag (used by shell completions)
    #[command(hide = true)]
    CompletePaths,
}

fn main() {
    // Disable anyhow backtrace capture for cleaner error messages
    std::env::set_var("RUST_LIB_BACKTRACE", "0");

    let cli = Cli::parse();

    // Initialize tracing: colours only on a terminal, so a piped or
    // redirected log stays plain text
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| cli.log_level.clone().into()),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(io::stdout)
                .with_ansi(io::stdout().is_terminal()),
        )
        .init();

    let result = match cli.command {
        Some(Commands::Completions { shell }) => {
            let bin_name = "xylem";
            let mut cmd = Cli::command();
            match shell {
                Shell::Bash => {
                    println!("{}", completions::generate_bash_completion(&mut cmd, bin_name));
                }
                Shell::Zsh => {
                    println!("{}", completions::generate_zsh_completion(&mut cmd, bin_name));
                }
                _ => {
                    // For other shells, fall back to clap's default generator
                    generate(shell, &mut cmd, bin_name.to_string(), &mut io::stdout());
                }
            }
            Ok(())
        }
        Some(Commands::Schema) => {
            let schema = schema_for!(ProfileConfig);
            match serde_json::to_string_pretty(&schema) {
                Ok(schema_json) => {
                    println!("{}", schema_json);
                    Ok(())
                }
                Err(e) => Err(e.into()),
            }
        }
        Some(Commands::CompletePaths) => {
            let paths = completions::get_config_paths();
            for path in paths {
                println!("{}", path);
            }
            Ok(())
        }
        None => {
            // No subcommand provided - check if profile flag is set
            if let Some(profile) = cli.profile {
                // Run the experiment; it has written every result file
                // before a failed verdict exits
                run_experiment(profile, cli.set).map(exit_on_failed_verdict)
            } else {
                // No profile provided - show help
                let mut cmd = Cli::command();
                if let Err(e) = cmd.print_help() {
                    eprintln!("Error printing help: {}", e);
                }
                std::process::exit(1);
            }
        }
    };

    // Handle errors with clean, user-friendly messages
    if let Err(err) = result {
        eprintln!("Error: {}", err);

        // Show error chain if available
        let mut source = err.source();
        while let Some(cause) = source {
            eprintln!("  Caused by: {}", cause);
            source = cause.source();
        }

        std::process::exit(1);
    }
}

/// Exit with the status of a verdict other than pass
fn exit_on_failed_verdict(verdict: Verdict) {
    if verdict != Verdict::Pass {
        let _ = io::Write::flush(&mut io::stdout());
        std::process::exit(verdict.exit_code());
    }
}

/// What a worker thread reports besides its stats: its NIC clock
/// calibration, if any, its thread ID with each connection's local address
/// and byte counts, and any opt-in payload verification reports per group
type WorkerReport = (
    Option<output::NicClockCalibration>,
    (usize, Vec<xylem_core::connection::ConnectionReport>),
    Vec<(usize, xylem_common::VerificationReport, Option<u64>)>,
);

type WorkerResult = ((TupleStatsCollector, (WorkerReport, Vec<bool>)), output::WorkerThread);
type ScanWorker<'a> = (
    &'a mpsc::Sender<Event>,
    &'a [(usize, TrafficGroup)],
    &'a SamplingPolicy,
    Option<Duration>,
    &'a config::ProtocolConfig,
    bool,
);
type Next = (StartTicket, PolicyConfig, Option<u64>, Option<Duration>, Duration);
enum Event {
    Bucket(usize, Arc<AtomicU64>, ScanBucket),
    Done(Box<LoadReport>),
}
type LoadReport = (WorkerResult, bool, RunAbort, mpsc::Sender<Next>, Option<u64>, Option<u64>);

const CURVE_COMPLETE: &str = "The curve is complete.";
type Job = (f64, Option<u64>, Option<Duration>, Duration, Option<&'static str>);
fn next_load(
    config: &mut ProfileConfig,
    completed: usize,
    previous: Option<(f64, Measurement<'_>)>,
    exhausted: bool,
    plan: &mut Search,
    elapsed: Duration,
) -> Result<Job, (&'static str, Verdict)> {
    if exhausted {
        return Err(("The drain timed out.", Verdict::InvalidRun));
    }
    let scan = config.scan.as_ref().unwrap();
    let seed = config.experiment.seed;
    let (next, reason) = match (previous, &scan.rates) {
        (Some((_, m)), Some(_)) if m.outcome.name == "fault" => {
            return Err(("The load reported a fault.", Verdict::InvalidRun))
        }
        (_, Some(list)) => {
            let rate = *list.get(completed).ok_or(("The list is complete.", Verdict::Pass))?;
            (rate, None)
        }
        (None, _) => (plan.start(scan), None),
        (Some((rate, m)), _) => {
            let (rate, why) = plan
                .advance(rate, seed.unwrap_or_default(), m)
                .map_err(|why| (why, Verdict::InvalidRun))?
                .ok_or((CURVE_COMPLETE, Verdict::Pass))?;
            (rate, Some(why))
        }
    };
    let e = &config.experiment;
    let cap = plan.cap(e.duration.unwrap());
    let warmup = if completed == 0 || scan.rates.is_some() {
        e.warmup
    } else {
        // In two Masstree scans (Linux and ntcp) on 2026-12-31, only one of 26
        // curve loads still showed a sustained slow start after 3 s of warm-up.
        // The wide interval flagged that transition from 80% to 40% on Linux.
        e.warmup.min(Duration::from_secs(if plan.role == "search" { 2 } else { 3 }))
    };
    let reserved = elapsed + warmup + cap + e.drain_timeout;
    if scan.max_duration.is_some_and(|max| reserved > max) {
        if plan.retry {
            return Err((
                "The full-duration retry would exceed max_duration.",
                Verdict::InvalidRun,
            ));
        }
        return Err(("The next load would exceed max_duration.", Verdict::Pass));
    }
    match &mut config.traffic_groups[0].traffic_policy {
        PolicyConfig::FixedRate { rate, .. } | PolicyConfig::Poisson { rate, .. } => *rate = next,
        _ => unreachable!(),
    }
    let seed = seed.map(|s| xylem_core::seed::derive_seed(s, &format!("scan/{completed}")));
    Ok((next, seed, scan.accuracy.map(|_| cap), warmup, reason))
}

fn run_scan(
    config: &mut ProfileConfig,
    mut rate: f64,
    mut plan: Search,
    count: usize,
    accounts: &Mutex<Vec<ThreadAccount>>,
    rx: mpsc::Receiver<Event>,
) -> anyhow::Result<Verdict> {
    let start = std::time::Instant::now();
    let mut loads = Vec::new();
    let path = config.output.file.clone();
    let mut warmup = config.experiment.warmup;
    let search = config.scan.as_ref().unwrap().search_from.is_some();
    loop {
        let width = config.stats.bucket_duration;
        let tick = width.as_nanos() as u64;
        let duration = config.experiment.duration.unwrap();
        let cap = plan.cap(duration);
        let end = (cap.as_nanos() / width.as_nanos()) as usize;
        let mut cap_blocked = false;
        let mut reports = Vec::new();
        let mut look = Look::default();
        let mut bins = vec![(0.0, 0.0); end];
        let mut seen = vec![(0, false); end];
        let mut blocks = vec![Block::new(); if search { end } else { 48 }];
        let mut chosen = None;
        while reports.len() < count {
            let event = rx.recv()?;
            let (k, deadline, bucket) = match event {
                Event::Done(r) => {
                    reports.push(*r);
                    continue;
                }
                Event::Bucket(k, d, b) => (k, d, b),
            };
            if chosen.is_some() || k > end {
                continue;
            }
            let b = (k - 1) / (end / blocks.len());
            look.record_bucket(&mut blocks, b, &bucket);
            let seconds = width.as_secs_f64();
            bins[k - 1].0 = k as f64 * seconds;
            bins[k - 1].1 += bucket.backlog as f64 / rate;
            // A faster worker may already have reported a later, blocked bucket.
            let (workers, blocked) = &mut seen[k - 1];
            *workers += 1;
            *blocked |= bucket.cap_blocked;
            if *workers != count {
                continue;
            }
            cap_blocked |= *blocked;
            if look.decide(&bins[..k], &blocks[..=b], config, &plan, k == end, cap_blocked) {
                // At least one bucket more, and none before the last that a worker has entered
                let last = |seen: u64| (seen & !SCAN_STOP).max(k as u64 + 1).min(end as u64);
                let seen = deadline
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |seen| {
                        Some(last(seen) | SCAN_STOP)
                    })
                    .unwrap();
                chosen = Some(Duration::from_nanos(last(seen) * tick));
            }
        }
        let number = loads.len() + 1;
        if let Some(chosen) = chosen {
            for (((stats, _), thread), ..) in &reports {
                let end = stats.measurement_end_ns().unwrap();
                let measured = Duration::from_nanos(end - stats.experiment_start_ns());
                anyhow::ensure!(
                    measured == chosen,
                    "Load {number}, worker {} measured {measured:?} instead of {chosen:?}",
                    thread.thread_id
                );
            }
        }
        reports.sort_by_key(|((_, thread), ..)| thread.thread_id);
        let exhausted = reports.iter().any(|(_, exhausted, ..)| *exhausted);
        let abort = reports[0].2.clone();
        let warmup_start = reports.iter().filter_map(|(.., start, _)| *start).min();
        let drain_end = reports.iter().filter_map(|(.., end)| *end).max();
        let (results, replies): (Vec<_>, Vec<_>) =
            reports.into_iter().map(|(result, _, _, next, ..)| (result, next)).unzip();
        let group = &config.traffic_groups[0];
        let accounts =
            std::mem::take(&mut *accounts.lock().unwrap_or_else(PoisonError::into_inner));
        let target = (group.target.clone(), group.protocol.clone());
        let file = path.with_extension(format!("load-{number:02}.json"));
        let measured = chosen.unwrap_or(cap);
        config.experiment.duration = Some(measured);
        let configured = std::mem::replace(&mut config.experiment.warmup, warmup);
        let finished = finish_load(config, results, accounts, target, &file);
        config.experiment.warmup = configured;
        config.experiment.duration = Some(duration);
        let (result, sorted, written) = finished?;
        let (role, share) = (plan.role, plan.share);
        let elapsed = start.elapsed();
        let outcome = result.outcome.unwrap();
        let cap_blocked_sends: u64 =
            result.worker_threads.iter().map(|w| w.cap_blocked_sends).sum();
        let cap_blocked = (search && cap_blocked) || cap_blocked_sends > 0;
        let measurement = Measurement {
            look: &look,
            outcome: &outcome,
            timed_out: result.global.requests.timed_out,
            cap_blocked,
            duration: measured,
            shortened: chosen.is_some_and(|d| d < plan.full_duration(duration)),
        };
        let next =
            next_load(config, number, Some((rate, measurement)), exhausted, &mut plan, elapsed);
        let reason = match next {
            Ok((r, .., Some(why))) => format!("{why}. Next {} load at {r}.", plan.role),
            Ok((r, ..)) => format!("The next listed rate is {r}."),
            Err((reason, _)) => reason.to_owned(),
        };
        loads.push(serde_json::json!({"file": file.file_name().unwrap().to_str(), "rate": rate,
            "warmup_start_unix_us": warmup_start,
            "start_unix_us": result.experiment.actual_load_loop_start_unix_us,
            "end_unix_us": result.experiment.actual_load_loop_end_unix_us,
            "drain_end_unix_us": drain_end,
            "sorted_unix_us": sorted,
            "written_unix_us": written,
            "client_late_sends": result.global.requests.client_late_sends(),
            "pdu_wait_upper_estimate": result.global.requests.pdu_wait_upper_estimate,
            "outcome": outcome.name, "next": reason}));
        if config.scan.as_ref().unwrap().accuracy.is_some() {
            let fields = scan_accuracy_fields(role, share, &look, &outcome, cap_blocked);
            let entry = loads.last_mut().unwrap().as_object_mut().unwrap();
            entry.extend(fields.as_object().unwrap().clone());
            if search {
                entry.insert("duration_secs".into(), measured.as_secs_f64().into());
                entry.insert("cap_blocked_sends".into(), cap_blocked_sends.into());
            }
        }
        write_index(config, &loads, &plan, next.err())?;
        if let Err((_, status)) = next {
            return Ok(status);
        }
        let (seed, cap);
        (rate, seed, cap, warmup, _) = next.unwrap();
        for (reply, ticket) in replies.into_iter().zip(StartGate::tickets(count, abort)) {
            reply
                .send((ticket, config.traffic_groups[0].traffic_policy.clone(), seed, cap, warmup))
                .map_err(|_| anyhow::anyhow!("Scan worker stopped"))?;
        }
    }
}

fn scan_accuracy_fields(
    role: &str,
    share: Option<f64>,
    look: &Look,
    outcome: &output::Outcome,
    cap_blocked: bool,
) -> serde_json::Value {
    let latency = |p50: Option<[f64; 3]>, p99: Option<[f64; 3]>| {
        json!({
            "p50_us": p50.map(|p| p[0]),
            "p50_low_us": p50.map(|p| p[1]),
            "p50_high_us": p50.map(|p| p[2]),
            "p99_us": p99.map(|p| p[0]),
            "p99_low_us": p99.map(|p| p[1]),
            "p99_high_us": p99.map(|p| p[2]),
        })
    };
    let mut fields = latency(look.p50, look.p99);
    fields["role"] = role.into();
    fields["share"] = share.into();
    fields["accuracy_reached"] = (look.reached && outcome.name == "good" && !cap_blocked).into();
    fields["decisions"] = json!(look.decisions);
    if !look.operations.is_empty() {
        fields["operations"] = look
            .operations
            .iter()
            .map(|op| {
                let mut entry = latency(op.p50, op.p99);
                entry["name"] = op.name.into();
                entry
            })
            .collect();
    }
    fields
}

fn rate_counts(loads: &[serde_json::Value]) -> Vec<serde_json::Value> {
    let mut attempts: Vec<_> = loads
        .iter()
        .map(|load| (load["rate"].as_f64().unwrap(), load["outcome"].as_str().unwrap()))
        .collect();
    attempts.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    attempts
        .chunk_by(|a, b| a.0 == b.0)
        .map(|group| {
            let count = |name: &str| group.iter().filter(|(_, outcome)| *outcome == name).count();
            json!({
                "rate": group[0].0, "good": count("good"), "over": count("over"),
                "invalid": count("invalid"), "failed": count("failed"),
                "fault": count("fault"), "undecided": count("undecided"),
            })
        })
        .collect()
}

fn write_index(
    config: &ProfileConfig,
    loads: &[serde_json::Value],
    plan: &Search,
    ended: Option<(&str, Verdict)>,
) -> anyhow::Result<()> {
    let path = &config.output.file;
    let mut top = json!({"loads":loads,"ended":ended.map(|e| e.0)});
    let scan = config.scan.as_ref().unwrap();
    if scan.accuracy.is_some() {
        top["limit"] = plan.limit_found.then_some(plan.low).into();
        let invalid = matches!(ended, Some((_, Verdict::InvalidRun)));
        let bracket = plan.confirmed_bracket().filter(|_| !invalid);
        top["limit_confirmed"] = bracket.is_some().into();
        if scan.search_from.is_some() {
            top["rate_counts"] = rate_counts(loads).into();
            top["curve_complete"] = matches!(ended, Some((CURVE_COMPLETE, Verdict::Pass))).into();
            top["limit_bracket"] = bracket
                .map(|(low, high, relative_gap)| {
                    json!({
                        "low": low,
                        "high": high,
                        "relative_gap": relative_gap,
                        "mixed_rates": plan.mixed_rates(),
                    })
                })
                .into();
        }
        top["loads_affect_each_other"] = plan.affected.into();
    }
    let temp = path.with_extension("json.tmp");
    std::fs::write(&temp, serde_json::to_vec_pretty(&json!({"scan":top}))?)?;
    Ok(std::fs::rename(temp, path)?)
}

/// Build one protocol per traffic group on this worker.
fn worker_protocols(
    config: &ProfileConfig,
    thread_id: usize,
    groups: &[(usize, TrafficGroup)],
) -> anyhow::Result<HashMap<usize, MultiProtocol>> {
    let mut protocols = HashMap::new();
    for (group_id, group) in groups {
        // Repeated entries add connections, all sharing the same protocol.
        if let std::collections::hash_map::Entry::Vacant(slot) = protocols.entry(*group_id) {
            let typed = &config.protocol_configs[*group_id];
            let seed = config.experiment.seed;
            let mut protocol = MultiProtocol::for_worker(typed, group, thread_id, seed)?;
            let scan_load = config.scan.as_ref().map(|_| 0);
            protocol.prepare_measurement(typed, group, thread_id, seed, scan_load)?;
            slot.insert(protocol);
        }
    }
    Ok(protocols)
}

fn run_experiment(profile: PathBuf, set: Vec<String>) -> anyhow::Result<Verdict> {
    let lifecycle = xylem_core::stats::PhaseCost::process();
    tracing::info!("Xylem latency measurement tool (config-first mode)");
    tracing::info!("Loading profile: {}", profile.display());

    // Load and parse profile configuration with overrides
    let mut config = if set.is_empty() {
        // No overrides, just load and validate
        let mut config = ProfileConfig::from_file(&profile)?;
        config.validate()?;
        config
    } else {
        // Apply --set overrides
        ProfileConfig::from_file_with_overrides(&profile, &set)?
    };
    // One seed for the whole run, so that a run can be repeated from its
    // output. 53 bits fit a TOML integer and every JSON reader's numbers.
    let seed = *config.experiment.seed.get_or_insert_with(|| rand::random::<u64>() >> 11);

    // Display experiment configuration
    tracing::info!("=== Experiment Configuration ===");
    tracing::info!("Name: {}", config.experiment.name);
    if let Some(desc) = &config.experiment.description {
        tracing::info!("Description: {}", desc);
    }
    tracing::info!("Seed: {seed} (set experiment.seed to it to repeat the run's draws)");
    if let Some(duration) = config.experiment.duration {
        tracing::info!("Duration: {:?}", duration);
    } else {
        tracing::info!("Duration: unbounded (byte-limited stream)");
    }
    if !config.experiment.warmup.is_zero() {
        tracing::info!("Warmup: {:?}", config.experiment.warmup);
    }
    if !config.experiment.idle_hold.is_zero() {
        tracing::info!("Idle hold: {:?}", config.experiment.idle_hold);
    }

    // Display traffic groups information
    tracing::info!("Traffic groups: {}", config.traffic_groups.len());
    for (i, group) in config.traffic_groups.iter().enumerate() {
        tracing::info!(
            "  Group {}: '{}' -> {} ({}) - threads: {:?}, conns/thread: {}, sampling: {:?}",
            i,
            group.name,
            group.target,
            group.protocol,
            group.threads,
            group.connections_per_thread,
            group.sampling_policy
        );
    }

    // Log per-group protocol configs
    for (i, group) in config.traffic_groups.iter().enumerate() {
        if let Some(ref protocol_config) = group.protocol_config {
            tracing::info!(
                "Traffic group {} '{}' protocol_config: {}",
                i,
                group.name,
                xylem_cli::config::redacted_protocol_config(protocol_config)
            );
        }
    }
    tracing::info!("================================");

    // Fail before any worker starts when a group's NIC cannot provide the
    // hardware timestamps it requires; a worker's error would only surface
    // once every other thread finished its run
    #[cfg(target_os = "linux")]
    for (i, group) in config.traffic_groups.iter().enumerate() {
        timestamp_config(&group.timestamps).check().with_context(|| {
            format!("Traffic group {} '{}' sets timestamps = {}", i, group.name, group.timestamps)
        })?;
    }

    let duration = config.experiment.duration;
    // All workers must cross the warmup boundary the same way.
    let continuous = config.traffic_groups.iter().zip(&config.protocol_configs).all(|(g, p)| {
        !matches!(g.traffic_policy, PolicyConfig::ClosedLoop)
            && !matches!(p, config::ProtocolConfig::Stream(s) if s.bytes.is_some())
    });

    // Extract thread assignment from traffic groups
    let thread_assignment =
        xylem_core::traffic_group::ThreadGroupAssignment::from_configs(&config.traffic_groups);
    let thread_ids = thread_assignment.thread_ids();
    let _num_threads = thread_ids.len();
    let idle_hold_barrier = (!config.experiment.idle_hold.is_zero() && thread_ids.len() > 1)
        .then(|| Arc::new(IdleHoldBarrier::new(thread_ids.len())));

    // Configure CPU pinning based on thread IDs
    // Thread IDs are used directly as CPU core IDs for pinning
    let cpu_pinning = if thread_ids.is_empty() {
        CpuPinning::None
    } else {
        // Thread IDs map directly to CPU cores
        // e.g., threads = [2, 3, 4] pins to cores 2, 3, 4
        tracing::info!("CPU pinning enabled for cores: {:?}", thread_ids);
        CpuPinning::Auto
    };

    // Validate CPU pinning against actual available IDs, which may be sparse.
    if !thread_ids.is_empty() {
        if let Some(core_ids) = xylem_core::threading::get_available_core_ids() {
            for id in unavailable_cpu_ids(&thread_ids, &core_ids) {
                tracing::warn!(
                    "CPU pinning may fail: thread ID {} is not in available CPU IDs {:?}",
                    id,
                    core_ids
                );
            }
        }
    }

    // The DPDK port of the ntcp "dpdk" backend: EAL, the port, its flows and
    // its shared ARP table exist before any worker thread attaches a queue,
    // and until every worker finished
    #[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
    let ntcp_dpdk_port = start_ntcp_dpdk(&config, &thread_assignment)?;
    // Keep the DPDK port open past worker exit, `evalsync::end()`, and
    // `output::write_results()` so an in-flight DPDK telemetry `/ethdev/*`
    // query cannot race `rte_eth_dev_close` before results are written.
    #[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
    let ntcp_dpdk_guard = ntcp_dpdk_port.clone();
    // Likewise the XDP program, addresses and steering rules of the ntcp
    // "af_xdp" backend
    #[cfg(all(target_os = "linux", feature = "ntcp-af-xdp"))]
    let ntcp_xdp_port = start_ntcp_af_xdp(&config, &thread_assignment)?;
    // Read after the run for the frames that reached no ntcp socket
    #[cfg(all(target_os = "linux", feature = "ntcp-af-xdp"))]
    let ntcp_xdp_report = ntcp_xdp_port.clone();
    // Likewise the port and flow rules of the ntcp "mlx5" backend
    #[cfg(all(target_os = "linux", feature = "ntcp-mlx5"))]
    let ntcp_mlx5_port = start_ntcp_mlx5(&config, &thread_assignment)?;

    // Initialize evalsync if enabled and environment variables are set
    #[cfg(feature = "evalsync")]
    let evalsync_enabled = {
        match evalsync::init_env() {
            Ok(()) => {
                tracing::info!("evalsync initialized, signaling ready...");
                evalsync::ready().expect("Failed to signal evalsync ready");
                tracing::info!("Waiting for evalsync start signal...");
                evalsync::wait_for_start().expect("Failed to wait for evalsync start");
                tracing::info!("Received evalsync start signal");
                true
            }
            Err(e) => {
                tracing::debug!("evalsync not enabled: {}", e);
                false
            }
        }
    };

    #[cfg(feature = "evalsync")]
    let measurement_hook = evalsync_enabled.then(|| {
        Arc::new(MeasurementHook::new(
            thread_ids.len(),
            || {
                evalsync::measure_start().map_err(|e| {
                    xylem_core::Error::Other(format!(
                        "Failed to signal evalsync measurement start: {e}"
                    ))
                })?;
                tracing::info!("Signaled evalsync measurement start");
                Ok(())
            },
            || {
                if let Err(e) = evalsync::measure_end() {
                    tracing::warn!("Failed to signal evalsync measurement end: {}", e);
                } else {
                    tracing::info!("Signaled evalsync measurement end");
                }
            },
        ))
    });
    #[cfg(not(feature = "evalsync"))]
    let measurement_hook: Option<Arc<MeasurementHook>> = None;

    tracing::info!("Starting experiment...");

    // Create request dumper if configured
    let request_dumper = if let Some(ref dump_config) = config.request_dump {
        let dumper = xylem_core::request_dump::RequestDumper::new(dump_config.clone())
            .context("Failed to create request dumper")?;
        tracing::info!(
            "Request dumping enabled: directory={:?}, prefix={}, encoding={:?}, rotation={:?}",
            dump_config.directory,
            dump_config.prefix,
            dump_config.encoding,
            dump_config.rotation
        );
        Some(dumper)
    } else {
        None
    };

    // All workers must use the same policy so their global collectors can merge.
    // Validation guarantees there is at least one traffic group.
    let global_sampling_policy = config
        .stats
        .sampling_policy
        .clone()
        .unwrap_or_else(|| config.traffic_groups[0].sampling_policy.clone());

    // The common recordless, persistent, user-stamped workload can store a
    // successful response once for the primary and service distributions.
    let ordered = matches!(config.traffic_groups.as_slice(), [group] if group.timestamps.is_user()
        && matches!(group.traffic_policy, xylem_core::traffic_group::PolicyConfig::ClosedLoop)
        && group.max_requests_per_connection.is_none()
        && group.sampling_policy == xylem_core::stats::SamplingPolicy::Unlimited)
        && !config.stats.include_records
        && global_sampling_policy == xylem_core::stats::SamplingPolicy::Unlimited;
    let warmup_reservation =
        ordered && !config.experiment.warmup.is_zero() && config.experiment.duration.is_some();
    // Bound speculative prefault across all owners, independently of how
    // many actual samples the measurement and drain produce.
    let reserve_limit = if ordered {
        ordered_reservation_limit() / thread_ids.len().max(1)
    } else {
        0
    };

    let (reports, scan, arrival_seed, cap) = if let Some(s) = &config.scan {
        let mut plan = Search::new(s.search_from.is_some());
        let (rate, seed, cap, ..) =
            match next_load(&mut config, 0, None, false, &mut plan, Duration::ZERO) {
                Ok(job) => job,
                Err((why, status)) => {
                    write_index(&config, &[], &plan, Some((why, status)))?;
                    return Ok(status);
                }
            };
        let (tx, rx) = mpsc::channel();
        (Some(tx), Some((rate, plan, rx)), seed, cap)
    } else {
        (None, None, config.experiment.seed, None)
    };
    // Clone config for use in worker closure
    let config_for_worker = config.clone();

    // For results output, derive a summary of targets/protocols
    // Single group: use that group's values
    // Multiple groups: indicate multi-target/protocol
    let target = if config.traffic_groups.len() == 1 {
        (
            config.traffic_groups[0].target.clone(),
            config.traffic_groups[0].protocol.clone(),
        )
    } else {
        // Collect unique targets and protocols
        let unique_targets: std::collections::HashSet<_> =
            config.traffic_groups.iter().map(|g| g.target.as_str()).collect();
        let unique_protocols: std::collections::HashSet<_> =
            config.traffic_groups.iter().map(|g| g.protocol.as_str()).collect();

        let target_summary = if unique_targets.len() == 1 {
            config.traffic_groups[0].target.clone()
        } else {
            format!("{} targets", unique_targets.len())
        };

        let protocol_summary = if unique_protocols.len() == 1 {
            config.traffic_groups[0].protocol.clone()
        } else {
            format!("{} protocols", unique_protocols.len())
        };

        (target_summary, protocol_summary)
    };

    let numa_membind = numa_membind(&config.experiment, &cpu_pinning)?;
    let runtime = ThreadingRuntime::with_thread_ids(thread_ids.clone(), cpu_pinning.clone())
        .with_numa_membind(numa_membind);

    // Support multiple traffic groups per thread with per-group protocols.
    // Each thread connects, then waits at the start gate: every thread starts
    // at the same time, which anchors every schedule and the stats' buckets.
    // What each worker thread reports once it returns: the lost connections
    // of the results, and what a failed run's report needs
    let accounts: Arc<Mutex<Vec<ThreadAccount>>> = Arc::default();
    let accounts_for_worker = Arc::clone(&accounts);
    let build_worker = move |thread_idx, start, prepared| {
        // Abort the idle_hold barrier if this thread fails or unwinds before
        // reaching idle_hold, so peers waiting at the barrier unblock cleanly.
        let mut idle_hold_guard = idle_hold_barrier.as_ref().map(IdleHoldBarrier::guard);
        // Pinned and, with experiment.numa_membind, bound already
        let worker_thread = output::WorkerThread::new(
            thread_idx,
            xylem_core::threading::memory_policy().map_err(|e| {
                anyhow::anyhow!("Cannot read thread {thread_idx}'s memory policy: {e}")
            })?,
        );
        // Clone the request dumper for this worker thread
        let request_dumper_for_worker = request_dumper.clone();
        // Find which traffic groups this thread belongs to
        let groups_for_thread = thread_assignment
            .get_groups_for_thread(thread_idx)
            .ok_or_else(|| anyhow::anyhow!("No groups assigned to thread {}", thread_idx))?;

        let protocols = worker_protocols(&config_for_worker, thread_idx, groups_for_thread)?;

        // Initialize tuple stats collector
        // Global sampling policy: used for global aggregation (can be "none" to skip global latency)
        // Per-group sampling policies: each group aggregates using its own policy
        let mut stats = xylem_core::stats::TupleStatsCollector::new(
            global_sampling_policy.clone(),
            config_for_worker.stats.bucket_duration,
        );
        // Connection IDs restart at 0 on every thread; the thread ID keeps
        // per-connection statistics apart when the collectors are merged.
        stats.set_thread_id(thread_idx);
        // Without records, groups whose policy merges exactly keep one
        // total each instead of entries per time bucket and connection.
        stats.set_keep_records(config_for_worker.stats.include_records);

        // Register per-group sampling policies for independent aggregation
        for (group_id, _) in groups_for_thread.iter() {
            let group_policy = &config_for_worker.traffic_groups[*group_id].sampling_policy;
            stats.register_group_policy(*group_id, group_policy.clone());
        }

        // Preallocate and pre-fault Unlimited latency sample buffers on this
        // worker thread (with numa_membind already active) before the start barrier.
        let mut reserved_global: usize = 0;
        let mut reserved_groups: Vec<(usize, usize)> = Vec::new();
        if ordered {
            assert!(stats.use_ordered_samples(groups_for_thread[0].0, reserve_limit));
        } else if let Some(duration) = config_for_worker.experiment.duration {
            let mut group_expected: std::collections::BTreeMap<usize, usize> =
                std::collections::BTreeMap::new();
            let mut global_expected: usize = 0;
            for (group_id, group_meta) in groups_for_thread.iter() {
                let group_config = &config_for_worker.traffic_groups[*group_id];
                if let Some(expected) = group_config
                    .traffic_policy
                    .expected_samples_per_thread(duration, group_meta.threads.len())
                {
                    let entry = group_expected.entry(*group_id).or_insert(0);
                    *entry = entry.saturating_add(expected);
                    global_expected = global_expected.saturating_add(expected);
                }
            }
            for (group_id, expected) in group_expected {
                let reserved = stats.reserve_group_samples(group_id, expected);
                if reserved > 0 {
                    reserved_groups.push((group_id, reserved));
                }
            }
            if global_expected > 0 {
                reserved_global = stats.reserve_global_samples(global_expected);
            }
            if reserved_global > 0 || !reserved_groups.is_empty() {
                tracing::info!(
                    "Thread {thread_idx}: preallocated unlimited latency samples \
                     (global={reserved_global}, groups={reserved_groups:?})"
                );
            }
        }

        // Build group configurations for multi-group worker
        let mut groups_config = Vec::new();
        // Get transport from first group on this thread (validation ensures all groups use same transport)
        let thread_transport = groups_for_thread
            .first()
            .map(|(group_id, _)| config_for_worker.traffic_groups[*group_id].transport.as_str())
            .unwrap_or("tcp");
        let is_unix_transport = thread_transport == "unix";
        // Validation ensures all groups on a thread use the same timestamps
        #[cfg(target_os = "linux")]
        let thread_timestamps = timestamp_config(
            &groups_for_thread
                .first()
                .map(|(group_id, _)| config_for_worker.traffic_groups[*group_id].timestamps.clone())
                .unwrap_or_default(),
        );

        for (group_id, group_meta) in groups_for_thread.iter() {
            let group_config = &config_for_worker.traffic_groups[*group_id];

            // Unix transport handles targets as paths, not SocketAddr
            // Skip groups_config building - Unix branch handles this separately
            if is_unix_transport {
                continue;
            }

            // The group's connections share its rate across its threads
            let policy_scheduler =
                group_config.traffic_policy.create_scheduler(group_meta, arrival_seed)?;

            let group_target: std::net::SocketAddr =
                group_config.target.parse().with_context(|| {
                    format!(
                        "Failed to parse target address '{}' for group {}",
                        group_config.target, group_config.name
                    )
                })?;

            groups_config.push((
                *group_id,
                group_target,
                group_meta.connections_per_thread,
                group_meta.max_pending_per_connection,
                policy_scheduler,
            ));
        }

        // Calculate total connections for worker config, including those a
        // protocol opens for its own use (Protocol::connection_roles)
        let mut expects_reply = Vec::new();
        let mut track_backlog = false;
        let mut opened = |group_id: &usize, load: usize| {
            let protocol = &protocols[group_id];
            let roles = xylem_common::Protocol::connection_roles(protocol, load);
            if config_for_worker.outcome.is_some() {
                let stream =
                    matches!(protocol, xylem_cli::multi_protocol::MultiProtocol::Stream(_));
                use xylem_common::ConnectionRole::Load;
                expects_reply.extend(roles.iter().map(|&r| !stream && r == Load));
                let policy = &config_for_worker.traffic_groups[*group_id].traffic_policy;
                track_backlog |=
                    !stream && !matches!(policy, PolicyConfig::ClosedLoop) && roles.contains(&Load);
            }
            roles.len()
        };
        // For Unix transport, groups_config is empty - we'll compute from groups_for_thread instead
        let (total_conn_count, default_target): (usize, std::net::SocketAddr) = if is_unix_transport
        {
            // Unix transport: compute from groups_for_thread, use placeholder address
            let count: usize = groups_for_thread
                .iter()
                .map(|(group_id, meta)| opened(group_id, meta.connections_per_thread))
                .sum();
            (count, "0.0.0.0:0".parse().unwrap())
        } else {
            // TCP/UDP: compute from groups_config
            let count =
                groups_config.iter().map(|(group_id, _, c, _, _)| opened(group_id, *c)).sum();
            let target = groups_config
                .first()
                .map(|(_, addr, _, _, _)| *addr)
                .expect("At least one group must be configured for TCP/UDP transport");
            (count, target)
        };

        let worker_config = WorkerConfig {
            target: default_target,
            duration: duration.unwrap_or(std::time::Duration::ZERO),
            conn_count: total_conn_count,
            max_pending_per_conn: 1, // This will be overridden per-group
            drain_timeout: config_for_worker.experiment.drain_timeout,
        };

        // Each group's request timeout (UDP groups only)
        let request_timeouts: Vec<_> = groups_for_thread
            .iter()
            .map(|(group_id, _)| {
                let group_config = &config_for_worker.traffic_groups[*group_id];
                (*group_id, group_config.effective_request_timeout())
            })
            .collect();
        // What each group's error replies do
        let on_errors: Vec<_> = groups_for_thread
            .iter()
            .map(|(group_id, _)| (*group_id, config_for_worker.traffic_groups[*group_id].on_error))
            .collect();
        // Maximum requests per connection before reconnecting (TCP and ntcp groups only)
        let max_requests_per_connection: Vec<_> = groups_for_thread
            .iter()
            .map(|(group_id, _)| {
                (
                    *group_id,
                    config_for_worker.traffic_groups[*group_id].max_requests_per_connection,
                )
            })
            .collect();

        let groups = groups_for_thread.as_slice();
        let scan = reports.as_ref().map(|tx| {
            (
                tx,
                groups,
                &global_sampling_policy,
                cap,
                &config_for_worker.protocol_configs[0],
                config_for_worker.scan.as_ref().unwrap().latency_per_operation,
            )
        });
        let start =
            (start, prepared, worker_thread, expects_reply, track_backlog, continuous, scan);

        // Helper function to wire the request dumper, request timeouts, error
        // handling, reconnect limits, busy polling and the setup timeout into
        // a created worker, run it from the shared start time, and return its
        // stats, its NIC clock calibration, if any, and its connections' local
        // addresses.
        #[allow(clippy::too_many_arguments)]
        fn run_worker<G>(
            mut worker: Worker<G, xylem_cli::multi_protocol::MultiProtocol>,
            request_dumper: Option<&Arc<xylem_core::request_dump::RequestDumper>>,
            thread_idx: usize,
            request_timeouts: &[(usize, Option<std::time::Duration>)],
            on_errors: &[(usize, xylem_core::traffic_group::OnError)],
            max_requests_per_connection: &[(usize, Option<u64>)],
            experiment: &config::ExperimentConfig,
            idle_hold_barrier: Option<Arc<IdleHoldBarrier>>,
            measurement_hook: Option<Arc<MeasurementHook>>,
            accounts: &Mutex<Vec<ThreadAccount>>,
            start: (
                StartTicket,
                Option<PreloadTicket>,
                output::WorkerThread,
                Vec<bool>,
                bool,
                bool,
                Option<ScanWorker>,
            ),
        ) -> xylem_core::Result<Option<WorkerResult>>
        where
            G: xylem_transport::ConnectionGroup,
        {
            worker.set_thread_id(thread_idx);
            // Wire request dumper if enabled
            if let Some(dumper) = request_dumper {
                worker.set_request_dumper(Arc::clone(dumper), thread_idx);
            }
            for &(group_id, timeout) in request_timeouts {
                worker.set_request_timeout(group_id, timeout);
            }
            for &(group_id, on_error) in on_errors {
                worker.set_on_error(group_id, on_error);
            }
            for &(group_id, limit) in max_requests_per_connection {
                worker.set_max_requests_per_connection(group_id, limit);
            }
            worker.set_busy_poll(experiment.busy_poll());
            worker.set_setup_timeout(experiment.setup_timeout);
            worker.set_tx_timestamp_timeout(experiment.tx_timestamp_timeout);
            worker.set_warmup(experiment.warmup);
            worker.set_idle_hold(experiment.idle_hold, idle_hold_barrier);
            worker.set_measurement_hook(measurement_hook);
            worker.set_unbounded_duration(experiment.duration.is_none());

            let (mut ticket, prepared, mut thread, expects_reply, backlog, continuous, scan) =
                start;
            worker.set_continuous_load(continuous);
            worker.set_warmup_preparation(prepared);
            worker.scanning = scan.is_some();
            if backlog {
                worker.enable_backlog_sampling(worker.stats().bucket_duration());
            }
            let abort = ticket.run_abort();
            let mut cap = scan.and_then(|s| s.3);
            let mut scan_load = 0;
            loop {
                if let Some(duration) = cap {
                    let d = ticket.deadline();
                    let (tx, .., latency_per_operation) = scan.unwrap();
                    let tx = tx.clone();
                    let publish = move |k, b| tx.send(Event::Bucket(k, d.clone(), b)).is_ok();
                    let width = worker.stats().bucket_duration();
                    worker.stream_buckets(
                        width,
                        duration,
                        latency_per_operation,
                        Box::new(publish),
                    )?;
                }
                let run = worker.run_with_start(ticket);
                accounts.lock().unwrap_or_else(PoisonError::into_inner).push(ThreadAccount {
                    thread_id: thread_idx,
                    failure: run.as_ref().err().map(|error| worker.failure(error)),
                    ntcp_drops: worker.ntcp_drops(),
                    lost_connections: worker.lost_connections().clone(),
                });
                run?;
                if abort.is_set() {
                    return Ok(None);
                }
                let calibration = worker
                    .clock_calibration()
                    .map(|report| output::NicClockCalibration::new(thread_idx, &report));
                let local_addrs = (thread_idx, worker.connection_reports());
                let verification = worker
                    .verification_reports()
                    .into_iter()
                    .map(|(id, report)| {
                        let covered = worker.verification_coverage(id, report.verified);
                        (id, report, covered)
                    })
                    .collect();
                let report = (calibration, local_addrs, verification);
                thread.completed = Some(worker.stats().window_requests());
                thread.send_lag = worker.send_lag_summary().map(Into::into);
                thread.ntcp_counters = worker.take_ntcp_window().map(Into::into);
                thread.rdma = worker.rdma_window().map(Into::into);
                thread.cap_blocked_sends = worker.cap_blocked_sends();
                thread.write_blocked_sends = worker.write_blocked_sends();
                thread.max_pending_depth = worker.max_pending_depth();
                thread.nic_rx_drops = worker.nic_rx_drops_window().map(Into::into);
                thread.set_nic_interval(continuous);
                thread.window_run_ns = worker.window_schedstat().map(|s| s.run_ns);
                thread.window_wait_ns = worker.window_schedstat().map(|s| s.wait_ns);
                let Some((reports, groups, global, _, protocol_config, _)) = scan else {
                    thread.close_linger_timeouts = worker.close_linger_timeouts();
                    return Ok(Some(((worker.into_stats(), (report, expects_reply)), thread)));
                };
                let mut fresh =
                    TupleStatsCollector::new(global.clone(), worker.stats().bucket_duration());
                fresh.set_thread_id(thread_idx);
                fresh.register_group_policy(0, groups[0].1.sampling_policy.clone());
                let stats = worker.replace_stats(fresh);
                let result = ((stats, (report, expects_reply.clone())), thread.clone());
                let (next, rx) = mpsc::channel();
                let message = (
                    result,
                    worker.drain_exhausted,
                    abort.clone(),
                    next,
                    worker.warmup_start_unix_us,
                    worker.drain_end_unix_us,
                );
                reports
                    .send(Event::Done(Box::new(message)))
                    .map_err(|_| xylem_core::Error::Other("Scan controller stopped".into()))?;
                let (gate, policy, arrival_seed, next_cap, warmup) = loop {
                    match rx.try_recv() {
                        Ok(load) => break load,
                        Err(Empty) if !abort.is_set() => worker.poll_between_loads()?,
                        _ => return worker.finish_scan().map(|_| None),
                    }
                };
                worker.set_warmup(warmup);
                worker.next_load(groups, &policy, arrival_seed)?;
                // Scans have one group. Count loads even when the rate repeats.
                scan_load += 1;
                worker
                    .protocol_mut(0)
                    .context("Scan worker missing traffic group 0")?
                    .prepare_measurement(
                        protocol_config,
                        &groups[0].1,
                        thread_idx,
                        experiment.seed,
                        Some(scan_load),
                    )?;
                cap = next_cap;
                ticket = gate;
            }
        }

        let idle_hold_barrier = idle_hold_barrier.clone();
        let measurement_hook = measurement_hook.clone();

        // Select transport factory based on thread's transport
        let result = match thread_transport {
            "tcp" => {
                #[cfg(target_os = "linux")]
                let factory = TcpTransportFactory::with_timestamp_config(thread_timestamps);
                #[cfg(not(target_os = "linux"))]
                let factory = TcpTransportFactory::default();
                let worker = Worker::new_multi_group_with_targets(
                    &factory,
                    protocols,
                    stats,
                    worker_config,
                    groups_config,
                )?;
                run_worker(
                    worker,
                    request_dumper_for_worker.as_ref(),
                    thread_idx,
                    &request_timeouts,
                    &on_errors,
                    &max_requests_per_connection,
                    &config_for_worker.experiment,
                    idle_hold_barrier,
                    measurement_hook,
                    &accounts_for_worker,
                    start,
                )
            }
            "udp" => {
                #[cfg(target_os = "linux")]
                let factory = UdpTransportFactory::with_timestamp_config(thread_timestamps);
                #[cfg(not(target_os = "linux"))]
                let factory = UdpTransportFactory::default();
                let worker = Worker::new_multi_group_with_targets(
                    &factory,
                    protocols,
                    stats,
                    worker_config,
                    groups_config,
                )?;
                run_worker(
                    worker,
                    request_dumper_for_worker.as_ref(),
                    thread_idx,
                    &request_timeouts,
                    &on_errors,
                    &max_requests_per_connection,
                    &config_for_worker.experiment,
                    idle_hold_barrier,
                    measurement_hook,
                    &accounts_for_worker,
                    start,
                )
            }
            "unix" => {
                // Unix transport requires special handling - targets are paths, not SocketAddr
                // Build Unix-specific groups config with paths
                let mut unix_groups_config: Vec<xylem_core::connection::UnixTrafficGroupConfig> =
                    Vec::new();

                for (group_id, group_meta) in groups_for_thread.iter() {
                    let group_config = &config_for_worker.traffic_groups[*group_id];
                    let policy_scheduler =
                        group_config.traffic_policy.create_scheduler(group_meta, arrival_seed)?;
                    unix_groups_config.push((
                        *group_id,
                        group_config.target.clone(),
                        group_meta.connections_per_thread,
                        group_meta.max_pending_per_connection,
                        policy_scheduler,
                    ));
                }

                let factory = xylem_transport::UnixTransportFactory::default();
                let worker = Worker::new_multi_group_unix(
                    &factory,
                    protocols,
                    stats,
                    worker_config,
                    unix_groups_config,
                )?;
                run_worker(
                    worker,
                    request_dumper_for_worker.as_ref(),
                    thread_idx,
                    &request_timeouts,
                    &on_errors,
                    &max_requests_per_connection,
                    &config_for_worker.experiment,
                    idle_hold_barrier,
                    measurement_hook,
                    &accounts_for_worker,
                    start,
                )
            }
            #[cfg(all(target_os = "linux", feature = "rdma"))]
            "rdma" => {
                // The thread's groups share its connection group
                let connections =
                    config::member_max_connections(&config_for_worker, groups_for_thread)?;
                let connections = u32::try_from(connections).map_err(anyhow::Error::from)?;
                // The first connection's target tells the device
                let mut factory =
                    xylem_transport::RdmaTransportFactory::new(default_target, connections)
                        .connect_timeout(config_for_worker.experiment.setup_timeout);
                if let Some(rdma) = &config_for_worker.rdma {
                    if let Some(slots) = rdma.slots {
                        factory = factory.slots(slots.get());
                    }
                    if let Some(bytes) = rdma.max_message {
                        factory = factory.max_message(bytes);
                    }
                    if let Some(bytes) = rdma.wait_limit {
                        factory = factory.wait_limit(bytes);
                    }
                }
                let worker = Worker::new_multi_group_with_targets(
                    &factory,
                    protocols,
                    stats,
                    worker_config,
                    groups_config,
                )?;
                run_worker(
                    worker,
                    request_dumper_for_worker.as_ref(),
                    thread_idx,
                    &request_timeouts,
                    &on_errors,
                    &max_requests_per_connection,
                    &config_for_worker.experiment,
                    idle_hold_barrier,
                    measurement_hook,
                    &accounts_for_worker,
                    start,
                )
            }
            #[cfg(all(target_os = "linux", feature = "ntcp"))]
            "ntcp" => {
                use config::ntcp::NtcpBackend;
                // Validation guarantees the section and this thread's endpoint
                // or DPDK address. The factory builds the stack on this thread.
                let ntcp = config_for_worker.ntcp.as_ref().expect("validated [ntcp] section");
                let counters_interval_ms = ntcp.counters_interval_ms;
                let receive_burst = ntcp.receive_burst();
                match ntcp.backend {
                    NtcpBackend::Tun => {
                        let endpoint = ntcp
                            .endpoint_for_thread(&config_for_worker.traffic_groups, thread_idx)
                            .expect("validated ntcp endpoint for this thread");
                        let factory = xylem_transport::NtcpTunFactory::new(
                            endpoint.ifname.clone(),
                            endpoint.local_ip,
                            ntcp.mtu,
                        )
                        // Size the stack to this thread's connections
                        .with_max_connections(config::member_max_connections(
                            &config_for_worker,
                            groups_for_thread,
                        )?)
                        .with_rto_min(ntcp.rto_min())
                        .with_retained_receive_packets(ntcp.retained_receive_packets());
                        let worker = Worker::new_multi_group_with_targets(
                            &NtcpWorkerFactory {
                                backend: factory,
                                counters_interval_ms,
                                receive_burst,
                            },
                            protocols,
                            stats,
                            worker_config,
                            groups_config,
                        )?;
                        run_worker(
                            worker,
                            request_dumper_for_worker.as_ref(),
                            thread_idx,
                            &request_timeouts,
                            &on_errors,
                            &max_requests_per_connection,
                            &config_for_worker.experiment,
                            idle_hold_barrier,
                            measurement_hook,
                            &accounts_for_worker,
                            start,
                        )
                    }
                    #[cfg(feature = "ntcp-dpdk")]
                    NtcpBackend::Dpdk => {
                        // This thread is pinned already: attaching its queue
                        // registers it with EAL on its CPU
                        let port = ntcp_dpdk_port.as_ref().expect("the port of the ntcp threads");
                        let member = config::ntcp::thread_index(
                            &config_for_worker.traffic_groups,
                            thread_idx,
                        )
                        .expect("an ntcp thread");
                        let worker = Worker::new_multi_group_with_targets(
                            &NtcpWorkerFactory {
                                backend: port.factory(member),
                                counters_interval_ms,
                                receive_burst,
                            },
                            protocols,
                            stats,
                            worker_config,
                            groups_config,
                        )?;
                        run_worker(
                            worker,
                            request_dumper_for_worker.as_ref(),
                            thread_idx,
                            &request_timeouts,
                            &on_errors,
                            &max_requests_per_connection,
                            &config_for_worker.experiment,
                            idle_hold_barrier,
                            measurement_hook,
                            &accounts_for_worker,
                            start,
                        )
                    }
                    #[cfg(not(feature = "ntcp-dpdk"))]
                    NtcpBackend::Dpdk => {
                        unreachable!("validation rejects ntcp.backend \"dpdk\" in this build")
                    }
                    #[cfg(feature = "ntcp-af-xdp")]
                    NtcpBackend::AfXdp => {
                        // Pinned already: the queue's socket is used from here
                        let port = ntcp_xdp_port.as_ref().expect("the port of the ntcp threads");
                        let member = config::ntcp::thread_index(
                            &config_for_worker.traffic_groups,
                            thread_idx,
                        )
                        .expect("an ntcp thread");
                        let worker = Worker::new_multi_group_with_targets(
                            &NtcpWorkerFactory {
                                backend: port.factory(member),
                                counters_interval_ms,
                                receive_burst,
                            },
                            protocols,
                            stats,
                            worker_config,
                            groups_config,
                        )?;
                        run_worker(
                            worker,
                            request_dumper_for_worker.as_ref(),
                            thread_idx,
                            &request_timeouts,
                            &on_errors,
                            &max_requests_per_connection,
                            &config_for_worker.experiment,
                            idle_hold_barrier,
                            measurement_hook,
                            &accounts_for_worker,
                            start,
                        )
                    }
                    #[cfg(not(feature = "ntcp-af-xdp"))]
                    NtcpBackend::AfXdp => {
                        unreachable!("validation rejects ntcp.backend \"af_xdp\" in this build")
                    }
                    #[cfg(feature = "ntcp-mlx5")]
                    NtcpBackend::Mlx5 => {
                        // Pinned already: attaching the queue allocates its
                        // buffers on this thread
                        let port = ntcp_mlx5_port.as_ref().expect("the port of the ntcp threads");
                        let member = config::ntcp::thread_index(
                            &config_for_worker.traffic_groups,
                            thread_idx,
                        )
                        .expect("an ntcp thread");
                        let worker = Worker::new_multi_group_with_targets(
                            &NtcpWorkerFactory {
                                backend: port.factory(member),
                                counters_interval_ms,
                                receive_burst,
                            },
                            protocols,
                            stats,
                            worker_config,
                            groups_config,
                        )?;
                        run_worker(
                            worker,
                            request_dumper_for_worker.as_ref(),
                            thread_idx,
                            &request_timeouts,
                            &on_errors,
                            &max_requests_per_connection,
                            &config_for_worker.experiment,
                            idle_hold_barrier,
                            measurement_hook,
                            &accounts_for_worker,
                            start,
                        )
                    }
                    #[cfg(not(feature = "ntcp-mlx5"))]
                    NtcpBackend::Mlx5 => {
                        unreachable!("validation rejects ntcp.backend \"mlx5\" in this build")
                    }
                }
            }
            other => Err(xylem_core::Error::Config(format!("Unsupported transport: {}", other)))?,
        };
        if result.is_ok() {
            if let Some(guard) = idle_hold_guard.as_mut() {
                guard.disarm();
            }
        }
        result.map(|result| {
            let ((stats, _), _) = result.as_ref()?;
            stats.report_ordered_usage();
            for (group_id, recorded, reserved) in
                stats.sample_reservation_overflow(reserved_global, &reserved_groups)
            {
                let scope = match group_id {
                    Some(id) => format!("group:{id}"),
                    None => "global".to_string(),
                };
                tracing::warn!(
                    "Thread {thread_idx}: unlimited latency samples outgrew preallocation \
                     (scope={scope}, recorded={recorded}, reserved={reserved})"
                );
            }
            result
        })
    };
    // Each thread's work, recording the failure of a thread that failed
    // before its worker ran (connecting, say), which reported nothing
    let accounts_for_failure = Arc::clone(&accounts);
    let build_worker = move |thread_idx, start, prepared| {
        let result = build_worker(thread_idx, start, prepared);
        if let Err(error) = &result {
            let mut accounts = accounts_for_failure.lock().unwrap_or_else(PoisonError::into_inner);
            if !accounts.iter().any(|account| account.thread_id == thread_idx) {
                accounts.push(ThreadAccount {
                    thread_id: thread_idx,
                    failure: Some(WorkerFailure {
                        thread_id: thread_idx,
                        source: FailureSource::of(error),
                        connection: None,
                        parse_failure: None,
                    }),
                    ntcp_drops: Default::default(),
                    lost_connections: Default::default(),
                });
            }
        }
        result
    };
    let mut scan_result = None;
    let run = move || runtime.run_workers_with_preparation(warmup_reservation, build_worker);
    let run_result = if let Some((rate, plan, rx)) = scan {
        std::thread::scope(|scope| {
            // The supervisor and its workers inherit the full CPU mask.
            let workers = scope.spawn(run);
            with_scan_controller_affinity(&thread_ids, &cpu_pinning, || {
                scan_result =
                    Some(run_scan(&mut config, rate, plan, thread_ids.len(), &accounts, rx));
                workers.join().unwrap()
            })
        })
    } else {
        run()
    };
    let accounts = std::mem::take(&mut *accounts.lock().unwrap_or_else(PoisonError::into_inner));

    let results = match run_result {
        Ok(results) => results,
        Err(e) => {
            // No results: readers take a results file for a run that
            // produced results. The report goes where no `*.json` glob
            // finds it.
            let group_names: Vec<String> =
                config.traffic_groups.iter().map(|group| group.name.clone()).collect();
            let report = FailureReport::new(&e, accounts, &thread_ids, &group_names, seed);
            write_failure_report(&report, &config.output.file);
            #[cfg(feature = "evalsync")]
            if evalsync_enabled {
                if let Err(abort_err) = evalsync::abort() {
                    tracing::warn!("Failed to signal evalsync abort: {}", abort_err);
                } else {
                    tracing::info!("Signaled evalsync abort");
                }
            }
            return Err(e.into());
        }
    };

    // Signal evalsync end if it was enabled
    #[cfg(feature = "evalsync")]
    if evalsync_enabled {
        if let Err(e) = evalsync::end() {
            tracing::warn!("Failed to signal evalsync end: {}", e);
        } else {
            tracing::info!("Signaled evalsync end");
        }
    }

    tracing::info!("Experiment completed successfully");
    #[cfg(all(target_os = "linux", feature = "ntcp-af-xdp"))]
    if let Some(port) = ntcp_xdp_report {
        match port.unsteered() {
            Ok(0) => {}
            Ok(dropped) => tracing::warn!(
                "ntcp AF_XDP: {dropped} frames for ntcp's addresses arrived on a queue without \
                 an ntcp socket and were dropped"
            ),
            Err(e) => tracing::warn!("ntcp AF_XDP: cannot read the dropped-frame count: {e}"),
        }
    }
    if let Some(scan) = scan_result {
        return scan;
    }
    let finalization = ordered.then(xylem_core::stats::PhaseCost::process);
    let results = results.into_iter().flatten().collect();
    let (result, ..) = finish_load(&config, results, accounts, target, &config.output.file)?;

    #[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
    drop(ntcp_dpdk_guard);
    if let Some(cost) = finalization {
        cost.report("merge, replay, sort and output");
        lifecycle.report("startup through output");
    }
    Ok(result.verdict)
}

fn finish_load(
    config: &ProfileConfig,
    results: Vec<WorkerResult>,
    accounts: Vec<ThreadAccount>,
    (target_address_string, output_protocol): (String, String),
    file: &Path,
) -> anyhow::Result<(output::DetailedExperimentResults, Option<u64>, Option<u64>)> {
    let duration = config.experiment.duration;
    let (results, mut worker_threads): (Vec<_>, Vec<_>) = results.into_iter().unzip();
    let (results, reports): (Vec<_>, Vec<_>) = results.into_iter().unzip();
    let mut calibrations = Vec::new();
    let mut local_addrs = Vec::new();
    let mut verification_reports: std::collections::BTreeMap<
        usize,
        xylem_common::VerificationReport,
    > = std::collections::BTreeMap::new();
    let mut silent = vec![0; config.traffic_groups.len()];
    let mut coverage = thresholds::VerificationCoverage::new();
    for (stats, ((calibration, addrs, verification), expects_reply)) in results.iter().zip(reports)
    {
        for (expected, conn) in expects_reply.into_iter().zip(&addrs.1) {
            let bytes = conn.window_bytes.expect("completed measurement window");
            silent[conn.group_id] +=
                u64::from(expected && conn.measured_sent && bytes.received == 0);
        }
        if let Some(calibration) = calibration {
            calibrations.push(calibration);
        }
        let thread = addrs.0;
        local_addrs.push(addrs);
        for (group_id, report, covered) in verification {
            // Check each worker independently. One worker's excess must not
            // compensate for another worker's missing checks.
            let requests = stats.request_counts(group_id);
            // HTTP and DNS check even error replies. The key-value protocols
            // can return ordinary server errors with no payload to verify.
            let expected = match config.protocol_configs[group_id] {
                config::ProtocolConfig::Http(_) | config::ProtocolConfig::Dns(_) => {
                    requests.completed
                }
                _ => requests.completed - requests.errors,
            };
            coverage.insert((group_id, thread), (covered, expected));
            match verification_reports.entry(group_id) {
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert(report);
                }
                std::collections::btree_map::Entry::Occupied(mut e) => {
                    e.get_mut().merge(report);
                }
            }
        }
    }
    let stats = TupleStatsCollector::merge(results);

    // Get transport summary from traffic groups
    let unique_transports: std::collections::HashSet<_> =
        config.traffic_groups.iter().map(|g| g.transport.as_str()).collect();
    let output_transport = if unique_transports.len() == 1 {
        config.traffic_groups[0].transport.clone()
    } else {
        format!("{} transports", unique_transports.len())
    };

    // Build detailed results (used for all formats except Human)
    let reported_duration =
        duration.unwrap_or_else(|| stats.measured_duration().unwrap_or(std::time::Duration::ZERO));
    let mut detailed_results = output::DetailedExperimentResults::from_tuple_stats(
        config.experiment.name.clone(),
        config.experiment.description.clone(),
        config.experiment.seed,
        target_address_string,
        output_protocol,
        output_transport,
        reported_duration,
        &stats,
        &config.traffic_groups,
        config.stats.include_records,
    );
    detailed_results.experiment.busy_poll_us = config.experiment.busy_poll_us;
    detailed_results.experiment.ntcp_rto_min_ms =
        config::ntcp::applied_rto_min_ms(config.ntcp.as_ref(), &config.traffic_groups);
    detailed_results.experiment.warmup_secs = Some(config.experiment.warmup.as_secs_f64());
    detailed_results.nic_clock_calibration = calibrations;
    detailed_results.nic_clock_calibration.sort_by_key(|c| c.thread_id);
    let mut lost_connections: std::collections::BTreeMap<usize, LostConnections> =
        std::collections::BTreeMap::new();
    for account in &accounts {
        for (&group_id, lost) in &account.lost_connections {
            lost_connections.entry(group_id).or_default().merge(lost);
        }
    }
    // A group with no measured requests can still report lost or stalled
    // connections or verification results from warm-up.
    let stalled = local_addrs
        .iter()
        .flat_map(|(_, connections)| connections)
        .filter(|connection| connection.stalled)
        .map(|connection| connection.group_id);
    detailed_results.include_groups(
        lost_connections
            .keys()
            .copied()
            .chain(stalled)
            .chain(verification_reports.keys().copied()),
        &stats,
        &config.traffic_groups,
    );
    detailed_results.set_connection_addrs(local_addrs);
    detailed_results.set_verification_reports(verification_reports);
    detailed_results.set_lost_connections(lost_connections);
    worker_threads.sort_by_key(|thread| thread.thread_id);
    detailed_results.worker_threads = worker_threads;
    thresholds::evaluate_with_coverage(&mut detailed_results, config, &coverage);
    if let Some(limits) = &config.outcome {
        detailed_results.outcome =
            Some(limits.classify(&detailed_results, config, &stats, &silent));
    }

    tracing::debug!("Output format: {:?}, path: {}", config.output.format, file.display());

    // Print the summary and write output files if configured
    let sorted = config.scan.as_ref().and_then(|_| unix_time_us());
    output::write_results(&detailed_results, &config.output.format, file)?;
    let written = config.scan.as_ref().and_then(|_| unix_time_us());
    Ok((detailed_results, sorted, written))
}

/// Limit speculative resident storage to 512 MiB across workers and, on
/// Linux, a quarter of the available host and cgroup-v2 memory. Leave room
/// for the application and the sort scratch. Actual log growth is uncapped.
fn ordered_reservation_limit() -> usize {
    let mut bytes = 512 * 1024 * 1024;
    #[cfg(target_os = "linux")]
    {
        if let Ok(info) = std::fs::read_to_string("/proc/meminfo") {
            if let Some(kib) = info.lines().find_map(|line| {
                line.strip_prefix("MemAvailable:")?
                    .split_whitespace()
                    .next()?
                    .parse::<usize>()
                    .ok()
            }) {
                bytes = bytes.min(kib.saturating_mul(1024) / 4);
            }
        }
        if let Some(available) = cgroup_available_bytes() {
            bytes = bytes.min(available / 4);
        }
    }
    bytes / size_of::<u64>()
}

#[cfg(target_os = "linux")]
fn cgroup_available_bytes() -> Option<usize> {
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = cgroups.lines().find_map(|line| line.strip_prefix("0::/"))?;
    let root = std::path::Path::new("/sys/fs/cgroup");
    root.join(path)
        .ancestors()
        .take_while(|dir| dir.starts_with(root))
        .filter_map(|dir| {
            let read =
                |name| std::fs::read_to_string(dir.join(name)).ok()?.trim().parse::<usize>().ok();
            Some(read("memory.max")?.saturating_sub(read("memory.current")?))
        })
        .min()
}

/// Apply the profile's receive burst and counter interval as the worker creates its ntcp network.
#[cfg(all(target_os = "linux", feature = "ntcp"))]
struct NtcpWorkerFactory<F> {
    backend: F,
    counters_interval_ms: Option<u64>,
    receive_burst: usize,
}

#[cfg(all(target_os = "linux", feature = "ntcp"))]
impl<F, P> xylem_transport::TransportFactory for NtcpWorkerFactory<F>
where
    P: xylem_transport::NtcpBackend,
    F: xylem_transport::TransportFactory<Group = xylem_transport::NtcpConnectionGroup<P>>,
{
    type Group = F::Group;

    fn create_group(&self) -> xylem_transport::Result<Self::Group> {
        let mut group = self.backend.create_group()?;
        group.set_receive_burst(self.receive_burst);
        if let Some(ms) = self.counters_interval_ms {
            group.set_counters_interval(std::time::Duration::from_millis(ms));
        }
        Ok(group)
    }
}

/// Start the DPDK port of the ntcp "dpdk" backend, if a thread uses it
#[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
fn start_ntcp_dpdk(
    config: &ProfileConfig,
    assignment: &xylem_core::traffic_group::ThreadGroupAssignment,
) -> anyhow::Result<Option<Arc<xylem_transport::NtcpDpdkPort>>> {
    let Some(port) = ntcp_dpdk_config(config, assignment)? else {
        return Ok(None);
    };
    let device = port.device.clone();
    xylem_transport::NtcpDpdkPort::start(port)
        .map(Some)
        .with_context(|| format!("Failed to start the DPDK port {device}"))
}

/// What the profile says of the DPDK port of the ntcp "dpdk" backend, if a
/// thread uses it: one member per ntcp thread, in ascending thread order like
/// `local_ips`
#[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
fn ntcp_dpdk_config(
    config: &ProfileConfig,
    assignment: &xylem_core::traffic_group::ThreadGroupAssignment,
) -> anyhow::Result<Option<xylem_transport::NtcpDpdkConfig>> {
    use config::ntcp::{thread_ids, NtcpBackend};
    use xylem_core::traffic_group::TimestampSourceConfig;
    use xylem_transport::{NtcpDpdkConfig, NtcpDpdkMember};

    let Some(ntcp) = config.ntcp.as_ref().filter(|ntcp| ntcp.backend == NtcpBackend::Dpdk) else {
        return Ok(None);
    };
    let threads = thread_ids(&config.traffic_groups);
    if threads.is_empty() {
        return Ok(None);
    }
    let dpdk = ntcp.dpdk.as_ref().expect("validated [ntcp.dpdk] section");
    let members = threads
        .iter()
        .zip(&dpdk.local_ips)
        .map(|(&thread, &local_ip)| {
            let groups = assignment.get_groups_for_thread(thread).expect("ntcp threads run groups");
            Ok(NtcpDpdkMember {
                local_ip,
                max_connections: config::member_max_connections(config, groups)?,
                max_pending: groups
                    .iter()
                    .map(|(_, g)| g.max_pending_per_connection)
                    .max()
                    .unwrap_or(1),
                nic_timestamps: groups.iter().any(|(id, _)| {
                    config.traffic_groups[*id].timestamps == TimestampSourceConfig::Nic
                }),
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    Ok(Some(NtcpDpdkConfig {
        device: dpdk.device.clone(),
        eal_args: dpdk.eal_args.clone(),
        mtu: u16::try_from(ntcp.mtu).expect("validated ntcp.mtu"),
        prefix_len: dpdk.prefix_len,
        gateway: dpdk.gateway,
        mbufs_per_queue: dpdk.mbufs_per_queue,
        rx_desc: dpdk.rx_desc,
        tcp_segmentation: dpdk.tcp_segmentation,
        rto_min: ntcp.rto_min(),
        retained_receive_packets: ntcp.retained_receive_packets(),
        members,
    }))
}

/// Attach the AF_XDP backend's XDP program to its interface, if a thread
/// uses it: one member per ntcp thread, in ascending thread order like
/// `local_ips`
#[cfg(all(target_os = "linux", feature = "ntcp-af-xdp"))]
fn start_ntcp_af_xdp(
    config: &ProfileConfig,
    assignment: &xylem_core::traffic_group::ThreadGroupAssignment,
) -> anyhow::Result<Option<Arc<xylem_transport::NtcpAfXdpPort>>> {
    use config::ntcp::{thread_ids, NtcpBackend, NtcpXdpMode};
    use xylem_transport::{NtcpAfXdpConfig, NtcpAfXdpMember, NtcpAfXdpPort, XdpMode};

    let Some(ntcp) = config.ntcp.as_ref().filter(|ntcp| ntcp.backend == NtcpBackend::AfXdp) else {
        return Ok(None);
    };
    let threads = thread_ids(&config.traffic_groups);
    if threads.is_empty() {
        return Ok(None);
    }
    let af_xdp = ntcp.af_xdp.as_ref().expect("validated [ntcp.af_xdp] section");
    let members = threads
        .iter()
        .zip(&af_xdp.local_ips)
        .enumerate()
        .map(|(queue, (&thread, &local_ip))| {
            let groups = assignment.get_groups_for_thread(thread).expect("ntcp threads run groups");
            Ok(NtcpAfXdpMember {
                local_ip,
                // The i-th ntcp thread takes the interface's queue i
                queue: queue as u32,
                max_connections: config::member_max_connections(config, groups)?,
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let port = NtcpAfXdpPort::start(NtcpAfXdpConfig {
        interface: af_xdp.ifname.clone(),
        mode: match af_xdp.mode {
            NtcpXdpMode::Native => XdpMode::Native,
            NtcpXdpMode::Generic => XdpMode::Generic,
        },
        mtu: ntcp.mtu,
        prefix_len: af_xdp.prefix_len,
        gateway: af_xdp.gateway,
        rto_min: ntcp.rto_min(),
        retained_receive_packets: ntcp.retained_receive_packets(),
        members,
    })
    .with_context(|| format!("Failed to attach the AF_XDP backend to {}", af_xdp.ifname))?;
    Ok(Some(port))
}

/// Open the ConnectX port of the ntcp "mlx5" backend, if a thread uses it:
/// one member per ntcp thread, in ascending thread order like `local_ips`
#[cfg(all(target_os = "linux", feature = "ntcp-mlx5"))]
fn start_ntcp_mlx5(
    config: &ProfileConfig,
    assignment: &xylem_core::traffic_group::ThreadGroupAssignment,
) -> anyhow::Result<Option<Arc<xylem_transport::NtcpMlx5Port>>> {
    use config::ntcp::{thread_ids, NtcpBackend};
    use xylem_transport::{NtcpMlx5Config, NtcpMlx5Member, NtcpMlx5Port};

    let Some(ntcp) = config.ntcp.as_ref().filter(|ntcp| ntcp.backend == NtcpBackend::Mlx5) else {
        return Ok(None);
    };
    let threads = thread_ids(&config.traffic_groups);
    if threads.is_empty() {
        return Ok(None);
    }
    let mlx5 = ntcp.mlx5.as_ref().expect("validated [ntcp.mlx5] section");
    let members = threads
        .iter()
        .zip(&mlx5.local_ips)
        .map(|(&thread, &local_ip)| {
            let groups = assignment.get_groups_for_thread(thread).expect("ntcp threads run groups");
            Ok(NtcpMlx5Member {
                local_ip,
                max_connections: config::member_max_connections(config, groups)?,
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let port = NtcpMlx5Port::start(NtcpMlx5Config {
        device: mlx5.device.clone(),
        mtu: u16::try_from(ntcp.mtu).expect("validated ntcp.mtu"),
        prefix_len: mlx5.prefix_len,
        gateway: mlx5.gateway,
        rx_buffers_per_queue: mlx5.rx_buffers_per_queue,
        rx_desc: mlx5.rx_desc,
        rx_buf_size: mlx5.rx_buf_size,
        tcp_segmentation: mlx5.tcp_segmentation,
        rto_min: ntcp.rto_min(),
        retained_receive_packets: ntcp.retained_receive_packets(),
        members,
    })
    .with_context(|| format!("Failed to start the mlx5 port {}", mlx5.device))?;
    Ok(Some(port))
}

/// The TCP and UDP timestamp configuration for a group's `timestamps`
///
/// "user" is the transports' default. Hardware timestamps are required, so
/// a group never falls back to another source.
#[cfg(target_os = "linux")]
fn timestamp_config(
    timestamps: &xylem_core::traffic_group::TimestampSourceConfig,
) -> xylem_transport::TcpTimestampConfig {
    use xylem_core::traffic_group::TimestampSourceConfig;
    use xylem_transport::TcpTimestampConfig;
    match timestamps {
        TimestampSourceConfig::User => TcpTimestampConfig::default(),
        TimestampSourceConfig::Kernel => TcpTimestampConfig::with_software_timestamps(),
        TimestampSourceConfig::Hardware(interface) => {
            TcpTimestampConfig::require_hardware(interface.clone())
        }
        // Only ntcp's DPDK backend takes NIC timestamps (validated)
        TimestampSourceConfig::Nic => TcpTimestampConfig::default(),
    }
}

/// Whether the worker threads bind their memory to their CPUs' NUMA nodes:
/// with `experiment.numa_membind`, when they are pinned on a host with more
/// than one node
fn numa_membind(
    experiment: &config::ExperimentConfig,
    pinning: &CpuPinning,
) -> anyhow::Result<bool> {
    if !experiment.numa_membind {
        return Ok(false);
    }
    if *pinning == CpuPinning::None {
        tracing::info!(
            "experiment.numa_membind: worker threads are not pinned; memory is not bound"
        );
        return Ok(false);
    }
    let nodes = xylem_core::threading::numa_nodes()
        .context("Cannot read the host's NUMA nodes for experiment.numa_membind")?;
    if nodes.len() < 2 {
        tracing::info!("experiment.numa_membind: single NUMA node host; memory is not bound");
        return Ok(false);
    }
    tracing::info!(
        "Binding each worker thread's memory to the NUMA node of its CPU (experiment.numa_membind)"
    );
    Ok(true)
}

fn unavailable_cpu_ids<'a>(
    thread_ids: &'a [usize],
    core_ids: &'a [usize],
) -> impl Iterator<Item = usize> + 'a {
    thread_ids.iter().copied().filter(|id| !core_ids.contains(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_rejects_a_worker_that_missed_the_chosen_end() {
        let mut cfg = search_profile(Path::new("unused.json"), "xylem-echo", 256);
        let (tx, rx) = mpsc::channel();
        let deadline = Arc::new(AtomicU64::new(4));
        for (id, length) in [(0, 5_000_000_000), (1, 6_000_000_000)] {
            // The fast worker's cap at 4s must not stop an earlier all-worker prefix.
            for k in 1..=4 {
                let bucket = ScanBucket {
                    cap_blocked: id == 0 && k == 4,
                    ..Default::default()
                };
                tx.send(Event::Bucket(k, deadline.clone(), bucket)).unwrap();
            }
            let mut stats = TupleStatsCollector::new(Default::default(), cfg.stats.bucket_duration);
            stats.start_measurement(1);
            stats.end_measurement(1 + length);
            let thread = output::WorkerThread::new(id, xylem_core::threading::MemoryPolicy::none());
            let result = ((stats, Default::default()), thread);
            let report = (result, false, RunAbort::default(), mpsc::channel().0, None, None);
            tx.send(Event::Done(Box::new(report))).unwrap();
        }
        let err =
            run_scan(&mut cfg, 10_000.0, Search::new(true), 2, &Mutex::default(), rx).unwrap_err();
        assert_eq!(err.to_string(), "Load 1, worker 1 measured 6s instead of 5s");
    }

    fn search_profile(file: &Path, protocol: &str, pending: usize) -> ProfileConfig {
        let mut cfg: ProfileConfig = serde_json::from_value(json!({
            "experiment":{"name":"scan","duration":"60s"},
            "stats":{"bucket_duration":"1s","include_records":true},
            "outcome":{"max_backlog_growth":0.001},
            "scan":{"search_from":10000,"accuracy":0.05},
            "output":{"format":"json","file":file},
            "traffic_groups":[{"name":"load","protocol":protocol,"target":"127.0.0.1:1",
                "threads":[0],"connections_per_thread":1,"max_pending_per_connection":pending,
                "traffic_policy":{"type":"fixed-rate","rate":10000.0}}]
        }))
        .unwrap();
        cfg.validate().unwrap();
        cfg
    }

    fn read(path: &Path) -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }

    fn index_snapshot(
        cfg: &ProfileConfig,
        plan: &Search,
        ended: Option<(&str, Verdict)>,
    ) -> serde_json::Value {
        write_index(cfg, &[], plan, ended).unwrap();
        read(&cfg.output.file)["scan"].take()
    }

    #[test]
    fn listed_scan_writes_pooled_and_per_operation_latency_intervals() {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt};

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("scan.json");
        let mut cfg = search_profile(&file, "xylem-echo", 256);
        cfg.experiment.duration = Some(Duration::from_secs(96));
        let scan = cfg.scan.as_mut().unwrap();
        scan.search_from = None;
        scan.rates = Some(vec![1.0]);
        scan.latency_per_operation = true;
        let mut plan = Search::new(false);
        let (rate, ..) = next_load(&mut cfg, 0, None, false, &mut plan, Duration::ZERO).unwrap();
        let (tx, rx) = mpsc::channel();
        let deadline = Arc::new(AtomicU64::default());
        let mut stats = TupleStatsCollector::with_start_time(
            SamplingPolicy::Unlimited,
            cfg.stats.bucket_duration,
            0,
        );
        // Each two-second block has one read and one write. The first look is at 12s.
        for k in 1..=13 {
            let mut bucket = ScanBucket::new(&["read", "write"]);
            let ns = [10_000, 100_000][k % 2];
            bucket.histograms[k % 2].record(ns).unwrap();
            tx.send(Event::Bucket(k, deadline.clone(), bucket)).unwrap();
            let latency = Duration::from_nanos(ns);
            let split = LatencyBreakdown::user_space(latency);
            let at = ReceivedAt {
                ns: (k as u64 - 1) * 1_000_000_000,
                drained: false,
            };
            stats.record_sent(0, None, false);
            stats.record_response_at(0, 0, 8, latency, &split, at);
            stats.record_backlog_sample(0, 0);
        }
        stats.end_measurement(13_000_000_000);
        let thread = output::WorkerThread::new(0, xylem_core::threading::MemoryPolicy::none());
        let result = ((stats, Default::default()), thread);
        let report = (result, false, RunAbort::default(), mpsc::channel().0, None, None);
        tx.send(Event::Done(Box::new(report))).unwrap();
        drop(tx);
        run_scan(&mut cfg, rate, plan, 1, &Mutex::default(), rx).unwrap();
        let index = read(&file);
        let row = &index["scan"]["loads"][0];
        assert_eq!(row["accuracy_reached"], true);
        assert!(row["p99_us"].as_f64().unwrap() > 9.0 * row["p50_us"].as_f64().unwrap());
        for (i, name, us) in [(0, "read", 10.0), (1, "write", 100.0)] {
            let op = &row["operations"][i];
            assert_eq!(op["name"], name);
            for q in ["p50", "p99"] {
                let value = &op[format!("{q}_us")];
                assert!((value.as_f64().unwrap() / us - 1.0).abs() < 0.02);
                assert_eq!(&op[format!("{q}_low_us")], value);
                assert_eq!(&op[format!("{q}_high_us")], value);
            }
        }
    }

    #[test]
    fn curve_waits_until_both_operations_are_precise_on_the_same_prefix() {
        let mut cfg = search_profile(Path::new("unused.json"), "xylem-echo", 256);
        cfg.scan.as_mut().unwrap().latency_per_operation = true;
        let mut plan = Search::new(false);
        plan.share = Some(0.5);
        let mut look = Look::default();
        let bins: Vec<_> = (1..=20).map(|k| (k as f64, 0.0)).collect();
        let mut blocks = vec![Block::new(); 20];
        for b in 0..20 {
            let mut bucket = ScanBucket::new(&["read", "write"]);
            bucket.histograms[0].record_n(1_000_000, 1000).unwrap();
            let tail = if b == 5 { 40 } else { 0 };
            bucket.histograms[1].record_n(1_000, 1000 - tail).unwrap();
            bucket.histograms[1].record_n(10_000, tail).unwrap();
            look.record_bucket(&mut blocks, b, &bucket);
        }
        assert!(!look.decide(&bins[..10], &blocks[..10], &cfg, &plan, false, false));
        assert!(!look.reached);
        for [q, lo, hi] in [look.p99.unwrap(), look.operations[0].p99.unwrap()] {
            assert_eq!([lo, hi], [q, q]);
        }
        let [q, _, hi] = look.operations[1].p99.unwrap();
        assert!(hi > 1.05 * q);
        assert!(look.decide(&bins, &blocks, &cfg, &plan, false, false));
        assert!(look.reached);
    }

    #[test]
    fn scan_index_accuracy_requires_a_reached_look_and_good_outcome() {
        for (name, reached, expected) in [
            ("good", true, true),
            ("good", false, false),
            ("invalid", true, false),
            ("fault", true, false),
            ("failed", true, false),
            ("undecided", true, false),
            ("over", true, false),
        ] {
            let look = Look { reached, ..Look::default() };
            let outcome = output::Outcome {
                name: name.into(),
                reason: String::new(),
                observed: None,
                limit: None,
                backlog_growth: vec![],
            };
            for capped in [false, true] {
                let fields = scan_accuracy_fields("curve", None, &look, &outcome, capped);
                assert_eq!(fields["accuracy_reached"], expected && !capped, "{name}, {reached}");
            }
        }
    }

    #[test]
    fn scan_index_before_the_first_load_only_adds_curve_fields_for_search() {
        let dir = tempfile::tempdir().unwrap();
        for (search, accuracy) in [(true, Some(0.05)), (false, Some(0.05)), (false, None)] {
            let mut cfg = search_profile(&dir.path().join("scan.json"), "xylem-echo", 256);
            let scan = cfg.scan.as_mut().unwrap();
            scan.max_duration = Some(Duration::from_secs(1));
            scan.accuracy = accuracy;
            if !search {
                scan.rates = Some(vec![scan.search_from.take().unwrap()]);
                cfg.experiment.duration = Some(Duration::from_secs(48));
            }
            let mut plan = Search::new(search);
            let stop = next_load(&mut cfg, 0, None, false, &mut plan, Duration::ZERO).unwrap_err();
            assert_eq!(stop, ("The next load would exceed max_duration.", Verdict::Pass));
            let mut expected = json!({"loads":[], "ended":stop.0});
            if accuracy.is_some() {
                expected["limit"] = json!(null);
                expected["limit_confirmed"] = json!(false);
                expected["loads_affect_each_other"] = json!(null);
            }
            if search {
                expected["rate_counts"] = json!([]);
                expected["limit_bracket"] = json!(null);
                expected["curve_complete"] = json!(false);
            }
            assert_eq!(index_snapshot(&cfg, &plan, Some(stop)), expected);
        }
    }

    #[test]
    fn scan_index_keeps_only_a_confirmed_bracket_at_a_curve_budget_stop() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = search_profile(&dir.path().join("scan.json"), "xylem-echo", 256);
        let good = output::Outcome {
            name: "good".into(),
            reason: String::new(),
            observed: None,
            limit: None,
            backlog_growth: vec![],
        };
        let overload = output::Outcome { name: "over".into(), ..good.clone() };
        let held = Measurement {
            look: &Look { below: true, ..Look::default() },
            outcome: &good,
            timed_out: 0,
            cap_blocked: false,
            duration: Duration::from_secs(60),
            shortened: false,
        };
        let short = Measurement {
            duration: Duration::from_secs(6),
            shortened: true,
            ..held
        };
        let over = Measurement {
            look: &Look { over: true, ..Look::default() },
            outcome: &overload,
            ..short
        };
        let confirming = || {
            let mut plan = Search::new(true);
            let (mut rate, _) = plan.advance(10_000.0, 7, short).unwrap().unwrap();
            while plan.role == "search" {
                rate = plan.advance(rate, 7, over).unwrap().unwrap().0;
            }
            assert_eq!((rate, plan.role, plan.share), (10_000.0, "confirm", Some(1.0)));
            plan
        };
        let elapsed = Duration::from_secs(1200);
        cfg.scan.as_mut().unwrap().max_duration = Some(elapsed);
        for (last, confirmed) in [(held, true), (over, false)] {
            let last = Measurement {
                duration: Duration::from_secs(11),
                shortened: true,
                ..last
            };
            let mut plan = confirming();
            // The short probe held at 10k, but the full confirmation overloaded there.
            let (low, _) = plan.advance(10_000.0, 7, over).unwrap().unwrap();
            assert_eq!((low, plan.role, plan.share), (9850.0, "confirm", Some(1.0)));
            let pending = index_snapshot(&cfg, &plan, None);
            assert_eq!(pending.get("limit"), Some(&serde_json::Value::Null));
            assert_eq!(pending.get("limit_bracket"), Some(&serde_json::Value::Null));
            assert_eq!(pending["limit_confirmed"], false);
            let (rate, _) = plan.advance(low, 7, held).unwrap().unwrap();
            assert_eq!((rate, plan.role, plan.share), (4925.0, "curve", Some(0.5)));
            let interim = index_snapshot(&cfg, &plan, None);
            assert_eq!(interim["limit_confirmed"], true);
            let bracket = &interim["limit_bracket"];
            assert_eq!(bracket["low"], 9850.0);
            assert_eq!(bracket["high"], 10_000.0);
            assert_eq!(bracket["mixed_rates"], json!([10_000.0]));
            let gap = bracket["relative_gap"].as_f64().unwrap();
            assert!((gap - 150.0 / 9850.0).abs() < f64::EPSILON);
            // A drain timeout bypasses advance, leaving an otherwise confirmed plan.
            let drain = next_load(&mut cfg, 11, Some((rate, last)), true, &mut plan, elapsed);
            let invalid = index_snapshot(&cfg, &plan, Some(drain.unwrap_err()));
            assert_eq!(invalid["limit"], 9850.0);
            assert_eq!(invalid["limit_confirmed"], false);
            assert_eq!(invalid.get("limit_bracket"), Some(&serde_json::Value::Null));

            let stop =
                next_load(&mut cfg, 11, Some((rate, last)), false, &mut plan, elapsed).unwrap_err();
            assert_eq!(stop, ("The next load would exceed max_duration.", Verdict::Pass));
            let expected = if confirmed {
                bracket
            } else {
                &serde_json::Value::Null
            };
            for ended in [None, Some(stop)] {
                let index = index_snapshot(&cfg, &plan, ended);
                assert_eq!(index["limit"], 9850.0);
                assert_eq!(index["limit_confirmed"], confirmed);
                assert_eq!(index["curve_complete"], false);
                assert_eq!(index.get("limit_bracket"), Some(expected));
            }
        }

        // A failed hold goes straight to a full confirmation at the midpoint.
        let cap = cfg.experiment.duration.unwrap();
        let budget = elapsed + cap + cfg.experiment.drain_timeout;
        let stop = ("The next load would exceed max_duration.", Verdict::Pass);
        for (max, expected) in [
            (budget - Duration::from_nanos(1), Err(stop)),
            (budget, Ok((9850.0, None, Some(cap), Duration::ZERO, Some("Over")))),
        ] {
            cfg.scan.as_mut().unwrap().max_duration = Some(max);
            let mut plan = confirming();
            let job = next_load(&mut cfg, 9, Some((10_000.0, over)), false, &mut plan, elapsed);
            assert_eq!((plan.role, plan.share), ("confirm", Some(1.0)));
            assert_eq!(job, expected);
            let index = index_snapshot(&cfg, &plan, job.err());
            assert_eq!(index["ended"], json!(expected.err().map(|e| e.0)));
            assert_eq!(index.get("limit"), Some(&serde_json::Value::Null));
            assert_eq!(index["limit_confirmed"], false);
            assert_eq!(index.get("limit_bracket"), Some(&serde_json::Value::Null));
        }
    }

    #[test]
    fn scan_search_distinguishes_recovered_writes_from_blocked_unsent_requests() {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt};

        let mut cfg = search_profile(Path::new("unused.json"), "xylem-echo", 256);
        // Use the same finished outcome for the search and confirmation looks.
        let mut stats = TupleStatsCollector::with_start_time(
            SamplingPolicy::Unlimited,
            cfg.stats.bucket_duration,
            0,
        );
        let latency = Duration::from_micros(1);
        let split = LatencyBreakdown::user_space(latency);
        for k in 0..16 {
            let at = ReceivedAt { ns: k * 1_000_000_000, drained: false };
            stats.record_response_at(0, 0, 8, latency, &split, at);
            stats.record_backlog_sample(0, 0);
        }
        stats.end_measurement(16_000_000_000);
        // One latency sample per bucket suffices for the span check. Supply the full load totals.
        let q = stats.request_counts_mut(0);
        (q.sent, q.completed, q.unsent) = (159_825, 159_825, 175);
        let mut result = output::DetailedExperimentResults::from_tuple_stats(
            "scan".into(),
            None,
            None,
            "127.0.0.1:1".into(),
            "xylem-echo".into(),
            "tcp".into(),
            Duration::from_secs(16),
            &stats,
            &cfg.traffic_groups,
            true,
        );
        result.global.total_requests = 159_825;
        result.traffic_groups[0].stats.total_requests = 159_825;
        let mut thread = output::WorkerThread::new(0, xylem_core::threading::MemoryPolicy::none());
        thread.write_blocked_sends = 175;
        result.worker_threads.push(thread);

        // The same thread saw 175 blocked writes. Only the ones still unsent count.
        let mut classify = |blocked, capped| {
            let q = &mut result.traffic_groups[0].stats.requests;
            (q.write_blocked_unsent, q.unsent_capped) = (blocked, capped);
            result.global.requests = q.clone();
            assert_eq!(thresholds::evaluate(&mut result, &cfg), Verdict::InvalidRun);
            let unsent = result.validity.iter().find(|v| !v.ok).unwrap();
            assert_eq!(unsent.check, thresholds::ValidityCheck::Unsent);
            let o = cfg.outcome.as_ref().unwrap().classify(&result, &cfg, &stats, &[0]);
            if o.name == "invalid" {
                assert_eq!(o.reason, *unsent.reason.as_ref().unwrap());
            }
            o
        };
        assert_eq!(classify(0, false).name, "invalid");
        assert_eq!(classify(161, true).name, "invalid");
        let invalid = classify(160, false);
        let failed = classify(161, false);
        assert_eq!(invalid.name, "invalid");
        assert_eq!((invalid.observed, invalid.limit), (Some(175.0 / 160_000.0), Some(0.001)));
        assert_eq!(
            (failed.name.as_str(), failed.reason.as_str()),
            ("failed", "write-blocked sends")
        );
        assert_eq!((failed.observed, failed.limit), (Some(161.0 / 160_000.0), Some(0.001)));

        let stop = Err(("The confirmation was invalid.", Verdict::InvalidRun));
        for (outcome, role, over, expected) in [
            (&invalid, "search", false, Err(("The load was invalid.", Verdict::InvalidRun))),
            (&failed, "search", false, Ok((5_000.0, Some("Over")))),
            (&invalid, "confirm", false, stop),
            (&invalid, "confirm", true, stop),
        ] {
            let mut plan = Search::new(true);
            if role == "confirm" {
                plan.role = role;
                plan.low = 9_800.0;
            }
            let (rate, ..) =
                next_load(&mut cfg, 0, None, false, &mut plan, Duration::ZERO).unwrap();
            let k = if role == "search" { 5 } else { 15 };
            let bins: Vec<_> =
                (1..=k).map(|t| (t as f64, if over { t as f64 * 0.01 } else { 0.0 })).collect();
            let blocks = vec![Block::from([(0, 10_000)]); k];
            let mut look = Look::default();
            assert!(look.decide(&bins, &blocks, &cfg, &plan, false, false));
            assert_eq!(look.over, over);
            let m = Measurement {
                look: &look,
                outcome,
                timed_out: 0,
                cap_blocked: false,
                duration: Duration::from_secs(k as u64 + 1),
                shortened: true,
            };
            let next = next_load(&mut cfg, 1, Some((rate, m)), false, &mut plan, Duration::ZERO);
            assert_eq!(next.map(|job| (job.0, job.4)), expected, "{role}: {outcome:?}");
            assert_eq!((look.over, look.below), (over, !over));
            assert_eq!(plan.low, if role == "confirm" { 9_800.0 } else { 0.0 });
        }
    }

    #[test]
    fn scan_search_retry_reserves_the_full_window_and_advances_the_seed() {
        let mut cfg = search_profile(Path::new("unused.json"), "xylem-echo", 256);
        cfg.experiment.seed = Some(7);
        cfg.experiment.warmup = Duration::from_secs(4);
        cfg.experiment.drain_timeout = Duration::from_secs(3);
        let elapsed = Duration::from_secs(10);
        let warmup = Duration::from_secs(2);
        let budget = Duration::from_secs(10 + 2 + 60 + 3);
        let look = Look { below: true, ..Look::default() };
        let outcome = output::Outcome {
            name: "invalid".into(),
            reason: "window too short".into(),
            observed: None,
            limit: None,
            backlog_growth: vec![],
        };
        for max in [budget - Duration::from_nanos(1), budget] {
            cfg.scan.as_mut().unwrap().max_duration = Some(max);
            let mut plan = Search::new(true);
            let first = next_load(&mut cfg, 0, None, false, &mut plan, Duration::ZERO).unwrap();
            assert_eq!(first.2, Some(Duration::from_secs(15)));
            assert_eq!(first.3, cfg.experiment.warmup);
            let m = Measurement {
                look: &look,
                outcome: &outcome,
                timed_out: 0,
                cap_blocked: false,
                duration: Duration::from_secs(6),
                shortened: true,
            };
            let job = next_load(&mut cfg, 1, Some((first.0, m)), false, &mut plan, elapsed);
            assert_eq!((plan.role, plan.share, plan.low), ("search", None, 0.0));
            if max < budget {
                assert_eq!(
                    job,
                    Err((
                        "The full-duration retry would exceed max_duration.",
                        Verdict::InvalidRun
                    ))
                );
                continue;
            }
            let seed = |i| Some(xylem_core::seed::derive_seed(7, &format!("scan/{i}")));
            assert_eq!(
                job,
                Ok((
                    first.0,
                    seed(1),
                    cfg.experiment.duration,
                    warmup,
                    Some("Invalid. Retry at full duration")
                ))
            );
            let good = output::Outcome {
                name: "good".into(),
                reason: String::new(),
                ..outcome.clone()
            };
            let m = Measurement {
                outcome: &good,
                duration: cfg.experiment.duration.unwrap(),
                shortened: false,
                ..m
            };
            let job = next_load(&mut cfg, 2, Some((first.0, m)), false, &mut plan, elapsed);
            assert_eq!(job, Ok((2.0 * first.0, seed(2), first.2, warmup, Some("Held"))));
            assert!(!plan.retry);
        }
    }

    #[test]
    fn scan_index_distinguishes_blocked_stream_arrivals_from_a_client_pause() {
        use xylem_core::stats::StatsRecorder;

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("scan.json");
        let mut cfg = search_profile(&file, "stream", 2);
        // A blocked probe establishes the high even when it transferred no bytes.
        let mut plan = Search::new(true);
        plan.low = 9_800.0;
        let rate = cfg.scan.as_ref().unwrap().search_from.unwrap();
        let (tx, rx) = mpsc::channel();
        let (reply, _next) = mpsc::channel();
        for (blocked, seconds) in [(1001, 6), (0, 60)] {
            let deadline = Arc::new(AtomicU64::default());
            for k in 1..=seconds {
                tx.send(Event::Bucket(k, deadline.clone(), ScanBucket::default())).unwrap();
            }
            let mut stats =
                TupleStatsCollector::new(SamplingPolicy::None, cfg.stats.bucket_duration);
            // No completion, TX entry or stalled connection to materialize the group.
            stats.record_unsent_with_write_blocked(0, 0, 1001, false, blocked);
            stats.end_measurement(stats.experiment_start_ns() + seconds as u64 * 1_000_000_000);
            let thread = output::WorkerThread::new(0, xylem_core::threading::MemoryPolicy::none());
            let result = ((stats, Default::default()), thread);
            let report = (result, false, RunAbort::default(), reply.clone(), None, None);
            tx.send(Event::Done(Box::new(report))).unwrap();
        }
        drop(tx);
        let status = run_scan(&mut cfg, rate, plan, 1, &Mutex::default(), rx).unwrap();
        assert_eq!(status, Verdict::InvalidRun);
        let index = read(&file);
        let scan = &index["scan"];
        let loads = scan["loads"].as_array().unwrap();
        assert_eq!(loads.len(), 2);
        assert_eq!(loads[0]["rate"], 10_000.0);
        assert_eq!(loads[0]["outcome"], "failed");
        assert_eq!(loads[0]["next"], "Over. Next confirm load at 9800.");
        assert_eq!(loads[1]["role"], "confirm");
        assert_eq!(loads[1]["share"], 1.0);
        assert_eq!(loads[1]["outcome"], "invalid");
        assert_eq!(scan["ended"], "The confirmation was invalid.");
        assert!(scan["limit"].is_null());
        assert_eq!(scan["limit_confirmed"], false);
        let load = read(&file.with_extension("load-01.json"));
        assert_eq!(load["traffic_groups"].as_array().unwrap().len(), 1);
        let stats = &load["traffic_groups"][0]["stats"];
        assert_eq!(stats["tx_bytes"], 0);
        assert_eq!(load["global"]["tx_bytes"], 0);
        let requests = &stats["requests"];
        assert_eq!(requests["sent"], 0);
        assert_eq!(requests["one_way_sent"], 0);
        assert_eq!(requests["completed"], 0);
        assert_eq!(requests["unsent"], 1001);
        assert_eq!(requests["write_blocked_unsent"], 1001);
        assert_eq!(requests, &load["global"]["requests"]);
        assert_eq!(load["outcome"]["reason"], "write-blocked sends");
        assert_eq!(load["outcome"]["observed"], 1.0);
        assert_eq!(load["outcome"]["limit"], 0.001);
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Probe {
        Short,
        Missing,
        Capped,
        LiveCap,
        TimedOut,
    }

    // Each expected search row specifies its rate, measured seconds and worker evidence.
    fn check_invalid_search(rows: &[(f64, u64, Probe)], budget: Option<(u64, &str, Verdict)>) {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt, StatsRecorder};

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("scan.json");
        let mut cfg = search_profile(&file, "xylem-echo", 256);
        if let Some((seconds, ..)) = budget {
            // The next window fits only if warmup or drain is omitted.
            cfg.experiment.warmup = Duration::from_secs(4);
            cfg.experiment.drain_timeout = Duration::from_secs(4);
            cfg.scan.as_mut().unwrap().max_duration = Some(Duration::from_secs(seconds));
        }
        let (tx, rx) = mpsc::channel();
        let (reply, jobs) = mpsc::channel();
        let mut deadlines = Vec::new();
        for &(_, seconds, probe) in rows {
            // Keep the deadline at the first look so it cannot hide an early stop.
            let deadline = Arc::new(AtomicU64::new(1));
            let width = cfg.stats.bucket_duration;
            let tick = width.as_nanos() as u64;
            let mut stats =
                TupleStatsCollector::with_start_time(SamplingPolicy::Unlimited, width, 0);
            // Flat 2s medians exceed 2% even at 60s. One reply leaves the span unmeasured.
            let ns = if probe == Probe::Short {
                2 * tick
            } else {
                1_000
            };
            let latency = Duration::from_nanos(ns);
            let split = LatencyBreakdown::user_space(latency);
            for k in 1..=seconds {
                let mut bucket = ScanBucket {
                    cap_blocked: probe == Probe::LiveCap,
                    ..Default::default()
                };
                if k == 1 || probe == Probe::Short {
                    let at = ReceivedAt { ns: (k - 1) * tick, drained: false };
                    stats.record_sent(0, None, false);
                    stats.record_response_at(0, 0, 8, latency, &split, at);
                    bucket.histograms[0].record(ns).unwrap();
                }
                stats.record_backlog_sample(0, 0);
                tx.send(Event::Bucket(k as usize, deadline.clone(), bucket)).unwrap();
            }
            deadlines.push(deadline);
            if probe == Probe::TimedOut {
                stats.record_sent(0, None, false);
                stats.record_timed_out(0, 0, 1);
            }
            stats.end_measurement(seconds * 1_000_000_000);
            let mut thread =
                output::WorkerThread::new(0, xylem_core::threading::MemoryPolicy::none());
            thread.cap_blocked_sends = u64::from(probe == Probe::Capped);
            let result = ((stats, Default::default()), thread);
            let report = (result, false, RunAbort::default(), reply.clone(), None, None);
            tx.send(Event::Done(Box::new(report))).unwrap();
        }
        drop(tx);
        let status =
            run_scan(&mut cfg, 10_000.0, Search::new(true), 1, &Mutex::default(), rx).unwrap();
        let index = read(&file);
        let scan = &index["scan"];
        let loads = scan["loads"].as_array().unwrap();
        assert_eq!(loads.len(), rows.len());
        let counts = scan["rate_counts"].as_array().unwrap();
        let capped = rows.iter().filter(|row| row.2 == Probe::Capped).count();
        let total = |name: &str| counts.iter().map(|c| c[name].as_u64().unwrap()).sum::<u64>();
        assert_eq!(total("over"), capped as u64);
        assert_eq!(total("invalid"), (rows.len() - capped) as u64);
        if let Some((_, reason, verdict)) = budget {
            assert_eq!(scan["ended"], reason);
            assert_eq!(status, verdict);
            assert_eq!(status.exit_code(), if verdict == Verdict::Pass { 0 } else { 3 });
        } else {
            assert_eq!(status, Verdict::InvalidRun);
        }
        assert_eq!(scan.get("limit_bracket"), Some(&serde_json::Value::Null));
        assert_eq!(scan.get("limit"), Some(&serde_json::Value::Null));
        assert_eq!(scan["limit_confirmed"], false);
        assert_eq!(scan["curve_complete"], false);
        assert!(scan["ended"].is_string());
        assert_eq!(loads.last().unwrap()["next"], scan["ended"]);
        for (i, &(rate, seconds, probe)) in rows.iter().enumerate() {
            if i > 0 {
                let (_, policy, _, cap, warmup) = jobs.try_recv().unwrap();
                let PolicyConfig::FixedRate { rate: scheduled, .. } = policy else {
                    panic!("expected fixed rate")
                };
                assert_eq!(scheduled, rate);
                assert_eq!(cap, Some(Duration::from_secs(if seconds == 60 { 60 } else { 15 })));
                assert_eq!(warmup, Duration::ZERO);
            }
            assert_eq!(deadlines[i].load(Ordering::Acquire), SCAN_STOP | seconds);
            let row = &loads[i];
            assert_eq!(row["role"], "search");
            assert_eq!(row["rate"], rate);
            let capped = probe == Probe::Capped;
            assert_eq!(row["outcome"], if capped { "over" } else { "invalid" });
            assert_eq!(row["duration_secs"], seconds as f64);
            assert_eq!(row["cap_blocked_sends"], u64::from(capped));
            let last = row["decisions"].as_array().unwrap().last().unwrap();
            assert_eq!(
                last["at_secs"],
                if seconds == 60 {
                    60.0
                } else {
                    (seconds - 1) as f64
                }
            );
            let load = read(&dir.path().join(row["file"].as_str().unwrap()));
            assert_eq!(load["experiment"]["duration_secs"], seconds as f64);
            assert_eq!(load["experiment"]["measured_duration_secs"], seconds as f64);
            assert_eq!(load["traffic_groups"][0]["policy"], format!("fixed-rate({rate})"));
            assert_eq!(load["outcome"]["name"], row["outcome"]);
            let reason = match probe {
                Probe::Short => "window too short",
                Probe::Capped => "cap-blocked sends",
                _ => "backlog not measured",
            };
            assert_eq!(load["outcome"]["reason"], reason);
            let requests = &load["global"]["requests"];
            let worker = &load["worker_threads"][0];
            assert_eq!(requests["timed_out"], u64::from(probe == Probe::TimedOut));
            assert_eq!(worker["cap_blocked_sends"], u64::from(capped));
        }
        assert!(jobs.try_recv().is_err());
    }

    #[test]
    fn scan_search_retries_a_missing_or_short_window_once_at_full_duration() {
        for first in [Probe::Missing, Probe::Short] {
            check_invalid_search(&[(10_000.0, 6, first), (10_000.0, 60, Probe::Short)], None);
        }
    }

    #[test]
    fn scan_search_reserves_warmup_full_retry_and_drain() {
        check_invalid_search(
            &[(10_000.0, 6, Probe::Short)],
            Some((65, "The full-duration retry would exceed max_duration.", Verdict::InvalidRun)),
        );
    }

    #[test]
    fn scan_search_budget_stops_before_the_next_probe_without_a_limit() {
        check_invalid_search(
            &[(10_000.0, 6, Probe::Capped)],
            Some((20, "The next load would exceed max_duration.", Verdict::Pass)),
        );
    }

    #[test]
    fn scan_search_masked_cap_sets_high_and_masked_timeout_stops() {
        for (seconds, probe) in [(2, Probe::LiveCap), (6, Probe::Capped)] {
            check_invalid_search(
                &[(10_000.0, seconds, probe), (5_000.0, 6, Probe::TimedOut)],
                None,
            );
        }
        // If the first invalid had established a low, the cap would confirm 10k instead.
        check_invalid_search(
            &[
                (10_000.0, 6, Probe::Missing),
                (10_000.0, 60, Probe::Capped),
                (5_000.0, 6, Probe::TimedOut),
            ],
            None,
        );
    }

    fn run_service_scan(
        file: &Path,
        slot: fn(usize, u64) -> u64,
    ) -> (Verdict, Vec<(f64, Duration, Duration)>) {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt};

        let mut cfg = search_profile(file, "xylem-echo", 100_000);
        cfg.traffic_groups[0].connections_per_thread = 2;
        let width = cfg.stats.bucket_duration;
        let duration = cfg.experiment.duration.unwrap();
        cfg.experiment.seed = Some(7);
        cfg.experiment.warmup = Duration::from_secs(4);
        cfg.experiment.drain_timeout = Duration::from_secs(300);
        cfg.validate().unwrap();
        let mut plan = Search::new(true);
        let (start, _, cap, warmup, _) =
            next_load(&mut cfg, 0, None, false, &mut plan, Duration::ZERO).unwrap();
        let cap = cap.unwrap();

        let (tx, rx) = mpsc::channel();
        let serve = move |load: usize, rate: f64, cap: Duration, deadline: Arc<AtomicU64>| {
            assert!(rate > 0.0 && rate <= 10_000.0 && cap <= duration);
            let mut stats =
                TupleStatsCollector::with_start_time(SamplingPolicy::Unlimited, width, 0);
            let end = cap.as_nanos() as u64;
            let tick = width.as_nanos() as u64;
            let mut buckets: Vec<_> = (0..end / tick).map(|_| ScanBucket::default()).collect();
            // Fixed-rate arrivals from time zero. Excess requests finish in the drain.
            for i in 0..(rate * cap.as_secs_f64()).ceil() as u64 {
                let sent = (i as f64 * 1e9 / rate) as u64;
                let ns = sent.max(slot(load, i));
                let delay = ns - sent + 1_000;
                let latency = Duration::from_nanos(delay);
                let split = LatencyBreakdown::user_space(latency);
                let at = ReceivedAt { ns, drained: ns >= end };
                stats.record_sent(0, None, false);
                stats.record_response_at(0, i as usize % 2, 8, latency, &split, at);
                for bucket in &mut buckets[(sent / tick) as usize..(ns.min(end) / tick) as usize] {
                    bucket.backlog += 1;
                }
                if !at.drained {
                    buckets[(ns / tick) as usize].histograms[0].record(delay).unwrap();
                }
            }
            for bucket in &buckets {
                stats.record_backlog_sample(0, bucket.backlog);
            }
            stats.end_measurement(end);
            // The virtual worker has entered the last bucket before the first live look.
            deadline.store(buckets.len() as u64, Ordering::Release);
            for (i, bucket) in buckets.into_iter().enumerate() {
                tx.send(Event::Bucket(i + 1, deadline.clone(), bucket)).unwrap();
            }
            let (reply, next) = mpsc::channel();
            let thread = output::WorkerThread::new(0, xylem_core::threading::MemoryPolicy::none());
            let result = ((stats, Default::default()), thread);
            let report = (result, false, RunAbort::default(), reply, None, None);
            tx.send(Event::Done(Box::new(report))).unwrap();
            next.recv().ok()
        };
        let worker = std::thread::spawn(move || {
            let mut jobs = vec![(start, cap, warmup)];
            let mut next = serve(1, start, cap, Arc::default());
            while let Some((ticket, policy, _, cap, warmup)) = next {
                assert!(jobs.len() < 35, "unexpected extra load: {jobs:?}");
                let PolicyConfig::FixedRate { rate, .. } = policy else {
                    unreachable!()
                };
                let cap = cap.unwrap();
                jobs.push((rate, cap, warmup));
                next = serve(jobs.len(), rate, cap, ticket.deadline());
            }
            jobs
        });
        let status = run_scan(&mut cfg, start, plan, 1, &Mutex::default(), rx).unwrap();
        assert_eq!(cfg.experiment.warmup, warmup);
        (status, worker.join().unwrap())
    }

    #[test]
    fn scan_writes_false_accuracy_when_reached_load_finishes_non_good() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("scan.json");
        // At half the limit, one FIFO stalls after 4s. The other keeps latency
        // flat through 10s, but by 30s the backlog clearly grows.
        let (status, _) = run_service_scan(&file, |load, i| {
            if load == 11 && i >= 4_000 && i.is_multiple_of(2) {
                30_000_000_000 + (i - 4_000) * 500_000
            } else {
                i * 500_000
            }
        });
        assert_eq!(status, Verdict::Pass);
        let index = read(&file);
        let row = &index["scan"]["loads"][10];
        assert_eq!(row["role"], "curve");
        assert_eq!(row["share"], 0.5);
        let decisions = row["decisions"].as_array().unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0]["at_secs"], 10.0);
        assert!(decisions[0]["text"].as_str().unwrap().starts_with("Accuracy reached."));
        assert!(row["p99_us"].as_f64().unwrap() > 0.0);
        assert_eq!(row["p99_low_us"], row["p99_us"]);
        assert_eq!(row["p99_high_us"], row["p99_us"]);
        let load = read(&dir.path().join(row["file"].as_str().unwrap()));
        assert_eq!(load["global"]["total_requests"], 4_000 + (29_883 - 4_000) / 2);
        assert_eq!(load["outcome"]["reason"], "backlog growth, lower end");
        assert_eq!(load["outcome"]["name"], row["outcome"]);
        assert_eq!(row["outcome"], "over");
        assert_eq!(row["accuracy_reached"], false);
        assert_eq!(row["next"], "Over. Next curve load at 1792.96875.");
        let repeat = &index["scan"]["loads"][12];
        assert_eq!(repeat["role"], "overload_repeat");
        assert_eq!(repeat["share"], row["share"]);
        assert_eq!(repeat["duration_secs"], row["duration_secs"]);
        assert_eq!(repeat["rate"], row["rate"]);
        let counts = index["scan"]["rate_counts"].as_array().unwrap();
        let half = counts.iter().find(|c| c["rate"] == row["rate"]).unwrap();
        assert_eq!(
            *half,
            json!({"rate":996.09375, "good":1, "over":1, "invalid":0,
                "failed":0, "fault":0, "undecided":0})
        );
        assert_eq!(index["scan"]["limit_confirmed"], false);
        assert_eq!(index["scan"].get("limit_bracket"), Some(&serde_json::Value::Null));
    }

    #[test]
    fn scan_search_stops_at_step_limit_when_service_drops_during_confirmation() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("scan.json");
        let (status, _) = run_service_scan(&file, |load, i| {
            // Drop from 2k to 1k rps at the low confirmation. All retreats stay above 1k.
            i * if load <= 9 { 500_000 } else { 1_000_000 }
        });
        assert_eq!((status, status.exit_code()), (Verdict::InvalidRun, 3));
        let index = read(&file);
        let scan = &index["scan"];
        assert_eq!(scan["ended"], "The search exceeded the step limit.");
        assert_eq!(scan["limit_confirmed"], false);
        assert!(scan["limit"].is_null() && scan["limit_bracket"].is_null());
    }

    #[test]
    fn scan_search_confirms_a_deterministic_2000_rps_service_curve() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("scan.json");
        let (status, jobs) = run_service_scan(&file, |_, i| i * 500_000);
        assert_eq!(status, Verdict::Pass);
        assert_eq!(status.exit_code(), 0);
        let index = read(&file);
        let scan = &index["scan"];
        // Bisection from 10k first brackets 2k within 3% at [1992.1875, 2031.25].
        const LIMIT: f64 = 1992.1875;
        assert_eq!(scan["limit"], LIMIT);
        assert_eq!(scan["limit_confirmed"], true);
        let counts = scan["rate_counts"].as_array().unwrap();
        assert!(counts.windows(2).all(|p| p[0]["rate"].as_f64() < p[1]["rate"].as_f64()));
        assert_eq!(counts.iter().find(|c| c["rate"] == LIMIT).unwrap()["good"], 2);
        let bracket = &scan["limit_bracket"];
        assert_eq!(bracket["low"], LIMIT);
        assert_eq!(bracket["high"], 2031.25);
        assert_eq!(bracket["mixed_rates"], json!([]));
        let gap = bracket["relative_gap"].as_f64().unwrap();
        assert!((gap - (2031.25 - LIMIT) / LIMIT).abs() < f64::EPSILON);
        assert!(gap <= 0.03);
        assert_eq!(scan.get("loads_affect_each_other"), Some(&serde_json::Value::Null));
        assert_eq!(scan["curve_complete"], true);
        assert_eq!(scan["ended"], "The curve is complete.");
        let loads = scan["loads"].as_array().unwrap();
        assert_eq!(loads.len(), 17);
        assert_eq!(jobs.len(), loads.len());
        let rates: Vec<_> = jobs.iter().map(|j| j.0).collect();
        let probes = [10_000.0, 5000.0, 2500.0, 1250.0, 1875.0, 2187.5, 2031.25, 1953.125, LIMIT];
        assert_eq!(rates[..9], probes);
        assert_eq!(rates[9..11], [LIMIT, LIMIT / 2.0]);
        let mut shares = Vec::new();
        for (i, &(rate, cap, warmup)) in jobs.iter().enumerate() {
            let row = &loads[i];
            let (role, cap_secs, warmup_secs) = match i {
                0 => ("search", 15, 4),
                1..=8 => ("search", 15, 2),
                9 => ("confirm", 60, 3),
                _ => ("curve", 30, 3),
            };
            assert_eq!(row["role"], role);
            assert_eq!(row["rate"], rate);
            assert_eq!(cap, Duration::from_secs(cap_secs));
            assert_eq!(warmup, Duration::from_secs(warmup_secs));
            let share = row["share"].as_f64();
            assert_eq!(share, (i >= 9).then_some(rate / LIMIT));
            assert_eq!(row["accuracy_reached"], share.is_some());
            if i >= 10 {
                shares.push(share.unwrap());
            }
            let load = read(&dir.path().join(row["file"].as_str().unwrap()));
            let seconds = cap.as_secs_f64();
            assert_eq!(load["experiment"]["warmup_secs"], warmup.as_secs_f64());
            assert_eq!(load["experiment"]["duration_secs"], seconds);
            assert_eq!(load["experiment"]["measured_duration_secs"], seconds);
            assert_eq!(load["traffic_groups"][0]["policy"], format!("fixed-rate({rate})"));
            let q = &load["global"]["requests"];
            let offered = q["sent"].as_u64().unwrap();
            let slack = (-rate).mul_add(cap.as_millis() as f64, 1000.0 * offered as f64);
            assert!((0.0..1000.0).contains(&slack));
            assert_eq!(q["completed"], offered);
            assert_eq!(q["unsent"], 0);
            assert_eq!(q["timed_out"], 0);
            assert_eq!(load["global"]["total_requests"], offered.min((2000.0 * seconds) as u64));
            let over = rate > 2000.0;
            let growth = &load["outcome"]["backlog_growth"][0];
            assert_eq!(growth["low"].as_f64().unwrap() > 0.001, over);
            assert_eq!(load["verdict"], "pass");
            assert_eq!(row["outcome"], if over { "over" } else { "good" });
            if over {
                assert_eq!(load["outcome"]["reason"], "backlog growth, lower end");
            }
            assert_eq!(load["outcome"]["name"], row["outcome"]);
            if let Some(next) = loads.get(i + 1) {
                let why = if over { "Over" } else { "Held" };
                let role = next["role"].as_str().unwrap();
                assert_eq!(row["next"], format!("{why}. Next {role} load at {}.", rates[i + 1]));
            } else {
                assert_eq!(row["next"], scan["ended"]);
            }
        }
        // Half the limit first, then the remaining shares in seed 7 order.
        assert_eq!(shares, [0.5, 0.9, 0.7, 0.3, 0.8, 0.95, 0.1]);
    }

    #[test]
    fn scan_curve_miss_reports_both_intervals_and_cannot_retry_a_full_window() {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt};

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("scan.json");
        let mut cfg = search_profile(&file, "xylem-echo", 256);
        let mut plan = Search::new(true);
        plan.role = "curve";
        plan.share = Some(0.5);
        let (tx, rx) = mpsc::channel();
        let deadline = Arc::new(AtomicU64::default());
        let mut stats = TupleStatsCollector::with_start_time(
            SamplingPolicy::Unlimited,
            cfg.stats.bucket_duration,
            0,
        );
        // One slow block keeps the p99 wide. Even the median exceeds 2% of the window.
        for k in 1..=30 {
            let ns = if k == 6 { 2_000_000_000 } else { 1_000_000_000 };
            let latency = Duration::from_nanos(ns);
            let split = LatencyBreakdown::user_space(latency);
            let at = ReceivedAt {
                ns: (k - 1) * 1_000_000_000,
                drained: false,
            };
            stats.record_sent(0, None, false);
            stats.record_response_at(0, 0, 8, latency, &split, at);
            stats.record_backlog_sample(0, 0);
            let mut bucket = ScanBucket::default();
            bucket.histograms[0].record(ns).unwrap();
            tx.send(Event::Bucket(k as usize, deadline.clone(), bucket)).unwrap();
        }
        stats.end_measurement(30_000_000_000);
        let thread = output::WorkerThread::new(0, xylem_core::threading::MemoryPolicy::none());
        let result = ((stats, Default::default()), thread);
        let report = (result, false, RunAbort::default(), mpsc::channel().0, None, None);
        tx.send(Event::Done(Box::new(report))).unwrap();
        drop(tx);
        let status = run_scan(&mut cfg, 10_000.0, plan, 1, &Mutex::default(), rx).unwrap();
        assert_eq!(deadline.load(Ordering::Acquire), SCAN_STOP | 30);
        assert_eq!(status, Verdict::InvalidRun);
        let index = read(&file);
        assert_eq!(index["scan"]["ended"], "The load was invalid.");
        let row = &index["scan"]["loads"][0];
        assert_eq!(row["client_late_sends"], 0);
        assert_eq!(row["pdu_wait_upper_estimate"], 0);
        assert_eq!(row["accuracy_reached"], false);
        assert_eq!(row["decisions"][2]["at_secs"], 30.0);
        assert!(row["decisions"][2]["text"]
            .as_str()
            .unwrap()
            .starts_with("Duration cap, accuracy not reached."));
        let median = row["p50_us"].as_f64().unwrap();
        assert!(row["p50_low_us"].as_f64().unwrap() < median);
        assert!(median < row["p50_high_us"].as_f64().unwrap());
        assert!(row["p99_us"].as_f64().unwrap() > 1.5 * median);
        let load = read(&file.with_extension("load-01.json"));
        assert_eq!(load["experiment"]["duration_secs"], 30.0);
        assert_eq!(load["experiment"]["measured_duration_secs"], 30.0);
        assert_eq!(load["outcome"]["reason"], "window too short");
    }

    #[test]
    fn scan_and_outcome_measure_a_stalled_fifo_and_a_complete_stall() {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt, StatsRecorder};
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("scan.json");
        let mut cfg = search_profile(&file, "xylem-echo", 4096);
        cfg.traffic_groups[0].threads = vec![0, 1];
        cfg.traffic_groups[0].connections_per_thread = 13; // 26 FIFO connections across 2 workers
        cfg.scan.as_mut().unwrap().search_from = None;
        cfg.scan.as_mut().unwrap().rates = Some(vec![19.0, 19.0]);
        cfg.experiment.duration = Some(Duration::from_secs(192));
        cfg.experiment.warmup = Duration::from_secs(5);
        cfg.stats.bucket_duration = Duration::from_secs(4);
        cfg.validate().unwrap();
        let width = cfg.stats.bucket_duration;
        let tick = width.as_nanos() as u64;
        let (tx, rx) = mpsc::channel();
        let (reply, _next) = mpsc::channel();
        // Per 4s bucket, 25 FIFOs finish three requests each with flat latency.
        // The 26th accepts one and stalls after its first reply. Throughput
        // stays above 97% while the queue grows by 1/76 of offers. Then all stall.
        let serve = |stats: &mut TupleStatsCollector, wid, ns, first: bool, stall_all: bool| {
            let lat = Duration::from_micros(100);
            let split = LatencyBreakdown::user_space(lat);
            let at = ReceivedAt { ns, drained: false };
            let mut bucket = ScanBucket::default();
            for i in 0..(39 - 2 * wid) {
                stats.record_sent(0, None, false);
                if !stall_all && (wid == 0 || i < 36 || first) {
                    stats.record_response_at(0, i / 3, 8, lat, &split, at);
                    bucket.histograms[0].record(100_000).unwrap();
                }
            }
            stats.record_receipts(0, bucket.histograms[0].len());
            bucket.backlog = stats.sample_backlog(0);
            bucket
        };
        for stall_all in [false, true] {
            let deadline = Arc::new(AtomicU64::new(7));
            let epoch = xylem_core::timing::time_ns();
            for wid in 0..2usize {
                let mut stats =
                    TupleStatsCollector::with_start_time(SamplingPolicy::Unlimited, width, epoch);
                stats.set_thread_id(wid);
                stats.record_tx_bytes(0, 0, 8);
                for k in 1..=7u64 {
                    let bucket = serve(&mut stats, wid, epoch + (k - 1) * tick, k == 1, stall_all);
                    tx.send(Event::Bucket(k as usize, deadline.clone(), bucket)).unwrap();
                }
                stats.end_measurement(epoch + 7 * tick);
                let thread =
                    output::WorkerThread::new(wid, xylem_core::threading::MemoryPolicy::none());
                let result = ((stats, Default::default()), thread);
                let report = (result, false, RunAbort::default(), reply.clone(), None, None);
                tx.send(Event::Done(Box::new(report))).unwrap();
            }
        }
        drop(tx);
        let status =
            run_scan(&mut cfg, 19.0, Search::new(false), 2, &Mutex::default(), rx).unwrap();
        assert_eq!(status, Verdict::Pass);
        let index = read(&file);
        let loads = &index["scan"]["loads"];
        for (i, expected_growth) in [(0, 1.0 / 76.0), (1, 1.0)] {
            assert_eq!(loads[i]["outcome"], "over");
            let text = loads[i]["decisions"][0]["text"].as_str().unwrap();
            assert!(text.starts_with("Backlog growth above limit."), "{text}");
            assert!(
                text.contains(&format!("[{expected_growth:.5}, {expected_growth:.5}]")),
                "{text}"
            );
            let load = read(&dir.path().join(loads[i]["file"].as_str().unwrap()));
            assert_eq!(load["experiment"]["warmup_secs"], 5.0);
            assert_eq!(load["outcome"]["reason"], "backlog growth, lower end");
            let g = load["outcome"]["backlog_growth"][0]["growth"].as_f64().unwrap();
            let measured = load["experiment"]["measured_duration_secs"].as_f64().unwrap();
            assert!((g - expected_growth * measured / 28.0).abs() < 1e-12, "load {i}: {g}");
        }
    }

    #[test]
    fn verification_requires_coverage_from_each_worker_before_merging() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("load.json");
        let mut cfg: ProfileConfig = serde_json::from_value(json!({
            "experiment":{"name":"coverage","warmup":"100ms","duration":"1s"},
            "output":{"format":"json","file":file},
            "traffic_groups":[{"name":"web","protocol":"http","target":"127.0.0.1:1",
                "threads":[7,42],"connections_per_thread":1,
                "traffic_policy":{"type":"closed-loop"},
                "protocol_config":{"verify":true,"verify_body_size":64}}]
        }))
        .unwrap();
        cfg.validate().unwrap();
        let worker = |id, covered: Option<u64>, failures| {
            let mut stats = TupleStatsCollector::new(Default::default(), cfg.stats.bucket_duration);
            stats.set_thread_id(id);
            stats.register_group_policy(0, Default::default());
            stats.record_latency(0, 0, Duration::from_micros(5));
            stats.request_counts_mut(0).sent = 1;
            let verification = covered.map(|n| {
                let report = xylem_common::VerificationReport {
                    verified: 100 + n,
                    failures,
                    first_mismatch: None,
                };
                (0, report, Some(n))
            });
            let report = (None, (id, vec![]), verification.into_iter().collect());
            let thread = output::WorkerThread::new(id, xylem_core::threading::MemoryPolicy::none());
            ((stats, (report, vec![])), thread)
        };
        // Each worker had 100 warmup successes. The last case also has a
        // warmup mismatch, which must take priority over the coverage gap.
        for (a, b, failures, expected) in [
            (1, Some(1), 0, None),
            (2, Some(0), 0, Some("worker 7")),
            (1, None, 0, Some("worker 42")),
            (1, Some(0), 1, Some("1 verification failure")),
        ] {
            let workers = vec![worker(42, b, failures), worker(7, Some(a), 0)];
            let (result, ..) =
                finish_load(&cfg, workers, vec![], Default::default(), &file).unwrap();
            let check = result
                .validity
                .iter()
                .find(|v| v.check == thresholds::ValidityCheck::Verification)
                .unwrap();
            assert_eq!(check.ok, expected.is_none(), "{check:?}");
            if let Some(reason) = expected {
                assert!(check.reason.as_deref().unwrap().contains(reason), "{check:?}");
                assert_eq!(result.verdict, Verdict::InvalidRun);
            } else {
                assert_eq!(result.verdict, Verdict::Pass);
            }
        }
    }

    #[test]
    fn scan_keeps_warmup_verification_without_measured_requests() {
        for (verified, failures) in [(0, 1), (1, 0), (0, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("scan.json");
            let rates = if failures > 0 { vec![1, 100] } else { vec![1] };
            let mut cfg: ProfileConfig = serde_json::from_value(json!({
                "experiment":{"name":"scan","warmup":"100ms","duration":"400ms"},
                "stats":{"bucket_duration":"40ms","include_records":true},
                "outcome":{"max_backlog_growth":0.01},
                "scan":{"rates":rates}, "output":{"format":"json","file":file},
                "traffic_groups":[{"name":"web","protocol":"http","target":"127.0.0.1:1",
                    "threads":[0],"connections_per_thread":1,"max_pending_per_connection":1,
                    "traffic_policy":{"type":"fixed-rate","rate":1.0},
                    "protocol_config":{"verify":true,"verify_seed":7,"verify_body_size":64}}]
            }))
            .unwrap();
            cfg.validate().unwrap();

            // The only request was sent in warm-up, before the stats window opened.
            let mut stats = TupleStatsCollector::new(Default::default(), cfg.stats.bucket_duration);
            stats.start_measurement(1);
            stats.end_measurement(400_000_001);
            let verification =
                xylem_common::VerificationReport { verified, failures, first_mismatch: None };
            let worker = (None, (0, vec![]), vec![(0, verification, Some(0))]);
            let thread = output::WorkerThread::new(0, xylem_core::threading::MemoryPolicy::none());
            let result = ((stats, (worker, vec![])), thread);
            let report = (result, false, RunAbort::default(), mpsc::channel().0, None, None);
            let (tx, rx) = mpsc::channel();
            tx.send(Event::Done(Box::new(report))).unwrap();
            drop(tx);
            let scan = run_scan(&mut cfg, 1.0, Search::new(false), 1, &Mutex::default(), rx);
            let load: serde_json::Value = serde_json::from_slice(
                &std::fs::read(file.with_extension("load-01.json")).unwrap(),
            )
            .unwrap();
            let group = &load["traffic_groups"][0];
            assert_eq!(group["verification"]["failures"], failures);
            assert_eq!(group["verification"]["verified"], verified);
            assert_eq!(group["stats"]["requests"]["sent"], 0);
            assert_eq!(load["verdict"], "invalid_run");
            let check = load["validity"]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["check"] == "verification")
                .unwrap();
            assert_eq!(check["ok"], verified > 0);
            let status = scan.unwrap();
            if failures > 0 {
                assert_eq!(load["outcome"]["name"], "fault");
                assert_eq!(load["outcome"]["reason"], "wrong answers");
                assert_eq!(status.exit_code(), 3);
                let index: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
                assert_eq!(index["scan"]["loads"].as_array().unwrap().len(), 1);
                assert_eq!(index["scan"]["loads"][0]["client_late_sends"], 0);
                assert_eq!(index["scan"]["loads"][0]["pdu_wait_upper_estimate"], 0);
                assert_eq!(index["scan"]["ended"], "The load reported a fault.");
            } else {
                assert_eq!(load["outcome"]["name"], "invalid");
            }
        }
    }

    #[test]
    fn cpu_precheck_uses_actual_available_ids() {
        let available = [9, 10, 11, 12];
        assert_eq!(unavailable_cpu_ids(&[9, 10, 11, 12], &available).count(), 0);
        assert_eq!(unavailable_cpu_ids(&[9, 3, 12], &available).collect::<Vec<_>>(), vec![3]);
        assert_eq!(unavailable_cpu_ids(&[9], &[]).collect::<Vec<_>>(), vec![9]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn timestamp_sources_map_to_transport_configs() {
        use xylem_core::traffic_group::TimestampSourceConfig;
        let user = timestamp_config(&TimestampSourceConfig::User);
        assert!(!user.software_timestamps && !user.require_hardware && user.interface.is_none());
        let kernel = timestamp_config(&TimestampSourceConfig::Kernel);
        assert!(kernel.software_timestamps && !kernel.require_hardware);
        assert!(kernel.interface.is_none());
        let hardware = timestamp_config(&TimestampSourceConfig::Hardware("data0".into()));
        assert!(hardware.require_hardware && !hardware.software_timestamps);
        assert_eq!(hardware.interface.as_deref(), Some("data0"));
    }

    #[test]
    fn completion_scripts_list_every_flag() {
        let bash = completions::generate_bash_completion(&mut Cli::command(), "xylem");
        let zsh = completions::generate_zsh_completion(&mut Cli::command(), "xylem");

        // Building adds clap's --help and --version flags and help subcommand
        let mut cmd = Cli::command();
        cmd.build();

        let mut expected = Vec::new();
        for arg in cmd.get_arguments() {
            if arg.is_hide_set() {
                continue;
            }
            if let Some(long) = arg.get_long() {
                expected.push(format!("--{}", long));
            }
        }
        for subcommand in cmd.get_subcommands() {
            if !subcommand.is_hide_set() {
                expected.push(subcommand.get_name().to_string());
            }
        }
        assert!(expected.contains(&"--help".to_string()));
        assert!(expected.contains(&"completions".to_string()));

        for word in &expected {
            assert!(bash.contains(word.as_str()), "bash completion is missing {}", word);
            assert!(zsh.contains(word.as_str()), "zsh completion is missing {}", word);
        }
    }

    fn validated_profile(
        groups_toml: &str,
    ) -> (ProfileConfig, xylem_core::traffic_group::ThreadGroupAssignment) {
        let toml_str = format!(
            r#"
[experiment]
name = "member-max-connections"
duration = "1s"

[output]
format = "json"
file = "results.json"

{groups_toml}
"#
        );
        let mut config: ProfileConfig = toml::from_str(&toml_str).expect("parse profile");
        config.validate().expect("validate profile");
        let assignment =
            xylem_core::traffic_group::ThreadGroupAssignment::from_configs(&config.traffic_groups);
        (config, assignment)
    }

    fn seeded_profile(
        protocol: &str,
        groups: &[&[usize]],
        options: &str,
    ) -> (ProfileConfig, xylem_core::traffic_group::ThreadGroupAssignment) {
        let mut profile = String::new();
        for (i, threads) in groups.iter().enumerate() {
            profile.push_str(&format!(
                r#"
[[traffic_groups]]
name = "cache-{i}"
protocol = "{protocol}"
target = "127.0.0.1:11211"
threads = {threads:?}
connections_per_thread = 1
max_pending_per_connection = 1
traffic_policy = {{ type = "closed-loop" }}
[traffic_groups.protocol_config]
keys = {{ strategy = "random", max = 1000000, value_size = 8 }}
{options}
"#
            ));
        }
        let (mut config, assignment) = validated_profile(&profile);
        config.experiment.seed = Some(42);
        (config, assignment)
    }

    #[test]
    fn protocol_draws_follow_distinct_workers_in_group_order() {
        use xylem_common::Protocol;

        // Draw the same prefix on connection 0 without starting or pinning a worker.
        let draws = |groups: &[&[usize]], cpu, group| {
            let (config, assignment) = seeded_profile("memcached-ascii", groups, "");
            let groups = assignment.get_groups_for_thread(cpu).unwrap();
            let mut protocols = worker_protocols(&config, cpu, groups).unwrap();
            let protocol = protocols.get_mut(&group).unwrap();
            (0..8)
                .map(|_| String::from_utf8(protocol.next_request(0).data).unwrap())
                .collect::<Vec<_>>()
        };

        let first = draws(&[&[0]], 0, 0);
        assert_eq!(draws(&[&[9]], 9, 0), first);
        let second = draws(&[&[0, 1]], 1, 0);
        assert_ne!(first, second);
        for threads in [&[9, 3][..], &[9, 9, 3], &[9, 3, 9]] {
            assert_eq!(draws(&[threads], 9, 0), first);
            assert_eq!(draws(&[threads], 3, 0), second);
        }
        assert_eq!(draws(&[&[3, 9]], 9, 0), second);
        assert_eq!(draws(&[&[9, 3, 9, 5]], 5, 0), draws(&[&[0, 1, 2]], 2, 0));

        // A shared worker gets a separate stream in each group. Adding a
        // lower CPU in another group cannot renumber this group's workers.
        let groups: &[&[usize]] = &[&[9, 3], &[3, 9], &[1]];
        assert_eq!(draws(groups, 9, 0), first);
        assert_ne!(draws(groups, 3, 1), first);
        assert_eq!(draws(groups, 9, 1), draws(&[&[2], &[0, 1]], 1, 1));
    }

    #[test]
    fn measured_draws_follow_the_worker_independently_of_preload_and_warmup() {
        use xylem_common::Protocol;

        let draws = |threads: &[&[usize]], cpu, group, preload, warmup| {
            let options = format!(
                r#"
operations = {{ strategy = "fixed", operation = "SET" }}
random_data = true
insert_phase = {{ key_count = {preload} }}
"#
            );
            let (mut config, assignment) = seeded_profile("redis", threads, &options);
            config.experiment.seed = Some(0);
            let groups = assignment.get_groups_for_thread(cpu).unwrap();
            let mut p = worker_protocols(&config, cpu, groups).unwrap().remove(&group).unwrap();
            while p.preload_pending(0) {
                assert!(p.next_request(0).metadata.is_warmup);
            }
            let mut last = 0;
            for _ in 0..warmup {
                last = p.next_request(0).request_id.1;
            }
            p.on_measurement_start();
            let first = p.next_request(0);
            assert_eq!(first.request_id, (0, last + 1));
            first.data
        };
        let groups: &[&[usize]] = &[&[9, 9, 3], &[9, 3]];
        let measured = draws(groups, 3, 0, 3, 4);
        assert_eq!(measured, draws(groups, 3, 0, 3, 5));
        assert_eq!(measured, draws(groups, 3, 0, 5, 4));
        assert_eq!(measured, draws(&[&[0, 1]], 1, 0, 3, 4));
        assert_ne!(measured, draws(groups, 9, 0, 3, 4));
        assert_ne!(measured, draws(groups, 3, 1, 3, 4));
    }

    #[test]
    fn measurement_preparation_rejects_mismatches_and_propagates_draw_errors() {
        use config::ProtocolConfig;
        use xylem_protocols::configs::{RedisConfig, RedisOperationsConfig};

        let (config, assignment) = seeded_profile("redis", &[&[3]], "");
        let group = &assignment.get_groups_for_thread(3).unwrap()[0].1;
        let mut p =
            MultiProtocol::for_worker(&config.protocol_configs[0], group, 3, Some(0)).unwrap();
        let mut error = |cfg| p.prepare_measurement(&cfg, group, 3, Some(0), None).unwrap_err();
        assert!(error(ProtocolConfig::Http(Default::default())).to_string().contains("mismatch"));
        let invalid = RedisConfig {
            operations: Some(RedisOperationsConfig::Fixed { operation: "INVALID".into() }),
            ..Default::default()
        };
        assert!(error(ProtocolConfig::Redis(invalid)).to_string().contains("INVALID"));
    }

    #[test]
    fn protocol_rejects_a_worker_missing_from_the_group() {
        let (config, assignment) = seeded_profile("redis", &[&[9, 3]], "");
        let groups = assignment.get_groups_for_thread(9).unwrap();
        let error = worker_protocols(&config, 7, groups).err().unwrap();
        assert_eq!(error.to_string(), "Thread 7 missing from traffic group 0");
    }

    // Drain the worker's actual preload before taking its first measurement request.
    fn insert_requests(
        protocol: &str,
        options: &str,
        threads: &[usize],
        cpu: usize,
    ) -> (Vec<Vec<u8>>, Vec<u8>) {
        use xylem_common::Protocol;

        let (config, assignment) = seeded_profile(protocol, &[threads], options);
        let groups = assignment.get_groups_for_thread(cpu).unwrap();
        let mut p = worker_protocols(&config, cpu, groups).unwrap().remove(&0).unwrap();
        if let MultiProtocol::Masstree(mt) = &mut p {
            mt.mark_handshake_done(0);
        }
        let mut inserts = Vec::new();
        while p.preload_pending(0) {
            let request = p.next_request(0);
            assert!(request.metadata.is_warmup);
            inserts.push(request.data);
        }
        p.on_measurement_start();
        let request = p.next_request(0);
        assert!(!request.metadata.is_warmup && !request.metadata.is_setup);
        (inserts, request.data)
    }

    fn check_random_set_repin(protocol: &str) {
        let options = r#"
operations = { strategy = "fixed", operation = "SET" }
random_data = true
insert_phase = { key_count = 3 }
"#;
        for (worker, cpu) in [(0, 9), (1, 3)] {
            let (inserts, load) = insert_requests(protocol, options, &[0, 1], worker);
            assert_eq!(inserts.len(), 2 - worker);
            for threads in [&[9, 3][..], &[9, 9, 3], &[9, 3, 9]] {
                let (repinned, next) = insert_requests(protocol, options, threads, cpu);
                assert_eq!(next, load, "first measurement SET on {cpu} in {threads:?}");
                assert_eq!(repinned, inserts, "preload on {cpu} in {threads:?}");
            }
        }
    }

    #[test]
    fn protocol_redis_random_sets_survive_repin() {
        check_random_set_repin("redis");
    }

    #[test]
    fn protocol_masstree_random_sets_survive_repin() {
        check_random_set_repin("masstree");
    }

    #[test]
    fn protocol_memcached_insert_sizes_follow_keys_after_repin() {
        let options = r#"
value_size = { strategy = "uniform", min = 8, max = 64 }
insert_phase = { key_count = 4 }
"#;
        for protocol in ["memcached-ascii", "memcached-binary"] {
            let sets = |threads: [usize; 2]| {
                let mut sets = Vec::new();
                for cpu in threads {
                    sets.extend(insert_requests(protocol, options, &threads, cpu).0);
                }
                // Compare complete SET frames (key and size together) across both workers.
                sets.sort();
                assert_eq!(sets.len(), 4);
                assert!(sets.iter().any(|set| set.len() != sets[0].len()));
                sets
            };
            assert_eq!(sets([9, 3]), sets([0, 1]), "{protocol}");
        }
    }

    #[test]
    fn member_max_connections_nvme_tcp_single_conn() {
        let (config, assignment) = validated_profile(
            r#"
[[traffic_groups]]
name = "nvme"
protocol = "nvme-tcp"
target = "10.0.0.1:4420"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 8
traffic_policy = { type = "closed-loop" }
protocol_config = { subnqn = "nqn.2016-06.io.spdk:test" }
"#,
        );
        let groups = assignment.get_groups_for_thread(0).unwrap();
        // 1 admin queue + 1 I/O queue
        assert_eq!(config::member_max_connections(&config, groups).unwrap(), 2);
    }

    #[test]
    fn member_max_connections_nvme_tcp_two_conns_single_controller() {
        let (config, assignment) = validated_profile(
            r#"
[[traffic_groups]]
name = "nvme"
protocol = "nvme-tcp"
target = "10.0.0.1:4420"
threads = [0]
connections_per_thread = 2
max_pending_per_connection = 16
traffic_policy = { type = "closed-loop" }
protocol_config = { subnqn = "nqn.2016-06.io.spdk:test" }
"#,
        );
        let groups = assignment.get_groups_for_thread(0).unwrap();
        // 1 admin queue + 2 I/O queues
        assert_eq!(config::member_max_connections(&config, groups).unwrap(), 3);
    }

    #[test]
    fn member_max_connections_nvme_tcp_two_conns_one_io_queue_per_controller() {
        let (config, assignment) = validated_profile(
            r#"
[[traffic_groups]]
name = "nvme"
protocol = "nvme-tcp"
target = "10.0.0.1:4420"
threads = [0]
connections_per_thread = 2
max_pending_per_connection = 16
traffic_policy = { type = "closed-loop" }
protocol_config = { subnqn = "nqn.2016-06.io.spdk:test", io_queues_per_controller = 1 }
"#,
        );
        let groups = assignment.get_groups_for_thread(0).unwrap();
        // 2 admin queues + 2 I/O queues
        assert_eq!(config::member_max_connections(&config, groups).unwrap(), 4);
    }

    #[test]
    fn member_max_connections_mixed_groups() {
        let (config, assignment) = validated_profile(
            r#"
[[traffic_groups]]
name = "nvme"
protocol = "nvme-tcp"
target = "10.0.0.1:4420"
threads = [0]
connections_per_thread = 2
max_pending_per_connection = 8
traffic_policy = { type = "closed-loop" }
protocol_config = { subnqn = "nqn.2016-06.io.spdk:test" }

[[traffic_groups]]
name = "web"
protocol = "http"
target = "10.0.0.1:8080"
threads = [0]
connections_per_thread = 3
max_pending_per_connection = 1
traffic_policy = { type = "closed-loop" }
"#,
        );
        let groups = assignment.get_groups_for_thread(0).unwrap();
        // nvme-tcp (1 admin + 2 I/O = 3) + http (3) = 6
        assert_eq!(config::member_max_connections(&config, groups).unwrap(), 6);
    }

    #[test]
    fn member_max_connections_leaves_room_for_closing_connections() {
        let (config, assignment) = validated_profile(
            r#"
[[traffic_groups]]
name = "web"
protocol = "http"
target = "10.0.0.1:8080"
threads = [0]
connections_per_thread = 3
max_pending_per_connection = 1
max_requests_per_connection = 1
traffic_policy = { type = "closed-loop" }
protocol_config = { keep_alive = false }

[[traffic_groups]]
name = "persistent"
protocol = "http"
target = "10.0.0.1:8080"
threads = [0]
connections_per_thread = 2
max_pending_per_connection = 1
traffic_policy = { type = "closed-loop" }
"#,
        );
        let groups = assignment.get_groups_for_thread(0).unwrap();
        let slots = 2 * 3 + 2 + config::RECONNECT_SPARE_SLOTS;
        assert_eq!(config::member_max_connections(&config, groups).unwrap(), slots);
    }

    /// Two keys give an NVMe/TCP client over DPDK the port and the network
    /// that it otherwise took a build of its own for, with both numbers in the
    /// code
    #[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
    #[test]
    fn a_profile_sets_a_dpdk_client_s_rx_ring_and_waiting_places() {
        use ntcp_native::{EthernetNextHop, Link, NetworkConfig};
        use xylem_transport::ntcp::dpdk::{network_config, port_config};
        const LOCAL_MAC: [u8; 6] = [2, 0, 0, 0, 0, 1];

        let configs = |places: &str, rx_desc: &str| {
            let (config, assignment) = validated_profile(&format!(
                r#"
[[traffic_groups]]
name = "nvme"
protocol = "nvme-tcp"
target = "10.0.0.1:4420"
transport = "ntcp"
threads = [3]
connections_per_thread = 4
max_pending_per_connection = 8
traffic_policy = {{ type = "closed-loop" }}
protocol_config = {{ subnqn = "nqn.2016-06.io.spdk:test" }}

[ntcp]
backend = "dpdk"
mtu = 9000
{places}

[ntcp.dpdk]
device = "0000:05:00.0"
local_ips = ["10.0.0.2"]
prefix_len = 24
{rx_desc}
"#
            ));
            let port = ntcp_dpdk_config(&config, &assignment).unwrap().unwrap();
            (port_config(&port), network_config(&port, &port.members[0], LOCAL_MAC))
        };

        // ntcp's defaults, but for the two numbers and what the profile says
        let mut port = ntcp_io_dpdk::PortConfig::new("0000:05:00.0");
        port.mtu = 9000;
        port.rx_desc = 4096;
        let mut network = NetworkConfig::new([10, 0, 0, 2].into(), 9000, 0);
        // 1 admin queue + 4 I/O queues
        network.tcp.max_connections = 5;
        network.link = Link::Ethernet {
            local_mac: LOCAL_MAC,
            next_hop: EthernetNextHop::Arp { prefix_len: 24, gateway: None },
        };
        network.retained_receive_packets = Some(256);
        let set = configs("retained_receive_packets = 256", "rx_desc = 4096");
        assert_eq!(set.0, port);
        assert_eq!(format!("{:?}", set.1), format!("{network:?}"));

        // Without the keys, both are ntcp's
        port.rx_desc = 1024;
        network.retained_receive_packets = None;
        let unset = configs("", "");
        assert_eq!(unset.0, port);
        assert_eq!(format!("{:?}", unset.1), format!("{network:?}"));
    }
}
