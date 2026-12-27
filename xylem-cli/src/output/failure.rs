//! The report a failed run writes instead of results
//!
//! A run that fails (exit status 1) after its worker threads started, or
//! because one could not be pinned to its CPU, writes no results: readers
//! take a results file to mean the run produced results. It writes this
//! report instead, as JSON, at the JSON results path with `.failed`
//! appended (`xylem_results.json.failed`), which no `*.json` glob matches.

use serde::Serialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use xylem_core::threading::failure::{FailedConnection, ParseFailureReport};
use xylem_core::threading::{FailureSource, LostConnections, WorkerFailure};

/// What a worker thread reported once it returned, for the report of a
/// run that failed
#[derive(Debug, Clone)]
pub struct ThreadAccount {
    pub thread_id: usize,
    /// Where and why it failed, if it did
    pub failure: Option<WorkerFailure>,
    /// Packets its ntcp network discarded over its whole run, by drop
    /// reason; only the reasons that counted any
    pub ntcp_drops: BTreeMap<String, u64>,
    /// Its connections whose peer ended them after setup, by traffic group
    pub lost_connections: BTreeMap<usize, LostConnections>,
}

/// One thread's ntcp discards, over its whole run
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ThreadDrops {
    pub thread_id: usize,
    pub drops: BTreeMap<String, u64>,
}

/// One traffic group's lost connections, those of every thread
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GroupLostConnections {
    pub group_id: usize,
    pub group: String,
    #[serde(flatten)]
    pub lost: LostConnections,
}

/// The report of a failed run
#[derive(Debug, Clone, Serialize)]
pub struct FailureReport {
    /// Always "failed": a failed run has no verdict
    pub status: &'static str,
    /// The run's error, as xylem prints it
    pub error: String,
    /// The run's seed: `experiment.seed`, or the one drawn without it
    pub seed: u64,
    /// What failed the run: "parse", "peer" (a connection the peer ended
    /// in setup), "local" or "undetermined"
    pub source: FailureSource,
    /// The thread whose error is the run's, if a worker failed
    pub thread_id: Option<usize>,
    /// The connection it failed at, if its error is one connection's
    pub connection: Option<FailedConnection>,
    /// Where the connection's response stream failed, for a parse failure
    pub parse_failure: Option<ParseFailureReport>,
    /// Each ntcp thread's discards over its whole run, by drop reason;
    /// threads that discarded nothing are left out
    pub ntcp_drops: Vec<ThreadDrops>,
    /// Each traffic group's connections whose peer ended them after setup,
    /// until the run failed; groups that lost none are left out
    pub lost_connections: Vec<GroupLostConnections>,
}

impl FailureReport {
    /// The report of a run that failed with `error`, from the accounts of
    /// its threads that returned
    ///
    /// The run's error is that of the first thread in `thread_ids`, the
    /// runtime's order, that failed; `group_names` are the traffic groups'
    /// names by ID, and `seed` is the run's.
    pub fn new(
        error: &xylem_core::Error,
        mut accounts: Vec<ThreadAccount>,
        thread_ids: &[usize],
        group_names: &[String],
        seed: u64,
    ) -> Self {
        accounts.sort_by_key(|account| {
            thread_ids.iter().position(|&id| id == account.thread_id).unwrap_or(usize::MAX)
        });
        let failure = accounts.iter().find_map(|account| account.failure.clone());
        let ntcp_drops = accounts
            .iter()
            .filter(|account| !account.ntcp_drops.is_empty())
            .map(|account| ThreadDrops {
                thread_id: account.thread_id,
                drops: account.ntcp_drops.clone(),
            })
            .collect();
        let mut lost: BTreeMap<usize, LostConnections> = BTreeMap::new();
        for account in &accounts {
            for (&group_id, group_lost) in &account.lost_connections {
                lost.entry(group_id).or_default().merge(group_lost);
            }
        }
        let lost_connections = lost
            .into_iter()
            .map(|(group_id, lost)| GroupLostConnections {
                group_id,
                group: group_names.get(group_id).cloned().unwrap_or_default(),
                lost,
            })
            .collect();
        let (source, thread_id, connection, parse_failure) = match failure {
            Some(f) => (f.source, Some(f.thread_id), f.connection, f.parse_failure),
            None => (FailureSource::of(error), None, None, None),
        };
        Self {
            status: "failed",
            error: error.to_string(),
            seed,
            source,
            thread_id,
            connection,
            parse_failure,
            ntcp_drops,
            lost_connections,
        }
    }
}

/// Where a run whose results would go to `file` writes its failure report:
/// the JSON results path, `.failed` appended
pub fn failure_report_path(file: &Path) -> PathBuf {
    let mut path = file.with_extension("json").into_os_string();
    path.push(".failed");
    PathBuf::from(path)
}

/// Write `report` for a run whose results would go to `file`; a failure to
/// write it is logged, since the run's own error is what the run returns
pub fn write_failure_report(report: &FailureReport, file: &Path) {
    let path = failure_report_path(file);
    let written = serde_json::to_string_pretty(report)
        .map_err(std::io::Error::other)
        .and_then(|json| std::fs::write(&path, json + "\n"));
    match written {
        Ok(()) => tracing::info!("Failure report written to: {}", path.display()),
        Err(e) => tracing::error!("Cannot write the failure report {}: {e}", path.display()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xylem_core::threading::failure::FailedConnection;
    use xylem_transport::Closer;

    fn account(thread_id: usize, failure: Option<WorkerFailure>) -> ThreadAccount {
        ThreadAccount {
            thread_id,
            failure,
            ntcp_drops: BTreeMap::new(),
            lost_connections: BTreeMap::new(),
        }
    }

    #[test]
    fn the_report_is_the_first_failed_thread_s_in_runtime_order() {
        let failed = |thread_id| WorkerFailure {
            thread_id,
            source: FailureSource::Local,
            connection: Some(FailedConnection {
                group_id: 0,
                connection_id: thread_id,
                local_addr: None,
                peer_addr: None,
            }),
            parse_failure: None,
        };
        let mut lost = LostConnections::default();
        lost.record("Connection closed by peer");
        let mut first = account(5, Some(failed(5)));
        first.ntcp_drops = [("FAST_PATH_RX_REWIND".to_string(), 1)].into();
        let mut second = account(3, Some(failed(3)));
        second.lost_connections = [(1, lost.clone())].into();
        let mut third = account(7, None);
        third.lost_connections = [(1, lost)].into();
        let error = xylem_core::Error::Closed(Closer::Local, "aborted".into());
        let report = FailureReport::new(
            &error,
            vec![third, first, second],
            &[5, 3, 7],
            &["a".into(), "b".into()],
            7,
        );
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "status": "failed",
                "error": "Connection error: aborted",
                "seed": 7,
                "source": "local",
                "thread_id": 5,
                "connection": {
                    "group_id": 0, "connection_id": 5, "local_addr": null, "peer_addr": null
                },
                "parse_failure": null,
                "ntcp_drops": [{ "thread_id": 5, "drops": { "FAST_PATH_RX_REWIND": 1 } }],
                "lost_connections": [{
                    "group_id": 1, "group": "b", "count": 2,
                    "errors": [{ "error": "Connection closed by peer", "count": 2 }]
                }]
            })
        );
        assert!(json.get("verdict").is_none());
    }

    /// A worker whose NIC lost received frames in the window fails the run
    /// at no connection, as the client's failure: a report and no results
    #[test]
    fn a_client_nic_that_dropped_received_frames_is_a_local_failure() {
        let message = "Thread 2: client NIC dropped 5 received frames (rx_missed) and found no \
                       receive buffer 1 times (rx_nombuf) during the measurement window on DPDK \
                       port 0: the instrument, not the server, lost them";
        let error = xylem_core::Error::Io(std::io::Error::other(message));
        let failure = WorkerFailure {
            thread_id: 2,
            source: FailureSource::of(&error),
            connection: None,
            parse_failure: None,
        };
        let report =
            FailureReport::new(&error, vec![account(2, Some(failure))], &[2], &["web".into()], 7);
        let dir = tempfile::tempdir().unwrap();
        write_failure_report(&report, &dir.path().join("results.json"));
        let files: Vec<_> =
            std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(files, ["results.json.failed"]);
        let json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("results.json.failed")).unwrap())
                .unwrap();
        assert_eq!(json["status"], "failed");
        assert!(json.get("verdict").is_none(), "{json}");
        assert_eq!(json["error"], format!("I/O error: {message}"));
        assert_eq!(json["source"], "local");
        assert_eq!(json["thread_id"], 2);
        assert_eq!(json["connection"], serde_json::Value::Null);
    }

    #[test]
    fn a_failure_at_no_worker_takes_its_source_from_the_error() {
        let error = xylem_core::Error::Config("Thread 9: cannot pin it".into());
        let report = FailureReport::new(&error, Vec::new(), &[9], &[], 7);
        assert_eq!((report.source, report.thread_id), (FailureSource::Local, None));
        let error = xylem_core::Error::Protocol("bad".into());
        let report = FailureReport::new(&error, vec![account(9, None)], &[9], &[], 7);
        assert_eq!(report.source, FailureSource::Undetermined);
    }

    #[test]
    fn the_report_goes_next_to_the_json_results_unglobbable() {
        for file in ["out/xylem_results.json", "out/xylem_results", "out/xylem_results.html"] {
            assert_eq!(
                failure_report_path(Path::new(file)),
                Path::new("out/xylem_results.json.failed")
            );
        }
    }

    #[test]
    fn a_report_that_cannot_be_written_is_only_logged() {
        let dir = tempfile::tempdir().unwrap();
        let error = xylem_core::Error::Other("failed".into());
        let report = FailureReport::new(&error, Vec::new(), &[], &[], 7);
        // Its directory does not exist
        write_failure_report(&report, &dir.path().join("missing/results.json"));
        write_failure_report(&report, &dir.path().join("results.json"));
        let written: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("results.json.failed")).unwrap())
                .unwrap();
        assert_eq!(written["error"], "Error: failed");
    }
}
